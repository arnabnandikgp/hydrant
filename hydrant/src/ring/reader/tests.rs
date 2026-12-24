#[test]
fn malformed_middle_cell_tears_only_its_update() {
    use crate::ring::{
        Origin, encode_chunks,
        toy::{ToyHeader, with_writer},
    };
    let chunks = |seq, data: &[u8]| {
        encode_chunks::<Toy>(
            &ToyHeader {
                key: 0,
                version: seq as u32,
            },
            data,
            Origin {
                nonce: 1,
                seq,
                horizon: seq,
            },
            seq + 1,
        )
    };
    let mut lanes = Lanes::<Toy>::new(1);
    with_writer(|w| {
        let big = chunks(
            1,
            &[0; 2 * <Toy as crate::ring::Publishable>::CHUNK_CAPACITY],
        );
        for payload in [
            &chunks(0, b"x")[0],
            &big[0],
            &Vec::new(),
            &chunks(2, b"z")[0],
        ] {
            accept(&mut lanes, 0, payload, w);
        }
        lanes.finish(w);
        let mut got = Vec::new();
        for delivery in lanes.drain() {
            got.push(match &delivery {
                Delivery::Update { output, .. } => Some(output.meta().version),
                Delivery::Gap(Cause::Torn { lane: 0 }, _) => None,
                Delivery::Gap(cause, _) => panic!("unexpected {cause:?}"),
            });
            delivery.commit(w);
        }
        assert_eq!(got, [Some(0), None, Some(2)]);
        assert_eq!(lanes.cells(), 4);
    });
}

use {
    super::*,
    crate::ring::toy::{ScratchDir, Toy},
};

#[test]
fn an_unpublished_stream_is_reported() {
    let scratch = ScratchDir::new("unpublished");
    let error = Reader::<Toy>::connect(&scratch.path);
    assert!(matches!(error, Err(ConnectError::NotPublished)));
}

#[test]
fn an_empty_ring_is_spun_on_for_one_park_and_wake_cycle_then_parked_on() {
    let after = |idle_for| IdleStep::after(idle_for, SPIN_BEFORE_PARK);
    assert_eq!(after(Duration::ZERO), IdleStep::Spin);
    assert_eq!(
        after(SPIN_BEFORE_PARK - Duration::from_nanos(1)),
        IdleStep::Spin
    );
    assert_eq!(after(SPIN_BEFORE_PARK), IdleStep::Park);
    assert_eq!(after(Duration::from_secs(5)), IdleStep::Park);
}

#[test]
fn a_longer_spin_keeps_the_reader_awake_for_as_long_and_the_longest_never_parks() {
    let spin = Duration::from_millis(1);
    assert_eq!(IdleStep::after(SPIN_BEFORE_PARK, spin), IdleStep::Spin);
    assert_eq!(IdleStep::after(spin, spin), IdleStep::Park);
    assert_eq!(
        IdleStep::after(Duration::from_secs(3600), Duration::MAX),
        IdleStep::Spin
    );
}

#[cfg(target_os = "linux")]
mod linux {
    use {
        super::*,
        crate::ring::{
            Lane, Publishable, Stream,
            attach::{crash_point, published},
            plan::ONLY_SUBSCRIBER_SLOT,
            toy::{
                Spawned, TOY_CONFIG, ToyHeader, ToyMeta, enabled_system, spawn, toy_stream,
                with_writer, without_forks,
            },
            watcher::QUEUE_FILE_NAME_PREFIX,
        },
        agave_event_system::{StreamConfig, event},
        std::{
            ffi::OsStr,
            os::unix::fs::FileExt,
            path::{Path, PathBuf},
            process::{Command, Stdio},
            sync::mpsc,
            thread,
            time::Duration,
        },
    };

    const CHILD_PATIENCE: Duration = Duration::from_secs(20);
    const CHILD_POLL: Duration = Duration::from_millis(10);
    const CHILD_EVENTS: &str = "HYDRANT_TEST_CHILD_EVENTS";
    const CHILD_CELLS: &str = "HYDRANT_TEST_CHILD_CELLS";
    const CHILD_REPORT: &str = "HYDRANT_TEST_CHILD_REPORT";
    const CHILD_ATTACH_EVENTS: &str = "HYDRANT_TEST_CHILD_ATTACH_EVENTS";
    const CHILD_RESTART_EVENTS: &str = "HYDRANT_TEST_CHILD_RESTART_EVENTS";
    const CHILD_RESTART_FIRST: &str = "HYDRANT_TEST_CHILD_RESTART_FIRST";
    const ATTEMPTS: u32 = 150;
    const RESTART_UPDATES: u32 = 20;
    const SECOND_PUBLISHER_FIRST: u32 = 1000;
    const REATTACH_BOUND: Duration = Duration::from_secs(1);
    const STREAMS_DIRECTORY: &str = "event-streams";

    fn poll(reader: &mut Reader<Toy>) -> Step<ToyMeta> {
        with_writer(|writer| match reader.poll(writer) {
            Step::Event(sealed) => {
                let meta = *sealed.meta();
                writer.commit(sealed);
                Step::Event(meta)
            }
            Step::Gap(cause, lost) => Step::Gap(cause, lost),
            Step::Partial => Step::Partial,
            Step::Empty => Step::Empty,
            Step::End => Step::End,
        })
    }

    fn batched(path: &Path, limit: usize) -> Reader<Toy> {
        Reader::<Toy>::connect(path)
            .unwrap()
            .with_batch_limit(NonZeroUsize::new(limit).unwrap())
    }

    #[test]
    fn batch_wrap_refusal_and_crossed_sample_boundary() {
        let scratch = ScratchDir::new("batch-wrap");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let mut reader = batched(&scratch.path, 9);
        let header = |version| ToyHeader { key: 0, version };
        for v in 0..61 {
            lane.publish(&header(v), b"x").unwrap();
        }
        assert_eq!(drain(&mut reader).versions, (0..61).collect::<Vec<_>>());
        for v in 61..125 {
            lane.publish(&header(v), b"x").unwrap();
        }
        assert!(lane.publish(&header(125), b"x").is_err());
        assert_eq!(reader.stats().rejected_cells, 0);
        with_writer(|w| reader.accept_next(w).unwrap());
        assert_eq!(reader.stats().cells, 70);
        assert_eq!(reader.stats().rejected_cells, 1);
        lane.publish(&header(126), b"x").unwrap();
        let result = drain(&mut reader);
        assert_eq!(result.versions, (61..125).chain([126]).collect::<Vec<_>>());
        assert_eq!(result.lost, 1);
        drop(lane);
        stream
            .try_lane()
            .unwrap()
            .publish(&header(127), b"x")
            .unwrap();
        assert_eq!(drain(&mut reader).versions, [127]);
    }

    #[test]
    fn batch_finish_drains_queued_and_held_before_recovery() {
        for limit in [1, 4, 8, 16, 32] {
            let scratch = ScratchDir::new("batch-finish");
            let (_system, stream) = toy_stream(&scratch.path);
            let mut lane = stream.try_lane().unwrap();
            let header = |version| ToyHeader { key: 0, version };
            without_forks(|| {
                let mut reader = batched(&scratch.path, limit);
                let small = limit.saturating_sub(2) as u32;
                for v in 0..small {
                    lane.publish(&header(v), b"x").unwrap();
                }
                lane.publish(&header(small), &[1; 3 * Toy::CHUNK_CAPACITY])
                    .unwrap();
                lane.publish(&header(small + 1), b"x").unwrap();
                with_writer(|w| reader.accept_next(w).unwrap());
                assert_eq!(reader.stats().cells, limit as u64);
                assert_eq!(finished(&mut reader), (0..=small).collect::<Vec<_>>());
                assert_eq!(reader.stats().cells, u64::from(small) + 3);
                assert!(finished(&mut reader).is_empty());
                drop(reader);
                let mut resumed = batched(&scratch.path, limit);
                let got = drain(&mut resumed);
                assert_eq!((got.versions, got.lost), (vec![small + 1], 0));
            });
        }
    }

    #[test]
    fn batch_ready_first_and_parked_wake() {
        let scratch = ScratchDir::new("batch-outbox");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let mut reader = batched(&scratch.path, usize::MAX);
        assert_eq!(reader.batch_limit().unwrap().get(), 32);
        let header = |version| ToyHeader { key: 0, version };
        for v in 0..5 {
            lane.publish(&header(v), b"x").unwrap();
        }
        with_writer(|w| reader.accept_parked(w).unwrap());
        assert_eq!(reader.stats().cells, 5);
        reader.lanes.settle(&*reader.subscriber);
        lane.publish(&header(5), b"x").unwrap();
        assert_eq!(finished(&mut reader), [0, 1, 2, 3, 4]);
        assert_eq!(drain(&mut reader).versions, [5]);
        for v in 6..11 {
            lane.publish(&header(v), b"x").unwrap();
        }
        assert!(matches!(
            poll(&mut reader),
            Step::Event(ToyMeta { version: 6, .. })
        ));
        lane.publish(&header(11), b"x").unwrap();
        for v in 7..11 {
            assert!(matches!(poll(&mut reader),Step::Event(m) if m.version==v));
            assert_eq!(reader.stats().cells, 11);
        }
        assert_eq!(drain(&mut reader).versions, [11]);
    }

    #[test]
    fn batch_keeps_cross_lane_precedence_and_follows_recreation() {
        let scratch = ScratchDir::new("batch-order");
        let (system, stream) = toy_stream(&scratch.path);
        let mut slow = stream.try_lane().unwrap();
        let mut fast = stream.try_lane().unwrap();
        let mut reader = batched(&scratch.path, 4);
        for key in [0, 1] {
            let v = 10 + u32::from(key) * 2;
            slow.publish(
                &ToyHeader { key: 0, version: v },
                &[1; 11 * Toy::CHUNK_CAPACITY],
            )
            .unwrap();
            fast.publish(
                &ToyHeader {
                    key,
                    version: v + 1,
                },
                b"x",
            )
            .unwrap();
            assert!(matches!(poll(&mut reader), Step::Partial));
            assert!(reader.stats().cells <= u64::from(key) * 12 + 8);
            assert_eq!(drain(&mut reader).versions, [v, v + 1]);
        }
        system.set_stream_policy("off".parse().unwrap());
        system.set_stream_policy("on".parse().unwrap());
        let mut f = Followed::default();
        f.until_reconnected(&mut reader);
        assert_eq!(f.gaps, [Cause::Reconnected]);
        assert_eq!(reader.generation(), 2);
        assert_eq!(reader.batch_limit().unwrap().get(), 4);
        slow.publish(
            &ToyHeader {
                key: 0,
                version: 14,
            },
            b"x",
        )
        .unwrap();
        assert_eq!(drain(&mut reader).versions, [14]);
    }

    fn spawn_child(test: &str, envs: &[(&str, &OsStr)]) -> Spawned {
        spawn(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    &format!("ring::reader::tests::linux::{test}"),
                    "--test-threads=1",
                ])
                .envs(envs.iter().copied())
                .stdout(Stdio::null()),
        )
    }

    fn await_file(path: &Path) -> bool {
        let started = Instant::now();
        while !path.exists() && started.elapsed() < CHILD_PATIENCE {
            thread::sleep(CHILD_POLL);
        }
        path.exists()
    }

    #[test]
    fn a_policy_cycle_is_followed_with_one_reconnect_and_a_new_generation() {
        const PATIENCE: Duration = Duration::from_secs(5);
        let scratch = ScratchDir::new("policy-cycle");
        let (system, _stream) = toy_stream(&scratch.path);
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        assert_eq!(
            (reader.state(), reader.generation()),
            (SourceState::Live, 1)
        );

        system.set_stream_policy("off".parse().unwrap());
        system.set_stream_policy("on".parse().unwrap());
        let started = Instant::now();
        let mut reconnects = 0;
        while reconnects == 0 && started.elapsed() < PATIENCE {
            if let Step::Gap(Cause::Reconnected, _) = poll(&mut reader) {
                reconnects += 1;
            }
        }
        assert_eq!(reconnects, 1);
        assert_eq!(
            (reader.state(), reader.generation()),
            (SourceState::Live, 2)
        );
    }

    #[event(max_serialized_size = 128)]
    pub struct Foreign {
        pub word: u64,
    }

    #[test]
    fn a_stream_re_created_with_another_schema_ends_the_reader() {
        const PATIENCE: Duration = Duration::from_secs(5);
        let scratch = ScratchDir::new("foreign-schema");
        let toy = toy_stream(&scratch.path);
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();

        drop(toy);
        std::fs::remove_dir_all(&scratch.path).unwrap();
        let system = enabled_system(&scratch.path);
        let _foreign = system
            .create_stream::<Foreign>(Toy::STREAM, TOY_CONFIG)
            .unwrap();

        let started = Instant::now();
        let mut read = poll(&mut reader);
        while read != Step::End && started.elapsed() < PATIENCE {
            read = poll(&mut reader);
        }
        assert_eq!(read, Step::End);
        assert_eq!(poll(&mut reader), Step::End);
    }

    #[test]
    fn attempts_made_while_the_stream_was_off_are_reported_by_the_first_head_after_the_reconnect() {
        const BEFORE: u32 = 2;
        const WHILE_OFF: u32 = 3;
        const AFTER: u32 = 2;
        let scratch = ScratchDir::new("off-attempts");
        let system = enabled_system(&scratch.path);
        let stream = Stream::<Toy>::create(&system, retaining(BEFORE + WHILE_OFF + AFTER)).unwrap();
        let mut lane = stream.try_lane().unwrap();
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        let mut publish = |versions: std::ops::Range<u32>| {
            for version in versions {
                lane.publish(&ToyHeader { key: 0, version }, b"x").unwrap();
            }
        };
        publish(0..BEFORE);
        let mut followed = Followed::default();
        followed.drain(&mut reader);

        system.set_stream_policy("off".parse().unwrap());
        publish(BEFORE..BEFORE + WHILE_OFF);
        system.set_stream_policy("on".parse().unwrap());
        followed.until_reconnected(&mut reader);
        publish(BEFORE + WHILE_OFF..BEFORE + WHILE_OFF + AFTER);
        followed.drain(&mut reader);

        let missed = Cause::MissedBeforeAttach {
            lane: 0,
            events: u64::from(WHILE_OFF),
        };
        assert_eq!(followed.gaps, [Cause::Reconnected, missed]);
        let delivered: Vec<u32> = (0..BEFORE)
            .chain(BEFORE + WHILE_OFF..BEFORE + WHILE_OFF + AFTER)
            .collect();
        assert_eq!(followed.versions, delivered);
    }

    const WAKE_ROUNDS: u32 = 20;
    const PARKED_PAUSE: Duration = Duration::from_millis(30);
    const WAKE_BOUND: Duration = Duration::from_millis(5);
    const STRESS_UPDATES: u32 = 2_000;
    const MAX_STRESS_PAUSE_NANOS: u64 = 200_000;
    const LCG_MULTIPLIER: u64 = 6_364_136_223_846_793_005;
    const LCG_INCREMENT: u64 = 1_442_695_040_888_963_407;
    const CHILD_PARKED: &str = "HYDRANT_TEST_CHILD_PARKED";

    fn publish_from_a_thread(
        mut lane: Lane<Toy>,
        pauses: impl Iterator<Item = Duration> + Send + 'static,
    ) -> mpsc::Receiver<(u32, Instant)> {
        let (published, delivered) = mpsc::channel();
        thread::spawn(move || {
            for (version, pause) in (0..).zip(pauses) {
                thread::sleep(pause);
                while lane.publish(&ToyHeader { key: 0, version }, b"x").is_err() {
                    thread::yield_now();
                }
                published.send((version, Instant::now())).unwrap();
            }
        });
        delivered
    }

    fn deliveries(reader: &mut Reader<Toy>, updates: u32) -> Vec<(u32, Instant)> {
        let mut delivered = Vec::new();
        while delivered.len() < updates as usize {
            match poll(reader) {
                Step::Event(assembled) => delivered.push((assembled.version, Instant::now())),
                Step::Gap(cause, lost) => panic!("gap {cause:?} {lost:?}"),
                Step::End => panic!("the reader ended"),
                Step::Partial | Step::Empty => {}
            }
        }
        delivered
    }

    fn slowest_wake(
        published: mpsc::Receiver<(u32, Instant)>,
        delivered: Vec<(u32, Instant)>,
    ) -> Duration {
        published
            .iter()
            .zip(delivered)
            .map(|((published, at), (delivered, seen))| {
                assert_eq!(published, delivered);
                seen.saturating_duration_since(at)
            })
            .max()
            .unwrap_or_default()
    }

    #[test]
    fn a_reader_parked_on_an_empty_ring_is_woken_by_the_next_publish() {
        let scratch = ScratchDir::new("parked-wake");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        let pauses = std::iter::repeat_n(PARKED_PAUSE, WAKE_ROUNDS as usize);
        let published = publish_from_a_thread(stream.try_lane().unwrap(), pauses);
        let delivered = deliveries(&mut reader, WAKE_ROUNDS);
        let slowest = slowest_wake(published, delivered);
        assert!(slowest < WAKE_BOUND, "{slowest:?}");
    }

    #[test]
    fn a_parking_reader_loses_no_update_of_a_publisher_that_pauses_at_random() {
        let scratch = ScratchDir::new("parked-stress");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        let pauses = std::iter::successors(Some(1u64), |seed| {
            Some(
                seed.wrapping_mul(LCG_MULTIPLIER)
                    .wrapping_add(LCG_INCREMENT),
            )
        })
        .map(|seed| Duration::from_nanos((seed >> 33) % MAX_STRESS_PAUSE_NANOS))
        .take(STRESS_UPDATES as usize);
        let published = publish_from_a_thread(stream.try_lane().unwrap(), pauses);
        let delivered = deliveries(&mut reader, STRESS_UPDATES);
        let slowest = slowest_wake(published, delivered);
        assert!(slowest < PARK, "{slowest:?}");
    }

    #[test]
    fn the_reader_that_the_parked_kill_test_terminates() {
        let (Some(events), Some(parked)) = (
            std::env::var_os(CHILD_EVENTS),
            std::env::var_os(CHILD_PARKED),
        ) else {
            return;
        };
        let mut reader = Reader::<Toy>::connect(events).unwrap();
        std::fs::write(parked, b"").unwrap();
        loop {
            poll(&mut reader);
        }
    }

    #[test]
    fn a_reader_killed_while_parked_leaves_its_successor_every_update() {
        const PUBLISHED: u32 = 12;
        let scratch = ScratchDir::new("kill-parked");
        let (_system, stream) = toy_stream(&scratch.path);
        let parked = scratch.path.join("child-parked");
        let mut child = spawn_child(
            "the_reader_that_the_parked_kill_test_terminates",
            &[
                (CHILD_EVENTS, scratch.path.as_os_str()),
                (CHILD_PARKED, parked.as_os_str()),
            ],
        );
        assert!(await_file(&parked), "the child did not attach");
        thread::sleep(PARKED_PAUSE);
        child.kill().unwrap();
        child.wait().unwrap();

        let pauses = std::iter::repeat_n(Duration::ZERO, PUBLISHED as usize);
        let published = publish_from_a_thread(stream.try_lane().unwrap(), pauses);
        let mut successor = Reader::<Toy>::connect(&scratch.path).unwrap();
        let delivered = deliveries(&mut successor, PUBLISHED);
        assert_eq!(published.iter().count(), PUBLISHED as usize);
        assert_eq!(
            delivered
                .iter()
                .map(|(version, _)| *version)
                .collect::<Vec<_>>(),
            (0..PUBLISHED).collect::<Vec<_>>()
        );
    }

    struct ChildReader {
        reader: Reader<Toy>,
        cells: u64,
        report: PathBuf,
    }

    impl ChildReader {
        fn attach() -> Option<Self> {
            let events = std::env::var_os(CHILD_EVENTS)?;
            let cells = std::env::var(CHILD_CELLS).ok()?.parse().unwrap();
            let report = PathBuf::from(std::env::var_os(CHILD_REPORT)?);
            let reader = Reader::<Toy>::connect(events).unwrap();
            std::fs::write(report.with_extension("attached"), b"").unwrap();
            Some(Self {
                reader,
                cells,
                report,
            })
        }

        fn read(&mut self) -> Vec<u32> {
            let mut versions = Vec::new();
            while self.reader.stats().cells < self.cells {
                if let Step::Event(assembled) = poll(&mut self.reader) {
                    versions.push(assembled.version);
                }
            }
            versions
        }
    }

    fn report_versions(report: &Path, versions: &[u32]) {
        let versions: Vec<String> = versions.iter().map(u32::to_string).collect();
        let staged = report.with_extension("staged");
        std::fs::write(&staged, versions.join(",")).unwrap();
        std::fs::rename(staged, report).unwrap();
    }

    fn park_forever() -> ! {
        loop {
            thread::park();
        }
    }

    #[test]
    fn the_reader_that_the_kill_test_terminates() {
        let Some(mut child) = ChildReader::attach() else {
            return;
        };
        let versions = child.read();
        // a poll may read a second cell behind an update it holds, so the child says how many cells it took from the ring
        let cells = child.reader.stats().cells.to_string();
        std::fs::write(child.report.with_extension("cells"), cells).unwrap();
        report_versions(&child.report, &versions);
        park_forever();
    }

    #[test]
    fn the_reader_that_stops_and_keeps_running() {
        let Some(mut child) = ChildReader::attach() else {
            return;
        };
        let mut versions = child.read();
        versions.extend(finished(&mut child.reader));
        let ChildReader { reader, report, .. } = child;
        drop(reader);
        report_versions(&report, &versions);
        park_forever();
    }

    #[test]
    fn a_stopped_reader_that_keeps_running_leaves_the_lock_and_its_cursors_to_a_successor() {
        const PUBLISHED: u32 = 12;
        const CONSUMED: u32 = 5;
        let scratch = ScratchDir::new("stop-and-linger");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let mut publish = |versions: std::ops::Range<u32>| {
            for version in versions {
                lane.publish(&ToyHeader { key: 0, version }, b"x").unwrap();
            }
        };
        let report = scratch.path.join("child-report");
        let consumed = CONSUMED.to_string();
        let mut child = spawn_child(
            "the_reader_that_stops_and_keeps_running",
            &[
                (CHILD_EVENTS, scratch.path.as_os_str()),
                (CHILD_CELLS, OsStr::new(&consumed)),
                (CHILD_REPORT, report.as_os_str()),
            ],
        );
        assert!(
            await_file(&report.with_extension("attached")),
            "the child did not attach"
        );
        publish(0..CONSUMED);
        assert!(await_file(&report), "the child did not stop");
        let delivered_by_the_stopped = versions_in(&std::fs::read_to_string(&report).unwrap());

        publish(CONSUMED..PUBLISHED);
        let mut successor = Reader::<Toy>::connect(&scratch.path).unwrap();
        let resumed = drain(&mut successor);
        publish(PUBLISHED..PUBLISHED + 1);
        let next = drain(&mut successor);
        let outlived = child.try_wait().unwrap().is_none();
        child.kill().unwrap();
        child.wait().unwrap();

        assert!(
            outlived,
            "the stopped reader exited before its successor read"
        );
        assert_eq!(delivered_by_the_stopped, Vec::from_iter(0..CONSUMED));
        assert_eq!(resumed.versions, Vec::from_iter(CONSUMED..PUBLISHED));
        assert_eq!(next.versions, [PUBLISHED]);
        assert_eq!((resumed.lost, next.lost), (0, 0));
    }

    fn versions_in(text: &str) -> Vec<u32> {
        text.split(',')
            .filter(|version| !version.is_empty())
            .map(|version| version.parse().unwrap())
            .collect()
    }

    #[test]
    fn a_killed_reader_is_recovered_and_its_successor_reads_exactly_what_it_had_not_consumed() {
        const PUBLISHED: u32 = 12;
        const CONSUMED: u32 = 5;
        let scratch = ScratchDir::new("kill-and-recover");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut publisher = stream.try_lane().unwrap();
        let report = scratch.path.join("child-report");
        let consumed = CONSUMED.to_string();
        let mut child = spawn_child(
            "the_reader_that_the_kill_test_terminates",
            &[
                (CHILD_EVENTS, scratch.path.as_os_str()),
                (CHILD_CELLS, OsStr::new(&consumed)),
                (CHILD_REPORT, report.as_os_str()),
            ],
        );
        assert!(
            await_file(&report.with_extension("attached")),
            "the child did not attach"
        );
        for version in 0..PUBLISHED {
            let header = ToyHeader { key: 0, version };
            publisher.publish(&header, b"x").unwrap();
        }
        assert!(await_file(&report), "the child did not report");
        child.kill().unwrap();
        child.wait().unwrap();
        let delivered_by_the_dead = versions_in(&std::fs::read_to_string(&report).unwrap());
        let consumed = std::fs::read_to_string(report.with_extension("cells")).unwrap();
        let consumed: u32 = consumed.parse().unwrap();

        let mut successor = Reader::<Toy>::connect(&scratch.path).unwrap();
        let mut delivered = Vec::new();
        let mut gaps = Vec::new();
        loop {
            match poll(&mut successor) {
                Step::Event(assembled) => delivered.push(assembled.version),
                Step::Gap(cause, _) => gaps.push(cause),
                Step::Empty | Step::End => break,
                Step::Partial => {}
            }
        }
        assert!((CONSUMED..=CONSUMED + 1).contains(&consumed), "{consumed}");
        assert!(delivered_by_the_dead.len() <= consumed as usize);
        assert!(
            delivered_by_the_dead
                .iter()
                .all(|version| *version < consumed)
        );
        assert_eq!(delivered, (consumed..PUBLISHED).collect::<Vec<_>>());
        assert!(gaps.is_empty(), "{gaps:?}");
    }

    fn stop_and_resume(name: &str, published_while_stopped: u32) -> u64 {
        const CONSUMED: u32 = 3;
        let scratch = ScratchDir::new(name);
        let (_system, stream) = toy_stream(&scratch.path);
        let kept = published_while_stopped.min(TOY_CONFIG.capacity as u32);
        let mut lane = stream.try_lane().unwrap();
        let mut publish = |version| lane.publish(&ToyHeader { key: 0, version }, b"x");
        let next = CONSUMED + published_while_stopped;
        let mut first = Followed::default();

        let (resumed, revealed, rejected) = without_forks(|| {
            let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
            (0..CONSUMED).for_each(|version| publish(version).unwrap());
            first.until_delivered(&mut reader, CONSUMED);
            drop(reader);
            for version in CONSUMED..next {
                let _ = publish(version);
            }
            let mut successor = Reader::<Toy>::connect(&scratch.path).unwrap();
            let resumed = drain(&mut successor);
            publish(next).unwrap();
            let revealed = drain(&mut successor);
            (resumed, revealed, successor.stats().rejected_cells)
        });

        assert_eq!(first.versions, Vec::from_iter(0..CONSUMED));
        assert_eq!(resumed.versions, Vec::from_iter(CONSUMED..CONSUMED + kept));
        assert_eq!((resumed.lost, revealed.versions), (0, vec![next]));
        assert_eq!(revealed.lost, u64::from(published_while_stopped - kept));
        assert_eq!(revealed.lost, rejected);
        revealed.lost
    }

    #[test]
    fn a_stopped_reader_is_recovered_and_its_successor_reads_exactly_what_it_had_not_consumed() {
        const WITHIN_CAPACITY: u32 = 4;
        assert_eq!(stop_and_resume("stop-within", WITHIN_CAPACITY), 0);
    }

    #[test]
    fn the_successor_of_a_reader_stopped_while_the_ring_overflowed_reports_the_exact_loss_once() {
        const OVERFLOW: u32 = 2 * TOY_CONFIG.capacity as u32;
        assert!(stop_and_resume("stop-overflow", OVERFLOW) > 0);
    }

    /// The slot word a reader built on the earlier ring pins left: hydrant's owner tag above the active phase.
    const TAGGED_ACTIVE: u64 = (0xc1df_c469 << 32) | 1;
    /// The stage such a reader recorded in its lock for the join.
    const EARLIER_ATTACHED_STAGE: u64 = 0;

    fn queue_path(events: &Path) -> PathBuf {
        let stream = events.join(STREAMS_DIRECTORY).join(Toy::STREAM.as_str());
        std::fs::read_dir(stream)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                let name = path.file_name().unwrap().to_string_lossy();
                name.starts_with(QUEUE_FILE_NAME_PREFIX)
            })
            .unwrap()
    }

    /// The offset of the one word the join turned from free to active: the slot word.
    fn slot_word(unjoined: &[u8], joined: &[u8]) -> u64 {
        const WORD: usize = size_of::<u64>();
        let word =
            |bytes: &[u8], at: usize| u64::from_le_bytes(bytes[at..at + WORD].try_into().unwrap());
        let turned: Vec<usize> = (0..joined.len())
            .step_by(WORD)
            .filter(|at| word(unjoined, *at) == 0 && word(joined, *at) == 1)
            .collect();
        assert_eq!(turned.len(), 1, "{turned:?}");
        turned[0] as u64
    }

    fn overwrite(path: &Path, offset: u64, word: u64) {
        let file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
        file.write_all_at(&word.to_le_bytes(), offset).unwrap();
    }

    #[test]
    fn the_successor_of_a_reader_built_on_the_owner_tag_pins_reports_what_it_may_have_skipped() {
        const CONSUMED: u32 = 3;
        const WHILE_STOPPED: u32 = 4;
        let scratch = ScratchDir::new("owner-tag-successor");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let mut publish = |version| lane.publish(&ToyHeader { key: 0, version }, b"x").unwrap();
        let queue = queue_path(&scratch.path);
        let unjoined = std::fs::read(&queue).unwrap();
        let mut followed = Followed::default();

        without_forks(|| {
            let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
            let slot = slot_word(&unjoined, &std::fs::read(&queue).unwrap());
            (0..CONSUMED).for_each(&mut publish);
            followed.until_delivered(&mut reader, CONSUMED);
            drop(reader);
            overwrite(&queue, slot, TAGGED_ACTIVE);
            overwrite(
                &lock_path(&scratch.path),
                LOCK_STAGE.start as u64,
                EARLIER_ATTACHED_STAGE,
            );
            (CONSUMED..CONSUMED + WHILE_STOPPED).for_each(&mut publish);
            let mut successor = Reader::<Toy>::connect(&scratch.path).unwrap();
            publish(CONSUMED + WHILE_STOPPED);
            followed.drain(&mut successor);
        });

        let missed = Cause::MissedBeforeAttach {
            lane: 0,
            events: u64::from(CONSUMED + WHILE_STOPPED),
        };
        assert_eq!(followed.gaps, [missed]);
        assert_eq!(followed.versions, [0, 1, 2, CONSUMED + WHILE_STOPPED]);
    }

    fn finished(reader: &mut Reader<Toy>) -> Vec<u32> {
        with_writer(|writer| {
            let mut versions = Vec::new();
            reader.flush(writer, |read, writer| {
                if let Step::Event(sealed) = read {
                    versions.push(sealed.meta().version);
                    writer.commit(sealed);
                }
            });
            versions
        })
    }

    #[test]
    fn a_reader_stopped_inside_an_update_delivers_it_and_its_successor_tears_nothing() {
        const CHUNKS: usize = 3;
        let scratch = ScratchDir::new("stop-mid-update");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let large = vec![7; CHUNKS * Toy::CHUNK_CAPACITY];
        let header = |version| ToyHeader { key: 0, version };

        let (stopped, resumed) = without_forks(|| {
            let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
            lane.publish(&header(0), &large).unwrap();
            lane.publish(&header(1), b"x").unwrap();
            while reader.stats().cells == 0 {
                poll(&mut reader);
            }
            let stopped = finished(&mut reader);
            drop(reader);
            lane.publish(&header(2), b"x").unwrap();
            let mut successor = Reader::<Toy>::connect(&scratch.path).unwrap();
            (stopped, drain(&mut successor))
        });

        assert_eq!(stopped, [0]);
        assert_eq!((resumed.versions, resumed.lost), (vec![1, 2], 0));
    }

    fn poll_through_a_park_timeout(reader: &mut Reader<Toy>) {
        let started = Instant::now();
        while started.elapsed() < 2 * PARK {
            assert!(matches!(poll(reader), Step::Empty));
        }
    }

    #[test]
    fn a_reader_whose_last_poll_timed_out_in_a_park_finishes_and_its_successor_tears_nothing() {
        let scratch = ScratchDir::new("stop-after-park");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let header = |version| ToyHeader { key: 0, version };

        let (stopped, resumed) = without_forks(|| {
            let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
            lane.publish(&header(0), b"x").unwrap();
            Followed::default().until_delivered(&mut reader, 1);
            poll_through_a_park_timeout(&mut reader);
            let stopped = finished(&mut reader);
            drop(reader);
            lane.publish(&header(1), b"x").unwrap();
            let mut successor = Reader::<Toy>::connect(&scratch.path).unwrap();
            (stopped, drain(&mut successor))
        });

        assert!(stopped.is_empty(), "{stopped:?}");
        assert_eq!((resumed.versions, resumed.lost), (vec![1], 0));
    }

    #[test]
    fn an_update_whose_first_chunk_wakes_a_parked_reader_is_assembled_whole() {
        const CHUNKS: usize = 3;
        let scratch = ScratchDir::new("park-mid-update");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        poll_through_a_park_timeout(&mut reader);
        let publisher = thread::spawn(move || {
            thread::sleep(PARKED_PAUSE);
            let large = vec![7; CHUNKS * Toy::CHUNK_CAPACITY];
            lane.publish(&ToyHeader { key: 0, version: 0 }, &large)
                .unwrap();
        });

        let delivered = deliveries(&mut reader, 1);
        publisher.join().unwrap();
        assert_eq!(delivered[0].0, 0);
    }

    fn retaining(updates: u32) -> StreamConfig {
        StreamConfig {
            capacity: (Toy::MAX_CHUNKS as usize + updates as usize).next_power_of_two(),
            publisher_slots: 2,
            subscriber_slots: 1,
        }
    }

    #[test]
    fn a_reader_attaching_after_the_publisher_has_published_reports_what_it_missed_on_the_lanes_next_update()
     {
        const UPDATES: u32 = 40;
        let scratch = ScratchDir::new("late");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut publisher = stream.try_lane().unwrap();
        let mut publish = |version| {
            let header = ToyHeader { key: 0, version };
            publisher.publish(&header, b"x").unwrap();
        };
        (0..UPDATES).for_each(&mut publish);
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        let mut followed = Followed::default();
        followed.drain(&mut reader);
        assert!(followed.versions.is_empty() && followed.gaps.is_empty());

        publish(UPDATES);
        followed.drain(&mut reader);

        let missed = Cause::MissedBeforeAttach {
            lane: 0,
            events: u64::from(UPDATES),
        };
        assert_eq!(followed.gaps, [missed]);
        assert_eq!(followed.versions, [UPDATES]);
    }

    #[test]
    fn an_update_alone_in_the_ring_is_delivered_by_the_poll_that_reads_it() {
        let scratch = ScratchDir::new("alone");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let _idle = stream.try_lane().unwrap();
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        lane.publish(&ToyHeader { key: 0, version: 7 }, b"x")
            .unwrap();

        let read = poll(&mut reader);

        assert!(matches!(read, Step::Event(meta) if meta.version == 7));
        assert_eq!(reader.stats().cells, 1);
        assert_eq!(poll(&mut reader), Step::Empty);
    }

    #[test]
    fn the_poll_that_reads_an_update_looks_at_the_ring_once_more_and_keeps_what_it_finds() {
        let scratch = ScratchDir::new("second-look");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let _idle = stream.try_lane().unwrap();
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        for version in 1..=3 {
            lane.publish(&ToyHeader { key: 0, version }, b"x").unwrap();
        }

        let first = poll(&mut reader);
        let cells_after_first = reader.stats().cells;
        let second = poll(&mut reader);
        let cells_after_second = reader.stats().cells;
        let third = poll(&mut reader);

        assert!(matches!(first, Step::Event(meta) if meta.version == 1));
        assert!(matches!(second, Step::Event(meta) if meta.version == 2));
        assert!(matches!(third, Step::Event(meta) if meta.version == 3));
        // the second update was read behind the first and came out of what the lanes held, without another look at the ring
        assert_eq!((cells_after_first, cells_after_second), (2, 2));
        assert_eq!(poll(&mut reader), Step::Empty);
    }

    #[test]
    fn cells_the_ring_refused_are_counted_once_the_reader_finishes() {
        let scratch = ScratchDir::new("refused-counted");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        let refused = (0..2 * TOY_CONFIG.capacity as u32)
            .filter(|version| {
                let header = ToyHeader {
                    key: 0,
                    version: *version,
                };
                lane.publish(&header, b"x").is_err()
            })
            .count();
        assert!(refused > 0);

        finished(&mut reader);

        assert_eq!(reader.stats().rejected_cells, refused as u64);
    }

    #[test]
    fn an_update_is_released_by_the_drained_state_of_the_ring_while_another_lane_has_a_backlog() {
        const BACKLOG: u32 = 40;
        const SINGLE_KEY: u8 = 1;
        const BACKLOG_KEY: u8 = 7;
        let scratch = ScratchDir::new("backlog");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut backlog = stream.try_lane().unwrap();
        let mut single = stream.try_lane().unwrap();
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        let header = |key, version| ToyHeader { key, version };
        single.publish(&header(SINGLE_KEY, 1), b"x").unwrap();
        for version in 1..=BACKLOG {
            backlog
                .publish(&header(BACKLOG_KEY, version), b"x")
                .unwrap();
        }
        let mut cells_at_release = None;
        while cells_at_release.is_none() {
            match poll(&mut reader) {
                Step::Event(assembled) if assembled.key == SINGLE_KEY => {
                    cells_at_release = Some(reader.stats().cells);
                }
                Step::Empty => break,
                _ => {}
            }
        }
        let cells = cells_at_release.expect("the update was only released at the end of the data");
        assert!(cells < u64::from(BACKLOG), "released after {cells} cells");
    }

    fn stopped_after(polls: usize) -> (u64, usize, usize) {
        const BACKLOG: u32 = 40;
        const SINGLE_KEY: u8 = 1;
        const BACKLOG_KEY: u8 = 7;
        let scratch = ScratchDir::new(&format!("finish-after-{polls}"));
        let (_system, stream) = toy_stream(&scratch.path);
        let mut backlog = stream.try_lane().unwrap();
        let mut single = stream.try_lane().unwrap();
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        let header = |key, version| ToyHeader { key, version };
        single.publish(&header(SINGLE_KEY, 1), b"x").unwrap();
        for version in 1..=BACKLOG {
            backlog
                .publish(&header(BACKLOG_KEY, version), b"x")
                .unwrap();
        }
        let delivered = (0..polls)
            .filter(|_| matches!(poll(&mut reader), Step::Event(_)))
            .count();
        let finished = with_writer(|writer| {
            let mut events = 0;
            reader.flush(writer, |read, writer| {
                if let Step::Event(sealed) = read {
                    writer.commit(sealed);
                    events += 1;
                }
            });
            events
        });
        (reader.stats().cells, delivered, finished)
    }

    #[test]
    fn finishing_hands_out_every_update_read_from_the_ring_whatever_the_lanes_hold() {
        let mut held_at_some_stop = false;
        without_forks(|| {
            for polls in 1..=40 {
                let (cells, delivered, finished) = stopped_after(polls);
                assert_eq!(cells, (delivered + finished) as u64, "{polls} polls");
                held_at_some_stop |= finished > 0;
            }
        });
        assert!(held_at_some_stop);
    }

    #[test]
    fn a_second_reader_of_a_stream_is_refused_while_the_first_lives() {
        let scratch = ScratchDir::new("second-reader");
        let _stream = toy_stream(&scratch.path);
        without_forks(|| {
            let first = Reader::<Toy>::connect(&scratch.path).unwrap();
            let second = Reader::<Toy>::connect(&scratch.path);
            assert!(matches!(second, Err(ConnectError::ReaderRunning)));
            drop(first);
            assert!(Reader::<Toy>::connect(&scratch.path).is_ok());
        });
    }

    #[test]
    fn a_second_reader_is_refused_after_the_publisher_wiped_the_events_directory() {
        let scratch = ScratchDir::new("second-after-wipe");
        let stream = toy_stream(&scratch.path);
        let _first = Reader::<Toy>::connect(&scratch.path).unwrap();

        drop(stream);
        std::fs::remove_dir_all(&scratch.path).unwrap();
        let _successor = toy_stream(&scratch.path);

        let second = Reader::<Toy>::connect(&scratch.path);
        assert!(matches!(second, Err(ConnectError::ReaderRunning)));
    }

    #[test]
    fn the_record_of_a_killed_reader_survives_the_wipe_of_the_events_directory() {
        let scratch = ScratchDir::new("record-after-wipe");
        let stream = toy_stream(&scratch.path);
        kill_a_child_attached_to_the_stream(&scratch.path);
        let (recorded, stage) = (lock_record(&scratch.path), lock_stage(&scratch.path));

        drop(stream);
        std::fs::remove_dir_all(&scratch.path).unwrap();
        let _successor = toy_stream(&scratch.path);

        assert_eq!(stage, ATTACHED_STAGE);
        assert_eq!(lock_record(&scratch.path), recorded);
    }

    fn kill_a_child_attached_to_the_stream(events: &Path) {
        let report = events.join("child-report");
        let mut child = spawn_child(
            "the_reader_that_the_kill_test_terminates",
            &[
                (CHILD_EVENTS, events.as_os_str()),
                (CHILD_CELLS, OsStr::new("0")),
                (CHILD_REPORT, report.as_os_str()),
            ],
        );
        assert!(await_file(&report), "the child did not attach");
        child.kill().unwrap();
        child.wait().unwrap();
    }

    #[test]
    fn the_reader_that_the_attach_test_kills() {
        let Some(events) = std::env::var_os(CHILD_ATTACH_EVENTS) else {
            return;
        };
        let _reader = Reader::<Toy>::connect(events);
    }

    const LOCK_STAGE: std::ops::Range<usize> = 8..16;
    const ATTACHING_STAGE: u64 = u64::MAX;
    const ATTACHED_STAGE: u64 = 1;

    fn lock_path(events: &Path) -> PathBuf {
        let name = format!("reader-{}.lock", Toy::STREAM.as_str());
        RingDirs::from(events).state().join(name)
    }

    fn lock_record(events: &Path) -> Vec<u8> {
        std::fs::read(lock_path(events)).unwrap()
    }

    fn lock_stage(events: &Path) -> u64 {
        u64::from_le_bytes(lock_record(events)[LOCK_STAGE].try_into().unwrap())
    }

    fn kill_a_child_attached_up_to_the_connect(events: &Path) {
        let marker = events.join("child-connected");
        let mut child = spawn_child(
            "the_reader_that_the_attach_test_kills",
            &[
                (CHILD_ATTACH_EVENTS, events.as_os_str()),
                (crash_point::STOP_MARKER, marker.as_os_str()),
            ],
        );
        assert!(await_file(&marker), "the child did not connect");
        child.kill().unwrap();
        child.wait().unwrap();
    }

    #[test]
    fn a_hydrant_killed_between_connect_and_the_slot_record_does_not_leak_the_slot() {
        let scratch = ScratchDir::new("kill-mid-attach");
        let _stream = toy_stream(&scratch.path);

        kill_a_child_attached_up_to_the_connect(&scratch.path);

        assert!(lock_stage(&scratch.path) == ATTACHING_STAGE);
        let successor = Reader::<Toy>::connect(&scratch.path).unwrap();
        assert_eq!(successor.subscriber.slot_index(), ONLY_SUBSCRIBER_SLOT);
        assert!(lock_stage(&scratch.path) == ATTACHED_STAGE);
    }

    /// A second events directory that holds the same streams and names another state directory, as a mount of the first at another path does.
    fn mounted_elsewhere(events: &Path, elsewhere: &Path) {
        std::fs::create_dir_all(elsewhere).unwrap();
        std::os::unix::fs::symlink(
            events.join(STREAMS_DIRECTORY),
            elsewhere.join(STREAMS_DIRECTORY),
        )
        .unwrap();
    }

    #[test]
    fn a_hydrant_killed_between_its_intent_and_the_join_leaves_an_intent_that_recovers_no_slot_of_a_live_reader()
     {
        let scratch = ScratchDir::new("kill-before-join");
        let (events, elsewhere) = (scratch.path.join("events"), scratch.path.join("elsewhere"));
        let _stream = toy_stream(&events);
        mounted_elsewhere(&events, &elsewhere);
        let marker = scratch.path.join("child-intends");
        let mut child = spawn_child(
            "the_reader_that_the_attach_test_kills",
            &[
                (CHILD_ATTACH_EVENTS, events.as_os_str()),
                (crash_point::STOP_BEFORE_JOIN, marker.as_os_str()),
            ],
        );
        assert!(await_file(&marker), "the child did not write its intent");

        let beside_the_live_child = Reader::<Toy>::connect(&elsewhere).err();
        child.kill().unwrap();
        child.wait().unwrap();
        let left = lock_stage(&events);
        let (on_the_intent, kept, recovered) = without_forks(|| {
            let live = Reader::<Toy>::connect(&elsewhere).unwrap();
            let on_the_intent = Reader::<Toy>::connect(&events).err();
            let kept = lock_stage(&events);
            drop(live);
            let successor = Reader::<Toy>::connect(&events).unwrap();
            (on_the_intent, kept, successor.subscriber.slot_index())
        });

        assert!(matches!(
            beside_the_live_child,
            Some(ConnectError::ReaderRunning)
        ));
        assert_eq!((left, kept), (ATTACHING_STAGE, ATTACHING_STAGE));
        assert!(matches!(on_the_intent, Some(ConnectError::ReaderRunning)));
        assert_eq!(recovered, ONLY_SUBSCRIBER_SLOT);
        assert_eq!(lock_stage(&events), ATTACHED_STAGE);
    }

    #[test]
    fn a_full_ring_without_an_interrupted_attach_is_still_a_configuration_error() {
        let scratch = ScratchDir::new("foreign-subscriber");
        let _stream = toy_stream(&scratch.path);
        let foreign = published::<Toy>(&scratch.path)
            .unwrap()
            .try_connect_typed::<Toy>()
            .unwrap();

        let refused = Reader::<Toy>::connect(&scratch.path);

        assert!(matches!(
            refused,
            Err(ConnectError::SubscriberSlotsExhausted)
        ));
        drop(foreign);
    }

    #[test]
    fn an_attach_that_another_subscriber_refused_leaves_no_intent_and_the_next_start_is_refused_too()
     {
        let scratch = ScratchDir::new("failed-attach");
        let _stream = toy_stream(&scratch.path);
        let foreign = published::<Toy>(&scratch.path)
            .unwrap()
            .try_connect_typed::<Toy>()
            .unwrap();

        // A child forked while one start holds its locks would hold them into the next start, which would then be refused as a running reader.
        without_forks(|| {
            for _ in 0..2 {
                let refused = Reader::<Toy>::connect(&scratch.path);
                assert!(
                    matches!(refused, Err(ConnectError::SubscriberSlotsExhausted)),
                    "{:?}",
                    refused.err()
                );
                assert!(lock_record(&scratch.path).is_empty());
            }
        });
        drop(foreign);
    }

    struct Received {
        versions: Vec<u32>,
        lost: u64,
    }

    fn drain(reader: &mut Reader<Toy>) -> Received {
        let mut received = Received {
            versions: Vec::new(),
            lost: 0,
        };
        loop {
            match poll(reader) {
                Step::Event(assembled) => received.versions.push(assembled.version),
                Step::Gap(Cause::Dropped { events, .. }, _) => received.lost += events,
                Step::Gap(cause, lost) => panic!("unexpected gap {cause:?} {lost:?}"),
                Step::Empty | Step::End => return received,
                Step::Partial => {}
            }
        }
    }

    fn attempt_all(lane: &mut Lane<Toy>) {
        for version in 0..ATTEMPTS {
            let _ = lane.publish(&ToyHeader { key: 0, version }, b"x");
        }
    }

    #[test]
    fn a_lane_whose_last_attempts_were_rejected_reports_them_with_its_next_update() {
        let scratch = ScratchDir::new("quiet-tail");
        let (_system, stream) = toy_stream(&scratch.path);
        let mut lane = stream.try_lane().unwrap();
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        attempt_all(&mut lane);

        let quiet = drain(&mut reader);
        let next = ToyHeader {
            key: 0,
            version: ATTEMPTS,
        };
        lane.publish(&next, b"x").unwrap();
        let revealed = drain(&mut reader);

        let rejected = reader.stats().rejected_cells;
        assert!(rejected > 0, "the ring never filled up");
        assert_eq!(quiet.lost, 0);
        assert_eq!(revealed.lost, rejected);
        assert_eq!(revealed.versions, [ATTEMPTS]);
        assert_eq!(quiet.versions.len() as u64 + rejected, ATTEMPTS.into());
    }

    #[test]
    fn the_publisher_that_the_restart_test_kills() {
        let (Some(events), Some(first)) = (
            std::env::var_os(CHILD_RESTART_EVENTS),
            std::env::var(CHILD_RESTART_FIRST).ok(),
        ) else {
            return;
        };
        let events = PathBuf::from(events);
        let first: u32 = first.parse().unwrap();
        let system = enabled_system(&events);
        let stream = Stream::<Toy>::create(&system, retaining(RESTART_UPDATES)).unwrap();
        let mut lane = stream.try_lane().unwrap();
        for version in first..first + RESTART_UPDATES {
            lane.publish(&ToyHeader { key: 0, version }, b"x").unwrap();
        }
        std::fs::write(events.join(format!("published-{first}")), b"").unwrap();
        assert!(await_file(&events.join(format!("go-{first}"))));
        let version = first + RESTART_UPDATES;
        lane.publish(&ToyHeader { key: 0, version }, b"x").unwrap();
        loop {
            thread::park();
        }
    }

    fn publish_in_a_child(events: &Path, first: u32) -> Spawned {
        let first_text = first.to_string();
        let child = spawn_child(
            "the_publisher_that_the_restart_test_kills",
            &[
                (CHILD_RESTART_EVENTS, events.as_os_str()),
                (CHILD_RESTART_FIRST, OsStr::new(&first_text)),
            ],
        );
        assert!(
            await_file(&events.join(format!("published-{first}"))),
            "the publisher did not publish"
        );
        child
    }

    #[derive(Default)]
    struct Followed {
        versions: Vec<u32>,
        gaps: Vec<Cause>,
    }

    impl Followed {
        fn poll(&mut self, reader: &mut Reader<Toy>) -> Step<ToyMeta> {
            let read = poll(reader);
            match &read {
                Step::Event(assembled) => self.versions.push(assembled.version),
                Step::Gap(cause, _) => self.gaps.push(*cause),
                Step::Partial | Step::Empty | Step::End => {}
            }
            read
        }

        fn drain(&mut self, reader: &mut Reader<Toy>) {
            while self.poll(reader) != Step::Empty {}
        }

        fn until_delivered(&mut self, reader: &mut Reader<Toy>, updates: u32) {
            while self.versions.len() < updates as usize {
                self.poll(reader);
            }
        }

        fn until_reconnected(&mut self, reader: &mut Reader<Toy>) -> Duration {
            let started = Instant::now();
            while !self.gaps.contains(&Cause::Reconnected) && started.elapsed() < REATTACH_BOUND {
                self.poll(reader);
            }
            started.elapsed()
        }
    }

    #[test]
    fn a_reader_reattaches_to_the_publisher_that_replaces_a_killed_one_in_a_wiped_directory() {
        let scratch = ScratchDir::new("restart");
        let mut first = publish_in_a_child(&scratch.path, 0);
        let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
        let mut followed = Followed::default();
        std::fs::write(scratch.path.join("go-0"), b"").unwrap();
        followed.until_delivered(&mut reader, 1);

        first.kill().unwrap();
        first.wait().unwrap();
        std::fs::remove_dir_all(scratch.path.join(STREAMS_DIRECTORY)).unwrap();
        followed.drain(&mut reader);
        std::fs::remove_dir_all(&scratch.path).unwrap();
        let mut second = publish_in_a_child(&scratch.path, SECOND_PUBLISHER_FIRST);
        let reattached_in = followed.until_reconnected(&mut reader);
        std::fs::write(
            scratch.path.join(format!("go-{SECOND_PUBLISHER_FIRST}")),
            b"",
        )
        .unwrap();
        followed.until_delivered(&mut reader, 2);
        second.kill().unwrap();
        second.wait().unwrap();

        assert!(reattached_in < REATTACH_BOUND, "{reattached_in:?}");
        let missed = Cause::MissedBeforeAttach {
            lane: 0,
            events: u64::from(RESTART_UPDATES),
        };
        assert_eq!(followed.gaps, [missed, Cause::Reconnected, missed]);
        let published = [RESTART_UPDATES, SECOND_PUBLISHER_FIRST + RESTART_UPDATES];
        assert_eq!(followed.versions, published);
    }

    mod early_wake {
        use {
            super::*,
            crate::{
                journal::{Opened, Read, Watched, open_tiny},
                ring::toy::TOY_SEGMENT,
            },
            std::{
                sync::{
                    Arc,
                    atomic::{AtomicU64, Ordering::Relaxed},
                },
                task::{Context, Wake, Waker},
            },
        };

        const POOL: usize = 8;

        #[derive(Default)]
        struct Counted(AtomicU64);

        impl Wake for Counted {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Relaxed);
            }
        }

        #[test]
        fn a_parked_reader_wakes_a_parked_port_before_it_commits_the_first_update_of_a_burst() {
            let scratch = ScratchDir::new("early-wake");
            let (_system, stream) = toy_stream(&scratch.path);
            let mut reader = Reader::<Toy>::connect(&scratch.path).unwrap();
            let Opened {
                mut writer,
                mut ports,
                ..
            } = open_tiny::<ToyMeta>(TOY_SEGMENT, POOL, 1);
            let mut port = ports.remove(0);
            let wakes = Arc::new(Counted::default());
            let waker = Waker::from(Arc::clone(&wakes));
            let mut cursor = port.start();
            assert_eq!(
                port.watch(&Context::from_waker(&waker), cursor),
                Watched::Parked
            );
            let _published =
                publish_from_a_thread(stream.try_lane().unwrap(), std::iter::once(PARKED_PAUSE));

            let sealed = loop {
                match reader.poll(&mut writer) {
                    Step::Event(sealed) => break sealed,
                    Step::Empty | Step::Partial => {}
                    Step::Gap(..) | Step::End => panic!("the burst did not arrive"),
                }
            };
            assert_eq!(wakes.0.load(Relaxed), 1);
            writer.commit(sealed);
            assert!(matches!(port.read(&mut cursor), Read::Record(_)));
        }
    }
}
