#![cfg(target_os = "linux")]

use {
    hydrant::journal::{
        Copied, Ended, Follower, Incomplete, JournalConfig, Next, Opened, Plain, Schema, Source,
        SweepStats, open,
    },
    hydrant_rdma::{
        ConnectError, Counters, Exporter, Pace, Remote, Secret, SeekError, Snapshot, Stop,
    },
    std::{
        env, fs, io,
        io::{BufRead, BufReader, Read, Write},
        net::{IpAddr, Ipv4Addr, SocketAddr},
        ops::Deref,
        path::{Path, PathBuf},
        process::{self, Child, ChildStdout, Command, Stdio},
        slice,
        sync::Barrier,
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
};

const DIR: &str = "HYDRANT_RDMA_DIR";
const PLAN: &str = "HYDRANT_RDMA_PLAN";
const PACE: &str = "HYDRANT_RDMA_PACE";
const DAEMON_TEST: &str = "daemon";
const EXPORTER_TEST: &str = "exporter";
const LISTENING: &str = "exporter listening on ";
const TEST_ADDR: &str = "HYDRANT_RDMA_TEST_ADDR";
const WILDCARD: &str = "0.0.0.0:0";
const SCHEMA: u64 = 0x5EED;
const BUDGET: usize = 16 << 20;
const LARGEST_UPDATE: usize = 4 << 20;
const OPEN_DRAFTS: usize = 1;
const EVENTS: u64 = 40;
const LARGE_EVERY: u64 = 10;
const INLINE_BYTES: [usize; 7] = [100, 300, 700, 2000, 40, 900, 5000];
const BURST: u64 = 8;
const PAUSE: Duration = Duration::from_millis(1);
const LARGE_BYTES: usize = 100 << 10;
const CHUNKED_ID: u64 = EVENTS - 1;
const CHUNKED_BYTES: usize = 3 << 20;
const SLOT: u64 = 20;
const BELOW_FLOOR: u64 = 0;
const FIRST_FLOOR: u64 = 1;
const STALL_BUDGET: usize = 64 << 20;
const STALL_LARGEST_UPDATE: usize = 64 << 10;
const STALL_EVENTS: u64 = 400;
const STALL_BYTES: usize = 32 << 10;
const STALL_FOR: Duration = Duration::from_millis(300);
const FLEET_EVENTS: u64 = 2000;
const FLEET_BYTES: usize = 1024;
const FLEET_READERS: usize = 16;
const READER_THREADS: usize = 4;
const LAG_EVENTS: u64 = 800;
const LAG_BYTES: usize = 8 << 10;
const LATE_AFTER: u64 = FLEET_EVENTS / 4;
const COUNTED_READERS: usize = 2;
const STOPPED_READERS: usize = 3;
const STOP_WITHIN: Duration = Duration::from_secs(5);
const REPEATED_STOPS: u64 = 50;
const SETTLE: Duration = Duration::from_millis(1);
const PATIENCE: Duration = Duration::from_secs(30);
const GONE_WITHIN: Duration = Duration::from_millis(250);
const VANISHING_READERS: usize = 200;
const STEADY_EVENTS: u64 = 4000;
const STEADY_BYTES: usize = 4 << 10;
const VANISH_AT: u64 = 1000;
const ACK_TIMEOUT_UNIT: Duration = Duration::from_nanos(4096);
const SMALLEST_ACK_TIMEOUT_EXPONENT: u32 = 10;
const GO: [u8; 1] = [1];
const SPIN: &str = "spin";
const PARK: &str = "park";
const MIXED: &str = "mixed";
const TRUSTING: &str = "trusting";
const STALL: &str = "stall";
const SEEK: &str = "seek";
const FLEET: &str = "fleet";
const LAG: &str = "lag";
const LATE: &str = "late";
const COUNTED: &str = "counted";
const STOPPED: &str = "stopped";
const STEADY: &str = "steady";
const GUARDED: &str = "guarded";
const REPLACED: &str = "replaced";
const SEATED: &str = "seated";
const MOVED: &str = "moved";
const MOVED_PROVEN: &str = "moved-proven";
const BOUNDED: &str = "bounded";
const HUGE: &str = "huge";
const SEATS: usize = 2;
const BACK_TO_BACK: usize = 8;
const REFUSED_WHILE_FULL: u64 = 3;
const READING: usize = 12;
const NO_LONGER_READING: usize = 4;
const STOP_BOUND: Duration = Duration::from_secs(2);
const HUGE_BUDGET: usize = 256 << 20;
const HUGE_LARGEST_UPDATE: usize = 16 << 20;
const HUGE_EVENTS: u64 = 4;
const HUGE_BYTES: usize = 12 << 20;
const SECRET_BYTE: u8 = 0x5a;
const WRONG_BYTE: u8 = 0xa5;

#[derive(Clone, Copy, Debug)]
#[repr(C)]
struct Id(u64);

// SAFETY: a repr(C) struct of one integer holds no pointer and is valid for every bit pattern
unsafe impl Plain for Id {}

impl Schema for Id {
    const SCHEMA: u64 = SCHEMA;
}

#[derive(Debug, PartialEq, Eq)]
struct Row {
    seq: u64,
    meta: u64,
    bytes: Vec<u8>,
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_remote_reader_delivers_what_a_same_box_follower_does_and_sees_the_exporter_die() {
    let dir = scratch(MIXED);
    let mut daemon = Spawned::daemon(&dir, MIXED);
    let mut same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Spawned::exporter(&dir, SPIN);
    let mut remote = Remote::<Id>::connect(exporter.listening()).unwrap();

    daemon.go();
    let expected = follow(&mut same_box, EVENTS - 1);
    let delivered = follow(&mut remote, EVENTS - 1);
    exporter.kill();
    let killed = Instant::now();
    let saw_gone = gone(&mut remote);
    let gone_after = killed.elapsed();
    eprintln!("gone after {gone_after:?}");

    assert_eq!(delivered.len(), EVENTS as usize);
    assert!(delivered.iter().any(|row| row.bytes.len() == LARGE_BYTES));
    assert!(delivered.iter().any(|row| row.bytes.len() == CHUNKED_BYTES));
    assert_eq!(delivered, expected);
    assert!(saw_gone);
    assert!(gone_after < GONE_WITHIN, "{gone_after:?}");
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_trusting_reader_lends_the_same_events_a_copying_reader_copies() {
    let dir = scratch(TRUSTING);
    let mut daemon = Spawned::daemon(&dir, MIXED);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Spawned::exporter(&dir, SPIN);
    let addr = exporter.listening();
    let mut copying = Remote::<Id>::connect(addr).unwrap();
    // SAFETY: the exporter is this test's own, which never writes over bytes a reader has not consumed
    let mut trusting = unsafe { Remote::<Id>::connect_trusting(addr) }.unwrap();

    daemon.go();
    let copied = follow(&mut copying, EVENTS - 1);
    let lent = follow_lent(&mut trusting, EVENTS - 1);

    assert_eq!(copied.len(), EVENTS as usize);
    assert!(lent.iter().any(|row| row.bytes.len() == CHUNKED_BYTES));
    assert_eq!(lent, copied);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_remote_reader_refused_a_slot_reads_on_where_it_was_and_seeks_to_a_held_one() {
    let dir = scratch(SEEK);
    let mut daemon = Spawned::daemon(&dir, MIXED);
    let mut same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Spawned::exporter(&dir, PARK);
    let mut remote = Remote::<Id>::connect(exporter.listening()).unwrap();

    daemon.go();
    let expected = follow(&mut same_box, EVENTS - 1);
    let mut delivered = follow(&mut remote, SLOT - 1);
    let below = remote.seek(BELOW_FLOOR);
    delivered.extend(follow(&mut remote, EVENTS - 1));
    remote.seek(SLOT).unwrap();
    let sought = follow(&mut remote, EVENTS - 1);

    assert_eq!(
        below,
        Err(Incomplete {
            complete_from: Some(FIRST_FLOOR)
        })
    );
    assert_eq!(delivered, expected);
    assert!(sought.len() < EVENTS as usize);
    assert_eq!(from_slot(&sought), from_slot(&expected));
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_remote_reader_that_stalls_is_lapped_and_seeks_back_losing_nothing() {
    let dir = scratch(STALL);
    let mut daemon = Spawned::daemon(&dir, STALL);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Spawned::exporter(&dir, PARK);
    let mut remote = Remote::<Id>::connect(exporter.listening()).unwrap();

    daemon.go();
    thread::sleep(STALL_FOR);
    let (delivered, laps) = follow_seeking_back(&mut remote, STALL_EVENTS - 1);

    assert!(laps > 0);

    let expected: Vec<_> = (0..STALL_EVENTS)
        .map(|id| (id, stall_payload(id)))
        .collect();
    let got: Vec<_> = delivered
        .into_iter()
        .map(|row| (row.meta, row.bytes))
        .collect();
    assert_eq!(got, expected);
}

#[test]
#[ignore = "needs an RDMA device"]
fn sixteen_readers_on_one_exporter_receive_the_same_events_in_order_and_none_lost() {
    let dir = scratch(FLEET);
    let mut daemon = Spawned::daemon(&dir, FLEET);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Serving::start(&dir, Pace::Parking);
    let remotes = exporter.connect(FLEET_READERS);

    daemon.go();
    let tracked = follow_on_threads(tracked(remotes), FLEET_EVENTS - 1, fleet_payload);
    let snapshot = exporter.snapshot_when(|snapshot| snapshot.events == FLEET_EVENTS);
    exporter.stop().unwrap();

    let all: Vec<u64> = (0..FLEET_EVENTS).collect();
    for reader in &tracked {
        assert_eq!(reader.ids, all);
        assert!(reader.intact);
        assert_eq!(reader.laps, 0);
    }
    assert_eq!(snapshot.readers, FLEET_READERS as u64);
    assert_eq!(snapshot.events, FLEET_EVENTS);
    assert_eq!((snapshot.lapped, snapshot.dropped), (0, 0));
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_that_stops_consuming_is_lapped_and_the_others_are_neither_delayed_nor_dropped() {
    let dir = scratch(LAG);
    let mut daemon = Spawned::daemon(&dir, LAG);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Serving::start(&dir, Pace::Spinning);
    let mut remotes = exporter.connect(2);
    let mut slow = remotes.pop().unwrap();

    daemon.go();
    let fast = follow_on_threads(tracked(remotes), LAG_EVENTS - 1, lag_payload);
    let (slow_ids, resumed_at) = drain_through_a_lap(&mut slow, LAG_EVENTS - 1);
    let snapshot = exporter.snapshot_when(|snapshot| snapshot.lapped > 0);

    assert_eq!(fast[0].ids, (0..LAG_EVENTS).collect::<Vec<_>>());
    assert!(fast[0].intact);
    assert_eq!(fast[0].laps, 0);
    let (resume, first_after) = resumed_at.expect("the stalled reader is told it was lapped");
    assert_eq!(resume, Some(first_after));
    assert!(slow_ids.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(slow_ids.last(), Some(&(LAG_EVENTS - 1)));
    assert!(snapshot.lapped >= 1);
    assert_eq!(snapshot.dropped, 0);
    assert_eq!(snapshot.readers, 2);
    exporter.stop().unwrap();
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_that_connects_mid_stream_starts_at_the_head() {
    let dir = scratch(LATE);
    let mut daemon = Spawned::daemon(&dir, FLEET);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Serving::start(&dir, Pace::Parking);
    let mut early = tracked(exporter.connect(1));

    daemon.go();
    round_robin(&mut early, LATE_AFTER, fleet_payload);
    early.extend(tracked(exporter.connect(1)));
    let followed = follow_on_threads(early, FLEET_EVENTS - 1, fleet_payload);

    let (early, late) = (&followed[0], &followed[1]);
    let first = late.ids[0];
    assert!(first > LATE_AFTER, "the late reader started at {first}");
    assert_eq!(late.ids, (first..FLEET_EVENTS).collect::<Vec<_>>());
    assert!(late.intact && early.intact);
    assert_eq!(early.ids, (0..FLEET_EVENTS).collect::<Vec<_>>());
    exporter.stop().unwrap();
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_stopped_exporter_returns_and_every_reader_sees_the_end() {
    let dir = scratch(STOPPED);
    let mut daemon = Spawned::daemon(&dir, FLEET);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Serving::start(&dir, Pace::Parking);
    let remotes = exporter.connect(STOPPED_READERS);

    daemon.go();
    let mut tracked = follow_on_threads(tracked(remotes), FLEET_EVENTS - 1, fleet_payload);
    let stopped = Instant::now();
    exporter.stop().unwrap();
    let returned_after = stopped.elapsed();

    assert!(returned_after < STOP_WITHIN, "{returned_after:?}");
    for reader in &mut tracked {
        assert_eq!(reader.ids.len() as u64, FLEET_EVENTS);
        assert_eq!(finish(&mut reader.remote), Finished::Ended(Ended::Shutdown));
    }
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_stop_delivers_what_each_reader_had_pending_and_then_the_end_every_time() {
    for pending in 0..REPEATED_STOPS {
        let dir = scratch(STOPPED);
        let mut daemon = Spawned::daemon(&dir, FLEET);
        let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
        let mut exporter = Serving::start(&dir, Pace::Parking);
        let remotes = exporter.connect(STOPPED_READERS);

        daemon.go();
        let mut tracked =
            follow_on_threads(tracked(remotes), FLEET_EVENTS - 1 - pending, fleet_payload);
        exporter.snapshot_when(|snapshot| snapshot.events == FLEET_EVENTS);
        exporter.stop().unwrap();

        for reader in &mut tracked {
            round_robin(slice::from_mut(reader), FLEET_EVENTS - 1, fleet_payload);
            assert_eq!(
                reader.ids,
                (0..FLEET_EVENTS).collect::<Vec<_>>(),
                "{pending}"
            );
            assert!(reader.intact);
            let finished = finish(&mut reader.remote);
            assert_eq!(finished, Finished::Ended(Ended::Shutdown), "{pending}");
        }
    }
}

#[test]
#[ignore = "needs an RDMA device"]
fn the_counters_match_what_happened() {
    let dir = scratch(COUNTED);
    let mut daemon = Spawned::daemon(&dir, FLEET);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Serving::start(&dir, Pace::Parking);
    let remotes = exporter.connect(COUNTED_READERS);
    let attached = exporter.snapshot_when(|snapshot| snapshot.readers == COUNTED_READERS as u64);

    daemon.go();
    let mut tracked = follow_on_threads(tracked(remotes), FLEET_EVENTS - 1, fleet_payload);
    let followed = exporter.snapshot_when(|snapshot| snapshot.events == FLEET_EVENTS);
    drop(tracked.pop());
    let left = exporter.snapshot_when(|snapshot| snapshot.readers == 1);

    let payloads = FLEET_EVENTS * FLEET_BYTES as u64;
    assert_eq!(attached.readers, COUNTED_READERS as u64);
    assert_eq!(followed.events, FLEET_EVENTS);
    assert!(followed.bytes >= COUNTED_READERS as u64 * payloads);
    assert_eq!((followed.lapped, followed.dropped), (0, 0));
    assert_eq!(left.readers, 1);
    assert_eq!(left.dropped, 0);
    exporter.stop().unwrap();
}

#[test]
#[ignore = "needs an RDMA device"]
fn readers_that_vanish_together_hold_the_one_left_for_less_than_one_ack_timeout() {
    let dir = scratch(STEADY);
    let mut daemon = Spawned::daemon(&dir, STEADY);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Spawned::exporter(&dir, SPIN);
    let addr = exporter.listening();
    let mut kept = Remote::<Id>::connect(addr).unwrap();
    let vanishing: Vec<_> = (0..VANISHING_READERS)
        .map(|_| Remote::<Id>::connect(addr).unwrap())
        .collect();

    daemon.go();
    let (arrivals, vanished) = thread::scope(|scope| {
        let vanished = scope.spawn(|| {
            let followed = follow_on_threads(tracked(vanishing), VANISH_AT, steady_payload);
            let vanished = Instant::now();
            drop(followed);
            vanished
        });
        let arrivals = arrivals(&mut kept, STEADY_EVENTS - 1);
        (arrivals, vanished.join().unwrap())
    });
    let worst = arrivals
        .windows(2)
        .filter(|pair| pair[1].1 > vanished)
        .map(|pair| pair[1].1 - pair[0].1)
        .max()
        .unwrap_or_default();

    let ids: Vec<u64> = arrivals.iter().map(|(id, _)| *id).collect();
    assert_eq!(ids, (0..STEADY_EVENTS).collect::<Vec<_>>());
    let bound = PAUSE + ACK_TIMEOUT_UNIT * (1 << SMALLEST_ACK_TIMEOUT_EXPONENT);
    assert!(worst < bound, "worst gap {worst:?}");
}

#[test]
#[ignore = "needs an RDMA device"]
fn only_a_reader_holding_the_exporters_secret_is_admitted() {
    let dir = scratch(GUARDED);
    let mut daemon = Spawned::daemon(&dir, FLEET);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let secret = Secret::from_bytes([SECRET_BYTE; Secret::BYTES]);
    let wrong = Secret::from_bytes([WRONG_BYTE; Secret::BYTES]);
    let mut exporter = Serving::guarded(&dir, &secret);
    let admitted = Remote::<Id>::dialing(exporter.addr)
        .secret(&secret)
        .connect()
        .unwrap();
    let with_a_wrong_secret = Remote::<Id>::dialing(exporter.addr)
        .secret(&wrong)
        .connect();
    let without_a_secret = Remote::<Id>::connect(exporter.addr);
    let mut unguarded = Serving::start(&dir, Pace::Parking);
    let proving_to_the_unguarded = Remote::<Id>::dialing(unguarded.addr)
        .secret(&secret)
        .connect();

    daemon.go();
    let followed = follow_on_threads(tracked(vec![admitted]), FLEET_EVENTS - 1, fleet_payload);

    assert!(matches!(
        with_a_wrong_secret,
        Err(ConnectError::Unauthenticated)
    ));
    assert!(matches!(
        without_a_secret,
        Err(ConnectError::Unauthenticated)
    ));
    assert!(matches!(
        proving_to_the_unguarded,
        Err(ConnectError::Unauthenticated)
    ));
    unguarded.stop().unwrap();
    assert_eq!(followed[0].ids, (0..FLEET_EVENTS).collect::<Vec<_>>());
    assert!(followed[0].intact);
    exporter.stop().unwrap();
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_arriving_after_the_journal_ended_is_served_the_journal_that_replaced_it() {
    let dir = scratch(REPLACED);
    let mut first = Spawned::daemon(&dir, FLEET);
    drop(Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap());
    let mut exporter = Serving::start(&dir, Pace::Parking);
    let early = exporter.connect(1);

    first.go();
    let mut early = follow_on_threads(tracked(early), FLEET_EVENTS - 1, fleet_payload);
    first.kill();
    let ended = finish(&mut early[0].remote);
    let mut second = Spawned::daemon(&dir, FLEET);
    drop(Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap());
    let late = exporter.connect(1);
    second.go();
    let late = follow_on_threads(tracked(late), FLEET_EVENTS - 1, fleet_payload);

    assert_eq!(ended, Finished::Gone);
    assert_eq!(late[0].ids, (0..FLEET_EVENTS).collect::<Vec<_>>());
    assert!(late[0].intact);
    exporter.stop().unwrap();
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_slot_reader_past_the_seats_is_told_busy_reads_on_and_gets_in_once_a_seat_is_free() {
    let dir = scratch(SEATED);
    let mut daemon = Spawned::daemon(&dir, FLEET);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let exporter = Exporter::<Id>::binding(&dir)
        .slot_readers(SEATS)
        .bind(WILDCARD)
        .unwrap();
    let mut exporter = Serving::over(exporter, Pace::Parking);
    let remotes = exporter.connect(SEATS + 1);

    daemon.go();
    let mut seated = follow_on_threads(tracked(remotes), FLEET_EVENTS - 1, fleet_payload);
    let mut past = seated.pop().unwrap().remote;
    for reader in &mut seated {
        reader.remote.seek_to(SLOT).unwrap();
    }
    let refused = past.seek_to(SLOT);
    let through_the_trait = past.seek(SLOT);
    let reads_on = matches!(past.next(), Next::Idle);
    drop(seated.pop());
    let retried = seek_when_not_busy(&mut past, SLOT);
    let mut past = Tracked::new(past);
    round_robin(slice::from_mut(&mut past), FLEET_EVENTS - 1, fleet_payload);

    assert!(matches!(refused, Err(SeekError::Busy)), "{refused:?}");
    assert_eq!(
        through_the_trait,
        Err(Incomplete {
            complete_from: None
        })
    );
    assert!(reads_on);
    assert!(retried.is_ok(), "{retried:?}");
    assert!(past.intact && past.ids.contains(&SLOT));
    assert_eq!(past.ids.last(), Some(&(FLEET_EVENTS - 1)));
    exporter.stop().unwrap();
}

#[test]
#[ignore = "needs an RDMA device"]
fn every_seated_reader_of_a_full_exporter_seeks_at_once_and_each_stays_on_its_own_seat() {
    every_seated_reader_moves_at_once(MOVED, None);
}

#[test]
#[ignore = "needs an RDMA device"]
fn seated_readers_holding_the_secret_seek_at_once_and_each_stays_on_its_own_seat() {
    let secret = Secret::from_bytes([SECRET_BYTE; Secret::BYTES]);
    every_seated_reader_moves_at_once(MOVED_PROVEN, Some(&secret));
}

fn every_seated_reader_moves_at_once(name: &str, secret: Option<&Secret>) {
    let dir = scratch(name);
    let mut daemon = Spawned::daemon(&dir, FLEET);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let binding = Exporter::<Id>::binding(&dir).slot_readers(SEATS);
    let binding = match secret {
        Some(secret) => binding.secret(secret),
        None => binding,
    };
    let mut exporter = Serving::over(binding.bind(WILDCARD).unwrap(), Pace::Parking);
    let dial = || match secret {
        Some(secret) => Remote::<Id>::dialing(exporter.addr)
            .secret(secret)
            .connect(),
        None => Remote::<Id>::connect(exporter.addr),
    };
    let remotes = (0..SEATS + 2).map(|_| dial().unwrap()).collect();

    daemon.go();
    let mut seated = follow_on_threads(tracked(remotes), FLEET_EVENTS - 1, fleet_payload);
    let mut spare = seated.pop().unwrap().remote;
    let mut past = seated.pop().unwrap().remote;
    for reader in &mut seated {
        reader.remote.seek_to(SLOT).unwrap();
    }
    let full_before = past.seek_to(SLOT);
    let together = Barrier::new(SEATS);
    let moved: Vec<_> = thread::scope(|scope| {
        let moving: Vec<_> = seated
            .iter_mut()
            .map(|reader| {
                scope.spawn(|| {
                    together.wait();
                    reader.remote.seek_to(SLOT)
                })
            })
            .collect();
        moving.into_iter().map(|moving| moving.join()).collect()
    });
    let full_after = past.seek_to(SLOT);
    let began = Instant::now();
    let moved_again: Vec<_> = seated
        .iter_mut()
        .flat_map(|reader| (0..BACK_TO_BACK).map(|_| reader.remote.seek_to(SLOT)))
        .collect();
    eprintln!(
        "{} seeks with no pause took {:?}",
        moved_again.len(),
        began.elapsed()
    );
    let full_at_last = past.seek_to(SLOT);
    let settled = exporter.snapshot_when(|seats| seats.stagings == SEATS as u64);
    for reader in &mut seated {
        reader.ids.clear();
    }
    thread::sleep(STALL_FOR);
    thread::scope(|scope| {
        for reader in &mut seated {
            scope.spawn(|| follow_seeking_back_when_lapped(reader, FLEET_EVENTS - 1));
        }
    });
    let read: Vec<_> = seated.iter().map(Tracked::read_from_the_slot).collect();
    let intact = seated.iter().all(|reader| reader.intact);
    let lapped = seated.iter().all(|reader| reader.laps > 0);
    drop(seated.pop());
    let past_gets_in = seek_when_not_busy(&mut past, SLOT);
    let one_more = spare.seek_to(SLOT);

    for full in [full_before, full_after, full_at_last, one_more] {
        assert!(matches!(full, Err(SeekError::Busy)), "{full:?}");
    }
    for moved in moved {
        assert!(matches!(moved, Ok(Ok(()))), "{moved:?}");
    }
    for moved in moved_again.into_iter().chain([past_gets_in]) {
        assert!(moved.is_ok(), "{moved:?}");
    }
    let seats = SEATS as u64;
    assert_eq!(
        (settled.seats, settled.replacing, settled.stagings),
        (seats, 0, seats)
    );
    assert_eq!(settled.busy, REFUSED_WHILE_FULL);
    for read in read {
        assert_eq!(read, (SLOT..FLEET_EVENTS).collect::<Vec<_>>());
    }
    assert!(intact && lapped);
    exporter.stop().unwrap();
}

/// Seeks to `slot`, again for as long as the exporter says it is busy.
fn seek_when_not_busy(remote: &mut Remote<Id>, slot: u64) -> Result<(), SeekError> {
    let started = Instant::now();
    let mut sought = remote.seek_to(slot);
    while matches!(sought, Err(SeekError::Busy)) && started.elapsed() < PATIENCE {
        thread::sleep(SETTLE);
        sought = remote.seek_to(slot);
    }
    sought
}

/// Reads to `last`, seeking back to the event after the last one read each time the reader is lapped.
fn follow_seeking_back_when_lapped(reader: &mut Tracked, last: u64) {
    let started = Instant::now();
    while !reader.done(last) && started.elapsed() < PATIENCE {
        let laps = reader.laps;
        reader.step(fleet_payload);
        if reader.laps > laps {
            let wanted = reader.ids.last().map_or(SLOT, |id| id + 1);
            reader.remote.seek_to(wanted).unwrap();
        }
    }
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_stop_with_sixteen_readers_four_of_them_no_longer_reading_returns_within_two_seconds() {
    let dir = scratch(BOUNDED);
    let mut daemon = Spawned::daemon(&dir, STEADY);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Serving::start(&dir, Pace::Parking);
    let mut reading = exporter.connect(READING + NO_LONGER_READING);
    let no_longer_reading = reading.split_off(READING);

    daemon.go();
    let mut reading = follow_on_threads(tracked(reading), STEADY_EVENTS - 1, steady_payload);
    exporter.snapshot_when(|snapshot| snapshot.events == STEADY_EVENTS);
    let stopped = Instant::now();
    exporter.stop().unwrap();
    let returned_after = stopped.elapsed();
    eprintln!("stopped sixteen readers in {returned_after:?}");

    assert!(returned_after < STOP_BOUND, "{returned_after:?}");
    for reader in &mut reading {
        assert_eq!(finish(&mut reader.remote), Finished::Ended(Ended::Shutdown));
    }
    drop(no_longer_reading);
}

#[test]
#[ignore = "needs an RDMA device"]
fn events_larger_than_a_software_device_carries_in_one_write_arrive_whole() {
    let dir = scratch(HUGE);
    let mut daemon = Spawned::daemon(&dir, HUGE);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Serving::start(&dir, Pace::Spinning);
    let remotes = exporter.connect(2);

    daemon.go();
    let followed = follow_on_threads(tracked(remotes), HUGE_EVENTS - 1, huge_payload);
    let snapshot = exporter.snapshot();

    for reader in &followed {
        assert_eq!(reader.ids, (0..HUGE_EVENTS).collect::<Vec<_>>());
        assert!(reader.intact);
    }
    assert_eq!(snapshot.dropped, 0);
    exporter.stop().unwrap();
}

#[test]
#[ignore = "spawned as the daemon of the end-to-end tests"]
fn daemon() {
    let (Ok(dir), Ok(plan)) = (env::var(DIR), env::var(PLAN)) else {
        return;
    };
    let (budget, largest_update) = match plan.as_str() {
        MIXED => (BUDGET, LARGEST_UPDATE),
        HUGE => (HUGE_BUDGET, HUGE_LARGEST_UPDATE),
        _ => (STALL_BUDGET, STALL_LARGEST_UPDATE),
    };
    let config = JournalConfig::sized_for(largest_update, OPEN_DRAFTS).with_budget(budget);
    let Opened { mut writer, .. } = open::<Id>(config.shared_at(dir, SCHEMA).unwrap()).unwrap();
    let mut stdin = std::io::stdin();
    stdin.read_exact(&mut [0; GO.len()]).unwrap();
    let (events, payload): (u64, fn(u64) -> Vec<u8>) = match plan.as_str() {
        STALL => (STALL_EVENTS, stall_payload),
        FLEET => (FLEET_EVENTS, fleet_payload),
        LAG => (LAG_EVENTS, lag_payload),
        STEADY => (STEADY_EVENTS, steady_payload),
        HUGE => (HUGE_EVENTS, huge_payload),
        _ => (EVENTS, mixed_payload),
    };
    for first in (0..events).step_by(BURST as usize) {
        for id in first..(first + BURST).min(events) {
            writer.put(&payload(id), Id(id), id);
        }
        writer.end_sweep(SweepStats::default());
        thread::sleep(PAUSE);
    }
    let _ = stdin.read(&mut [0; GO.len()]);
}

#[test]
#[ignore = "spawned as the exporter of the end-to-end tests"]
fn exporter() {
    let (Ok(dir), Ok(pace)) = (env::var(DIR), env::var(PACE)) else {
        return;
    };
    let pace: Pace = pace.parse().unwrap();
    let exporter = Exporter::<Id>::bind(Path::new(&dir), (test_address(), 0)).unwrap();
    println!("{LISTENING}{}", exporter.local_addr().unwrap());
    std::io::stdout().flush().unwrap();
    exporter.serve(pace).unwrap();
}

struct Serving {
    addr: SocketAddr,
    stop: Stop,
    counters: Counters,
    serving: Option<JoinHandle<io::Result<()>>>,
}

impl Serving {
    fn start(dir: &Path, pace: Pace) -> Self {
        Self::over(Exporter::<Id>::bind(dir, WILDCARD).unwrap(), pace)
    }

    fn guarded(dir: &Path, secret: &Secret) -> Self {
        let exporter = Exporter::<Id>::binding(dir)
            .secret(secret)
            .bind(WILDCARD)
            .unwrap();
        Self::over(exporter, Pace::Parking)
    }

    fn over(exporter: Exporter<Id>, pace: Pace) -> Self {
        let port = exporter.local_addr().unwrap().port();
        let addr = SocketAddr::from((test_address(), port));
        let (stop, counters) = (exporter.stopper(), exporter.counters());
        let serving = thread::spawn(move || exporter.serve(pace));
        Self {
            addr,
            stop,
            counters,
            serving: Some(serving),
        }
    }

    fn connect(&self, readers: usize) -> Vec<Remote<Id>> {
        (0..readers)
            .map(|_| Remote::<Id>::connect(self.addr).unwrap())
            .collect()
    }

    fn snapshot(&self) -> Snapshot {
        self.counters.snapshot()
    }

    fn snapshot_when(&self, reached: impl Fn(&Snapshot) -> bool) -> Snapshot {
        let started = Instant::now();
        let mut snapshot = self.snapshot();
        while !reached(&snapshot) && started.elapsed() < PATIENCE {
            thread::sleep(SETTLE);
            snapshot = self.snapshot();
        }
        snapshot
    }

    fn stop(&mut self) -> io::Result<()> {
        self.stop.stop();
        let serving = self.serving.take().expect("serving once");
        let started = Instant::now();
        while !serving.is_finished() && started.elapsed() < STOP_WITHIN {
            thread::sleep(SETTLE);
        }
        assert!(serving.is_finished(), "serve returns once stopped");
        serving.join().unwrap()
    }
}

impl Drop for Serving {
    fn drop(&mut self) {
        self.stop.stop();
    }
}

struct Spawned {
    child: Child,
    stdout: Option<BufReader<ChildStdout>>,
    listening: Option<SocketAddr>,
}

impl Spawned {
    fn daemon(dir: &Path, plan: &str) -> Self {
        let child = Command::new(env::current_exe().unwrap())
            .args([DAEMON_TEST, "--exact", "--ignored", "--nocapture"])
            .env(DIR, dir)
            .env(PLAN, plan)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        eprintln!("daemon pid {}", child.id());
        Self::over(child)
    }

    fn exporter(dir: &Path, pace: &str) -> Self {
        let mut child = Command::new(env::current_exe().unwrap())
            .args([EXPORTER_TEST, "--exact", "--ignored", "--nocapture"])
            .env(DIR, dir)
            .env(PACE, pace)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        eprintln!("exporter pid {}", child.id());
        let stdout = child.stdout.take().map(BufReader::new);
        Self {
            child,
            stdout,
            listening: None,
        }
    }

    fn over(child: Child) -> Self {
        Self {
            child,
            stdout: None,
            listening: None,
        }
    }

    fn listening(&mut self) -> SocketAddr {
        if let Some(addr) = self.listening {
            return addr;
        }
        let stdout = self.stdout.as_mut().unwrap();
        let addr = stdout
            .lines()
            .map(Result::unwrap)
            .find_map(|line| line.strip_prefix(LISTENING)?.parse().ok())
            .unwrap();
        *self.listening.insert(addr)
    }

    fn go(&mut self) {
        self.child.stdin.as_mut().unwrap().write_all(&GO).unwrap();
    }

    fn kill(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Spawned {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The address the tests reach their RDMA device through: `HYDRANT_RDMA_TEST_ADDR` when set, which picks the device that carries it, and otherwise loopback, which picks the first active RoCE v2 port with an IPv4 address.
fn test_address() -> IpAddr {
    match env::var(TEST_ADDR) {
        Ok(address) => address.parse().expect("an IP address to test through"),
        Err(_) => Ipv4Addr::LOCALHOST.into(),
    }
}

fn scratch(name: &str) -> TempPath {
    TempPath::new(&format!("rdma-{name}"))
}

/// A path under the system's temporary directory, named after `name` and this process, at which nothing is left once the value drops, whether the test passed or is unwinding from a panic. A test declares it before the processes it spawns into it, so that they are killed first.
struct TempPath(PathBuf);

impl TempPath {
    /// The path, cleared of whatever an earlier run left at it. Nothing is created there.
    fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("hydrant-{name}-{}", process::id()));
        remove(&path);
        Self(path)
    }
}

impl Deref for TempPath {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for TempPath {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        remove(&self.0);
    }
}

/// Removes what is at `path`: a directory with everything under it, or a file, link or socket.
fn remove(path: &Path) {
    let _ = fs::remove_dir_all(path).or_else(|_| fs::remove_file(path));
}

fn mixed_payload(id: u64) -> Vec<u8> {
    let len = match (id, id % LARGE_EVERY) {
        (CHUNKED_ID, _) => CHUNKED_BYTES,
        (_, 0) => LARGE_BYTES,
        _ => INLINE_BYTES[id as usize % INLINE_BYTES.len()],
    };
    pattern(id, len)
}

fn stall_payload(id: u64) -> Vec<u8> {
    pattern(id, STALL_BYTES)
}

fn fleet_payload(id: u64) -> Vec<u8> {
    pattern(id, FLEET_BYTES)
}

fn steady_payload(id: u64) -> Vec<u8> {
    pattern(id, STEADY_BYTES)
}

fn huge_payload(id: u64) -> Vec<u8> {
    pattern(id, HUGE_BYTES)
}

fn lag_payload(id: u64) -> Vec<u8> {
    pattern(id, LAG_BYTES)
}

fn pattern(id: u64, len: usize) -> Vec<u8> {
    (0..len).map(|at| (id as usize * 31 + at) as u8).collect()
}

fn from_slot(rows: &[Row]) -> Vec<&Row> {
    rows.iter().filter(|row| row.meta >= SLOT).collect()
}

fn follow<S: Source<Id>>(source: &mut S, last: u64) -> Vec<Row> {
    follow_taking(source, last, copy_payload)
}

fn follow_lent<S: Source<Id>>(source: &mut S, last: u64) -> Vec<Row> {
    follow_taking(source, last, lend_payload)
}

fn copy_payload<S: Source<Id>>(source: &mut S, len: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    assert_eq!(source.copy_into(0..len, &mut bytes), Copied::Whole);
    bytes
}

fn lend_payload<S: Source<Id>>(source: &mut S, len: usize) -> Vec<u8> {
    source.lend(0..len).expect("a lent payload").to_vec()
}

fn follow_taking<S: Source<Id>>(
    source: &mut S,
    last: u64,
    take: fn(&mut S, usize) -> Vec<u8>,
) -> Vec<Row> {
    let started = Instant::now();
    let mut rows = Vec::new();
    while rows.last().is_none_or(|row: &Row| row.meta != last) && started.elapsed() < PATIENCE {
        let (seq, meta, len) = match source.next() {
            Next::Event(event) => (event.seq, event.meta.0, event.len),
            Next::Idle => {
                source.park();
                continue;
            }
            other => panic!("unexpected {other:?}"),
        };
        let bytes = take(source, len);
        rows.push(Row { seq, meta, bytes });
    }
    rows
}

fn follow_seeking_back(remote: &mut Remote<Id>, last: u64) -> (Vec<Row>, usize) {
    let started = Instant::now();
    let (mut rows, mut laps) = (Vec::new(), 0);
    while rows.last().is_none_or(|row: &Row| row.meta != last) && started.elapsed() < PATIENCE {
        let (seq, meta, len) = match remote.next() {
            Next::Event(event) => (event.seq, event.meta.0, event.len),
            Next::Idle => {
                remote.park();
                continue;
            }
            Next::Lapped { resume } => {
                let wanted = rows.last().map_or(0, |row: &Row| row.meta + 1);
                assert!(
                    resume.unwrap_or_default() >= wanted,
                    "resume {resume:?} behind {wanted}"
                );
                laps += 1;
                remote.seek(wanted).unwrap();
                continue;
            }
            other => panic!("unexpected {other:?}"),
        };
        let mut bytes = Vec::new();
        assert_eq!(remote.copy_into(0..len, &mut bytes), Copied::Whole);
        rows.push(Row { seq, meta, bytes });
    }
    (rows, laps)
}

fn arrivals(remote: &mut Remote<Id>, last: u64) -> Vec<(u64, Instant)> {
    let started = Instant::now();
    let mut arrivals = Vec::new();
    while arrivals.last().is_none_or(|(id, _)| *id != last) && started.elapsed() < PATIENCE {
        match remote.next() {
            Next::Event(event) => arrivals.push((event.meta.0, Instant::now())),
            Next::Idle => {}
            other => panic!("unexpected {other:?}"),
        }
    }
    arrivals
}

struct Tracked {
    remote: Remote<Id>,
    ids: Vec<u64>,
    intact: bool,
    laps: usize,
    copied: Vec<u8>,
}

impl Tracked {
    fn new(remote: Remote<Id>) -> Self {
        Self {
            remote,
            ids: Vec::new(),
            intact: true,
            laps: 0,
            copied: Vec::new(),
        }
    }

    fn done(&self, last: u64) -> bool {
        self.ids.last() == Some(&last)
    }

    /// The events read from `SLOT` on, each once however many times a seek delivered it again.
    fn read_from_the_slot(&self) -> Vec<u64> {
        let mut read: Vec<_> = self.ids.iter().copied().filter(|id| *id >= SLOT).collect();
        read.sort_unstable();
        read.dedup();
        read
    }

    fn step(&mut self, payload: fn(u64) -> Vec<u8>) {
        let (id, len) = match self.remote.next() {
            Next::Event(event) => (event.meta.0, event.len),
            Next::Idle => return,
            Next::Lapped { .. } => {
                self.laps += 1;
                return;
            }
            other => panic!("unexpected {other:?}"),
        };
        let copied = self.remote.copy_into(0..len, &mut self.copied);
        self.intact &= copied == Copied::Whole && self.copied == payload(id);
        self.ids.push(id);
    }
}

fn tracked(remotes: Vec<Remote<Id>>) -> Vec<Tracked> {
    remotes.into_iter().map(Tracked::new).collect()
}

fn follow_on_threads(
    mut tracked: Vec<Tracked>,
    last: u64,
    payload: fn(u64) -> Vec<u8>,
) -> Vec<Tracked> {
    let share = tracked.len().div_ceil(READER_THREADS);
    thread::scope(|scope| {
        for group in tracked.chunks_mut(share) {
            scope.spawn(move || round_robin(group, last, payload));
        }
    });
    tracked
}

fn round_robin(group: &mut [Tracked], last: u64, payload: fn(u64) -> Vec<u8>) {
    let started = Instant::now();
    while !group.iter().all(|reader| reader.done(last)) && started.elapsed() < PATIENCE {
        for reader in group.iter_mut().filter(|reader| !reader.done(last)) {
            reader.step(payload);
        }
    }
}

fn drain_through_a_lap(
    remote: &mut Remote<Id>,
    last: u64,
) -> (Vec<u64>, Option<(Option<u64>, u64)>) {
    let started = Instant::now();
    let (mut ids, mut lapped, mut resumed_at) = (Vec::new(), None, None);
    while ids.last() != Some(&last) && started.elapsed() < PATIENCE {
        let id = match remote.next() {
            Next::Event(event) => event.meta.0,
            Next::Idle => continue,
            Next::Lapped { resume } => {
                lapped = Some(resume);
                continue;
            }
            other => panic!("unexpected {other:?}"),
        };
        if let Some(resume) = lapped.take() {
            resumed_at.get_or_insert((resume, id));
        }
        ids.push(id);
    }
    (ids, resumed_at)
}

#[derive(Debug, PartialEq, Eq)]
enum Finished {
    Ended(Ended),
    Gone,
    Waiting,
}

fn finish(source: &mut impl Source<Id>) -> Finished {
    let started = Instant::now();
    while started.elapsed() < PATIENCE {
        match source.next() {
            Next::Ended(ended) => return Finished::Ended(ended),
            Next::Gone => return Finished::Gone,
            Next::Idle => {
                source.park();
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    Finished::Waiting
}

fn gone(source: &mut impl Source<Id>) -> bool {
    let started = Instant::now();
    while started.elapsed() < PATIENCE {
        match source.next() {
            Next::Gone => return true,
            Next::Idle => {
                source.park();
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    false
}
