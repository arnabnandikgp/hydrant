mod toy;

use {
    hydrant::{
        journal::{Cause, Ended, JournalConfig, Lost, Observer, Opened, SweepStats, Writer, open},
        shard::{Close, Opener, Pulled, Reason, SessionHandle, Shard, ShardReport, Tick},
    },
    std::{
        future::Future,
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Relaxed},
            mpsc,
        },
        task::{Context, Poll, Wake, Waker},
        thread,
        time::Duration,
    },
    tokio::task::{LocalSet, spawn_local, yield_now},
    toy::{Every, Everyone, Item, Recorder, put},
};

const HEAVY: usize = 16 << 20;
const TIGHT: usize = 40 << 20;
const ROOMY: usize = 64 << 20;
const EVICTING_PUTS: u64 = 12;
const SHARDS: usize = 9;
const CYCLES: u64 = 200;
const PING_INTERVAL: Duration = Duration::from_secs(4);
const PATIENCE: Duration = Duration::from_secs(10);
const INCOMPLETE: Close = Close {
    reason: Reason::Incomplete,
    resume: None,
};

struct Rig {
    writer: Writer<Item>,
    shard: Shard<Everyone>,
    opener: Opener<Everyone>,
    observer: Observer<Item>,
}

struct Counting {
    wakes: AtomicU64,
    thread: thread::Thread,
}

impl Wake for Counting {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Relaxed);
        self.thread.unpark();
    }
}

fn counting() -> (Arc<Counting>, Waker) {
    let counting = Arc::new(Counting {
        wakes: AtomicU64::new(0),
        thread: thread::current(),
    });
    (Arc::clone(&counting), Waker::from(counting))
}

fn wakes(counting: &Counting) -> u64 {
    counting.wakes.load(Relaxed)
}

fn rig(budget: usize) -> Rig {
    let Opened {
        writer,
        mut ports,
        observer,
    } = open(JournalConfig {
        budget,
        ports: 1,
        ..JournalConfig::default()
    })
    .unwrap();
    let (shard, opener) = Shard::new(ports.remove(0), Everyone::default());
    Rig {
        writer,
        shard,
        opener,
        observer,
    }
}

fn dormant(budget: usize) -> Rig {
    let mut rig = rig(budget);
    assert!(poll(&mut rig.shard).is_pending());
    rig
}

fn awake(budget: usize) -> (Rig, SessionHandle<Everyone>) {
    let rig = rig(budget);
    let keeper = rig.opener.open(Every(1), None).unwrap();
    (rig, keeper)
}

fn poll(shard: &mut Shard<Everyone>) -> Poll<ShardReport> {
    poll_with(shard, Waker::noop())
}

fn poll_with(shard: &mut Shard<Everyone>, waker: &Waker) -> Poll<ShardReport> {
    Pin::new(shard).poll(&mut Context::from_waker(waker))
}

fn park(shard: &mut Shard<Everyone>, counting: &Counting, waker: &Waker) {
    loop {
        let before = wakes(counting);
        assert!(poll_with(shard, waker).is_pending());
        if wakes(counting) == before {
            return;
        }
    }
}

fn append(writer: &mut Writer<Item>, slot: u64, size: usize) {
    put(writer, slot, slot, size);
    writer.end_sweep(SweepStats::default());
}

fn append_past_retention(writer: &mut Writer<Item>, first_slot: u64) {
    for slot in first_slot..first_slot + EVICTING_PUTS {
        append(writer, slot, HEAVY);
    }
}

fn drain(handle: &mut SessionHandle<Everyone>) -> (Vec<u64>, Pulled) {
    let mut recorder = Recorder::unbounded();
    let pulled = handle.pull(&mut Context::from_waker(Waker::noop()), &mut recorder);
    (recorder.ids(), pulled)
}

fn close_of(pulled: Pulled) -> Close {
    match pulled {
        Pulled::Closed(close) => close,
        other => panic!("expected a close, got {other:?}"),
    }
}

fn journal_with_a_gap_after_slot_10(rig: &mut Rig) {
    for slot in [5, 10] {
        append(&mut rig.writer, slot, 8);
        let _ = poll(&mut rig.shard);
    }
    rig.writer.gap(Cause::Reconnected, Lost::Unknown);
    for slot in [11, 12] {
        append(&mut rig.writer, slot, 8);
        let _ = poll(&mut rig.shard);
    }
}

#[test]
fn appends_do_not_wake_a_shard_without_a_session() {
    let mut rig = rig(ROOMY);
    let (counting, waker) = counting();
    assert!(poll_with(&mut rig.shard, &waker).is_pending());

    for slot in 1..=3 {
        append(&mut rig.writer, slot, 8);
    }

    assert_eq!(wakes(&counting), 0);
    assert!(poll_with(&mut rig.shard, &waker).is_pending());
    assert_eq!(rig.opener.report().delivered, 0);
}

#[test]
fn the_first_session_wakes_its_shard_which_then_parks_and_is_woken_by_appends() {
    let mut rig = rig(ROOMY);
    let (counting, waker) = counting();
    assert!(poll_with(&mut rig.shard, &waker).is_pending());

    let mut session = rig.opener.open(Every(1), None).unwrap();

    assert_eq!(wakes(&counting), 1);
    park(&mut rig.shard, &counting, &waker);
    let parked = wakes(&counting);
    append(&mut rig.writer, 1, 8);
    assert_eq!(wakes(&counting), parked + 1);
    assert!(poll_with(&mut rig.shard, &waker).is_pending());
    assert_eq!(drain(&mut session), (vec![1], Pulled::Idle));
}

#[test]
fn an_append_wakes_only_the_shards_that_have_a_session() {
    let Opened {
        mut writer, ports, ..
    } = open::<Item>(JournalConfig {
        budget: ROOMY,
        ports: SHARDS,
        ..JournalConfig::default()
    })
    .unwrap();
    let mut shards: Vec<_> = ports
        .into_iter()
        .map(|port| (Shard::new(port, Everyone::default()), counting()))
        .collect();
    for ((shard, _), (counted, waker)) in &mut shards {
        park(shard, counted, waker);
    }
    let ((shard, opener), (counted, waker)) = &mut shards[SHARDS / 2];
    let _session = opener.open(Every(1), None).unwrap();
    park(shard, counted, waker);
    let before: Vec<u64> = shards.iter().map(|(_, (count, _))| wakes(count)).collect();

    append(&mut writer, 1, 8);

    let woken: Vec<u64> = shards
        .iter()
        .zip(before)
        .map(|((_, (count, _)), before)| wakes(count) - before)
        .collect();
    let mut expected = vec![0; SHARDS];
    expected[SHARDS / 2] = 1;
    assert_eq!(woken, expected);
}

#[test]
fn a_shard_whose_last_session_closed_is_woken_at_most_once_more() {
    let mut rig = rig(ROOMY);
    let (counting, waker) = counting();
    let session = rig.opener.open(Every(1), None).unwrap();
    park(&mut rig.shard, &counting, &waker);
    drop(session);
    let parked = wakes(&counting);

    append(&mut rig.writer, 1, 8);
    assert_eq!(wakes(&counting), parked + 1);
    assert!(poll_with(&mut rig.shard, &waker).is_pending());
    for slot in 2..=4 {
        append(&mut rig.writer, slot, 8);
    }

    assert_eq!(wakes(&counting), parked + 1);
}

#[test]
fn a_dormant_shard_holds_no_segment_of_the_journal() {
    let mut unread = dormant(TIGHT);
    let mut stopped = rig(TIGHT);
    let (mut held, _keeper) = awake(TIGHT);
    let session = stopped.opener.open(Every(1), None).unwrap();
    for rig in [&mut unread, &mut stopped, &mut held] {
        append(&mut rig.writer, 1, 8);
        let _ = poll(&mut rig.shard);
    }
    drop(session);
    let _ = poll(&mut stopped.shard);

    for rig in [&mut unread, &mut stopped, &mut held] {
        append_past_retention(&mut rig.writer, 2);
    }

    assert!(stopped.observer.tail() > 0);
    assert_eq!(
        stopped.observer.retained_bytes(),
        unread.observer.retained_bytes()
    );
    assert_eq!(stopped.observer.tail(), unread.observer.tail());
    assert!(held.observer.tail() > unread.observer.tail());
}

#[test]
fn the_first_live_session_on_a_dormant_shard_starts_at_the_head() {
    let mut rig = dormant(ROOMY);
    for slot in 1..=3 {
        append(&mut rig.writer, slot, 8);
    }

    let mut session = rig.opener.open(Every(1), None).unwrap();
    for slot in 4..=5 {
        append(&mut rig.writer, slot, 8);
    }
    let _ = poll(&mut rig.shard);

    assert_eq!(drain(&mut session), (vec![4, 5], Pulled::Idle));
    assert_eq!(rig.opener.report().delivered, 2);
}

#[test]
fn a_session_opened_after_retention_passed_a_dormant_shard_sees_no_overrun() {
    let mut rig = rig(TIGHT);
    let earlier = rig.opener.open(Every(1), None).unwrap();
    append(&mut rig.writer, 1, 8);
    let _ = poll(&mut rig.shard);
    drop(earlier);
    let _ = poll(&mut rig.shard);
    append_past_retention(&mut rig.writer, 2);
    assert!(rig.observer.tail() > 0);

    let mut session = rig.opener.open(Every(1), None).unwrap();
    append(&mut rig.writer, 100, 8);
    let _ = poll(&mut rig.shard);

    assert_eq!(drain(&mut session), (vec![100], Pulled::Idle));
    let report = rig.opener.report();
    assert_eq!((report.delivered, report.overruns), (2, 0));
}

fn replayed_from(rig: &mut Rig, from: u64) -> ((Vec<u64>, Pulled), (Vec<u64>, Pulled)) {
    for slot in 1..=6 {
        append(&mut rig.writer, slot, 8);
        let _ = poll(&mut rig.shard);
    }
    let mut session = rig.opener.open(Every(2), Some(from)).unwrap();
    let replayed = drain(&mut session);
    for slot in 7..=10 {
        append(&mut rig.writer, slot, 8);
    }
    let _ = poll(&mut rig.shard);
    (replayed, drain(&mut session))
}

#[test]
fn a_replay_on_a_dormant_shard_returns_what_a_shard_that_never_slept_returns() {
    let (mut never_slept, _keeper) = awake(ROOMY);
    let mut slept = dormant(ROOMY);

    let expected = replayed_from(&mut never_slept, 3);
    let replayed = replayed_from(&mut slept, 3);

    assert_eq!(replayed, expected);
    assert_eq!(replayed.0, (vec![4, 6], Pulled::Idle));
    assert_eq!(replayed.1, (vec![8, 10], Pulled::Idle));
    assert_eq!(slept.opener.report().overruns, 0);
}

#[test]
fn a_replay_that_meets_a_gap_closes_on_a_dormant_shard_as_on_one_that_never_slept() {
    let (mut never_slept, _keeper) = awake(ROOMY);
    let mut slept = dormant(ROOMY);
    let closes = [&mut never_slept, &mut slept].map(|rig| {
        journal_with_a_gap_after_slot_10(rig);
        let mut replaying = rig.opener.open(Every(1), Some(11)).unwrap();
        append(&mut rig.writer, 13, 8);
        rig.writer.gap(Cause::Reconnected, Lost::Unknown);
        append(&mut rig.writer, 14, 8);
        let _ = poll(&mut rig.shard);
        drain(&mut replaying)
    });

    assert_eq!(closes[1], closes[0]);
    assert_eq!(closes[1].0, [11, 12, 13]);
    assert_eq!(
        closes[1].1,
        Pulled::Closed(Close {
            reason: Reason::Gap(Cause::Reconnected),
            resume: Some(14),
        })
    );
}

#[test]
fn a_replay_refused_on_a_dormant_shard_is_refused_as_on_one_that_never_slept() {
    let (mut never_slept, _keeper) = awake(ROOMY);
    let mut slept = dormant(ROOMY);

    let on_empty = slept.opener.open(Every(1), Some(5)).err();
    assert_eq!(on_empty, never_slept.opener.open(Every(1), Some(5)).err());
    assert_eq!(on_empty, Some(INCOMPLETE));

    for rig in [&mut never_slept, &mut slept] {
        journal_with_a_gap_after_slot_10(rig);
    }
    let below_the_floor = slept.opener.open(Every(1), Some(5)).err();
    assert_eq!(
        below_the_floor,
        never_slept.opener.open(Every(1), Some(5)).err()
    );
    assert_eq!(
        below_the_floor,
        Some(Close {
            resume: Some(11),
            ..INCOMPLETE
        })
    );
    assert!(poll(&mut slept.shard).is_pending());
    assert_eq!(slept.opener.report().delivered, 0);
}

#[test]
fn a_shard_sleeps_again_when_its_last_session_closes_and_serves_the_next_one() {
    let mut rig = rig(ROOMY);
    let (counting, waker) = counting();
    for cycle in 0..CYCLES {
        let (missed, served) = (2 * cycle + 1, 2 * cycle + 2);
        assert!(poll_with(&mut rig.shard, &waker).is_pending());
        let asleep = wakes(&counting);
        append(&mut rig.writer, missed, 8);
        assert_eq!(wakes(&counting), asleep);

        let mut session = rig.opener.open(Every(1), None).unwrap();
        append(&mut rig.writer, served, 8);
        park(&mut rig.shard, &counting, &waker);

        assert_eq!(drain(&mut session), (vec![served], Pulled::Idle));
        drop(session);
        append(&mut rig.writer, served, 8);
    }
    let report = rig.opener.report();
    assert_eq!((report.delivered, report.overruns), (CYCLES, 0));
}

#[test]
fn a_dormant_shard_finishes_when_the_journal_ends() {
    for ended in [Ended::SourceExhausted, Ended::Shutdown] {
        let mut rig = rig(TIGHT);
        let (counting, waker) = counting();
        let earlier = rig.opener.open(Every(1), None).unwrap();
        append(&mut rig.writer, 1, 8);
        park(&mut rig.shard, &counting, &waker);
        drop(earlier);
        append(&mut rig.writer, 2, 8);
        assert!(poll_with(&mut rig.shard, &waker).is_pending());
        append_past_retention(&mut rig.writer, 3);
        let asleep = wakes(&counting);

        rig.writer.close(ended);

        assert_eq!(wakes(&counting), asleep + 1);
        let Poll::Ready(report) = poll_with(&mut rig.shard, &waker) else {
            panic!("the shard should finish");
        };
        assert_eq!((report.delivered, report.overruns), (1, 0));
        let mut late = rig.opener.open(Every(1), None);
        match ended {
            Ended::Shutdown => {
                assert_eq!(late.err().map(|close| close.reason), Some(Reason::Shutdown))
            }
            Ended::SourceExhausted => assert_eq!(
                close_of(drain(late.as_mut().ok().unwrap()).1).reason,
                Reason::SourceExhausted
            ),
        }
    }
}

fn run_to_the_end(mut shard: Shard<Everyone>, asleep: mpsc::Sender<()>) -> ShardReport {
    let (_, waker) = counting();
    loop {
        if let Poll::Ready(report) = poll_with(&mut shard, &waker) {
            return report;
        }
        let _ = asleep.send(());
        thread::park();
    }
}

#[test]
fn a_shutdown_with_every_shard_dormant_ends_every_shard_thread() {
    let Opened {
        mut writer, ports, ..
    } = open::<Item>(JournalConfig {
        budget: ROOMY,
        ports: SHARDS,
        ..JournalConfig::default()
    })
    .unwrap();
    let (asleep, slept) = mpsc::channel();
    let (finished, reports) = mpsc::channel();
    for port in ports {
        let (asleep, finished) = (asleep.clone(), finished.clone());
        thread::spawn(move || {
            let (shard, _opener) = Shard::new(port, Everyone::default());
            let _ = finished.send(run_to_the_end(shard, asleep));
        });
    }
    for _ in 0..SHARDS {
        slept.recv_timeout(PATIENCE).unwrap();
    }
    append(&mut writer, 1, 8);

    writer.close(Ended::Shutdown);

    for _ in 0..SHARDS {
        let report = reports.recv_timeout(PATIENCE).unwrap();
        assert_eq!((report.delivered, report.overruns), (0, 0));
    }
}

#[test]
fn a_gap_appended_while_a_shard_is_dormant_closes_no_later_session_and_a_later_gap_does() {
    let mut rig = dormant(ROOMY);
    append(&mut rig.writer, 1, 8);
    rig.writer.gap(Cause::Reconnected, Lost::Unknown);
    append(&mut rig.writer, 2, 8);

    let mut session = rig.opener.open(Every(1), None).unwrap();
    append(&mut rig.writer, 3, 8);
    let _ = poll(&mut rig.shard);
    assert_eq!(drain(&mut session), (vec![3], Pulled::Idle));

    rig.writer.gap(Cause::Reconnected, Lost::Unknown);
    append(&mut rig.writer, 4, 8);
    let _ = poll(&mut rig.shard);

    let (ids, pulled) = drain(&mut session);
    assert_eq!(ids, []);
    assert_eq!(close_of(pulled).reason, Reason::Gap(Cause::Reconnected));
    assert_eq!(rig.opener.report().gaps, 1);
}

#[tokio::test(start_paused = true)]
async fn a_tick_on_a_dormant_shard_reads_nothing() {
    LocalSet::new()
        .run_until(async {
            let Opened {
                mut writer,
                mut ports,
                observer,
            } = open::<Item>(JournalConfig {
                budget: TIGHT,
                ports: 1,
                ..JournalConfig::default()
            })
            .unwrap();
            let (shard, opener) = Shard::ticking(
                ports.remove(0),
                Everyone::default(),
                Tick::new(PING_INTERVAL),
            );
            spawn_local(shard);
            yield_now().await;

            append_past_retention(&mut writer, 1);
            tokio::time::sleep(PING_INTERVAL).await;
            assert!(observer.tail() > 0);
            assert_eq!(opener.report().delivered, 0);

            let mut session = opener.open(Every(1), None).unwrap();
            append(&mut writer, 100, 8);
            tokio::time::sleep(PING_INTERVAL).await;

            assert_eq!(drain(&mut session), (vec![100], Pulled::Idle));
            let report = opener.report();
            assert_eq!((report.delivered, report.overruns), (1, 0));
        })
        .await;
}
