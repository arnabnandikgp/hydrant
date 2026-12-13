mod toy;

use {
    hydrant::{
        journal::{Cause, Ended, JournalConfig, Lost, Observer, Opened, SweepStats, Writer, open},
        pump::{INLINE_DRAFTS, Polled, Pump, Source},
        shard::{
            Close, ENTRY_QUEUE_BOUND, Evict, Opener, ParkPolicy, Pulled, Reason, SessionHandle,
            Shard, ShardReport,
        },
        shutdown::ShutdownSignal,
    },
    std::{
        future::Future,
        pin::Pin,
        rc::Rc,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Relaxed},
        },
        task::{Context, Poll, Wake, Waker},
        thread,
        time::{Duration, Instant},
    },
    toy::{Every, Everyone, Item, Recorder, put},
};

const HEAVY: usize = 16 << 20;
const TIGHT: usize = 40 << 20;
const ROOMY: usize = 64 << 20;

struct Rig {
    writer: Writer<Item>,
    shard: Shard<Everyone>,
    opener: Opener<Everyone>,
    observer: Observer<Item>,
}

fn rig_with(budget: usize, queue_bound: usize) -> Rig {
    let Opened {
        writer,
        mut ports,
        observer,
        ..
    } = open(JournalConfig::default().with_budget(budget).with_ports(1)).unwrap();
    let (shard, opener) =
        Shard::with_queue_bound(ports.remove(0), Everyone::default(), queue_bound);
    Rig {
        writer,
        shard,
        opener,
        observer,
    }
}

fn roomy() -> Rig {
    rig_with(ROOMY, ENTRY_QUEUE_BOUND)
}

fn publish(writer: &mut Writer<Item>) {
    writer.end_sweep(SweepStats::default());
}

fn poll(shard: &mut Shard<Everyone>) -> Poll<ShardReport> {
    Pin::new(shard).poll(&mut Context::from_waker(Waker::noop()))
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

fn poll_with(shard: &mut Shard<Everyone>, waker: &Waker) -> Poll<ShardReport> {
    Pin::new(shard).poll(&mut Context::from_waker(waker))
}

const SPIN: Duration = Duration::from_micros(1);
const PATIENCE: Duration = Duration::from_secs(10);

fn park_after_spinning(shard: &mut Shard<Everyone>, counting: &Counting, waker: &Waker) {
    let started = Instant::now();
    loop {
        let before = wakes(counting);
        assert!(poll_with(shard, waker).is_pending());
        if wakes(counting) == before {
            return;
        }
        assert!(started.elapsed() < PATIENCE, "the shard never parked");
    }
}

fn pull(handle: &mut SessionHandle<Everyone>, recorder: &mut Recorder) -> Pulled {
    handle.pull(&mut Context::from_waker(Waker::noop()), recorder)
}

fn drain(handle: &mut SessionHandle<Everyone>) -> (Vec<u64>, Pulled) {
    let mut recorder = Recorder::unbounded();
    let pulled = pull(handle, &mut recorder);
    (recorder.ids(), pulled)
}

fn close_of(pulled: Pulled) -> Close {
    match pulled {
        Pulled::Closed(close) => close,
        other => panic!("expected a close, got {other:?}"),
    }
}

#[test]
fn an_overrun_closes_every_routed_session_with_the_resume_slot() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        observer,
    } = rig_with(TIGHT, ENTRY_QUEUE_BOUND);
    let mut first = opener.open(Every(1), None).unwrap();
    let mut second = opener.open(Every(1), None).unwrap();
    for id in 0..10 {
        put(&mut writer, id + 1, id, HEAVY);
    }
    drop(writer);

    let Poll::Ready(report) = poll(&mut shard) else {
        panic!("the shard should finish");
    };

    assert_eq!(report.overruns, 1);
    let resume = observer.complete_from();
    for session in [&mut first, &mut second] {
        let close = close_of(drain(session).1);
        assert_eq!((close.reason, close.resume), (Reason::Overrun, resume));
    }
}

#[test]
fn a_gap_record_closes_sessions_after_the_events_before_it_with_the_gaps_resume_slot() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let mut session = opener.open(Every(1), None).unwrap();
    put(&mut writer, 1, 1, 1);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    put(&mut writer, 2, 2, 1);
    drop(writer);

    let Poll::Ready(report) = poll(&mut shard) else {
        panic!("the shard should finish");
    };
    let (ids, pulled) = drain(&mut session);

    assert_eq!((report.routed, report.gaps), (2, 1));
    assert_eq!(ids, [1]);
    let close = close_of(pulled);
    assert_eq!(close.reason, Reason::Gap(Cause::Reconnected));
    assert!(close.resume.is_some());
}

#[test]
fn a_closed_sessions_key_never_reaches_the_session_that_reuses_its_slot() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let first = opener.open(Every(1), None).unwrap();
    let old_key = first.key();
    drop(first);

    let mut second = opener.open(Every(1), None).unwrap();
    put(&mut writer, 1, 99, 1);
    publish(&mut writer);
    let _ = poll(&mut shard);

    assert_eq!(second.key().index(), old_key.index());
    assert_eq!(second.key().generation(), old_key.generation() + 1);
    let (ids, pulled) = drain(&mut second);
    assert_eq!(ids, [99]);
    assert_eq!(pulled, Pulled::Idle);
}

#[test]
fn a_lagged_session_dropped_late_does_not_disturb_the_session_in_its_slot() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = rig_with(TIGHT, ENTRY_QUEUE_BOUND);
    let mut stale = opener.open(Every(1), None).unwrap();
    for id in 0..3 {
        put(&mut writer, id + 1, id, 8);
    }
    publish(&mut writer);
    let _ = poll(&mut shard);
    for id in 3..20 {
        put(&mut writer, id + 1, id, HEAVY);
        publish(&mut writer);
        let _ = poll(&mut shard);
    }
    let lagged = close_of(drain(&mut stale).1);
    assert_eq!(lagged.reason, Reason::Lagged);

    drop(stale);
    let mut fresh = opener.open(Every(1), None).unwrap();
    put(&mut writer, 100, 500, 8);
    publish(&mut writer);
    let _ = poll(&mut shard);

    assert_eq!(drain(&mut fresh), (vec![500], Pulled::Idle));
}

fn journal_with_a_gap_after_slot_10(rig: &mut Rig) {
    put(&mut rig.writer, 5, 0, 8);
    put(&mut rig.writer, 10, 1, 8);
    rig.writer.gap(Cause::Reconnected, Lost::Unknown);
    put(&mut rig.writer, 11, 2, 8);
    put(&mut rig.writer, 12, 3, 8);
    publish(&mut rig.writer);
}

#[test]
fn following_the_resume_slot_after_a_reconnect_never_meets_it_again_and_misses_nothing_after_it() {
    let mut rig = rig_with(ROOMY, 1);
    let mut replaying = rig.opener.open(Every(1), None).unwrap();
    journal_with_a_gap_after_slot_10(&mut rig);
    let _ = poll(&mut rig.shard);

    let (ids, pulled) = drain(&mut replaying);
    let close = close_of(pulled);
    assert_eq!(ids, [0, 1]);
    assert_eq!(close.reason, Reason::Gap(Cause::Reconnected));
    let resume = close.resume.unwrap();
    assert_eq!(resume, 11);

    for _ in 0..3 {
        let mut retry = rig.opener.open(Every(1), Some(resume)).unwrap();
        assert_eq!(drain(&mut retry), (vec![2, 3], Pulled::Idle));
    }
}

#[test]
fn a_replay_that_would_cross_a_gap_is_refused_with_a_resume_slot_that_succeeds() {
    let mut rig = roomy();
    journal_with_a_gap_after_slot_10(&mut rig);
    let _ = poll(&mut rig.shard);

    let refused = rig.opener.open(Every(1), Some(10)).err().unwrap();
    assert_eq!(refused.reason, Reason::Incomplete);
    let resume = refused.resume.unwrap();
    assert!(resume > 10);

    for _ in 0..3 {
        let mut retry = rig.opener.open(Every(1), Some(resume)).unwrap();
        assert_eq!(drain(&mut retry), (vec![2, 3], Pulled::Idle));
    }
}

struct Xorshift(u64);

impl Xorshift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

struct Run {
    rig: Rig,
    sessions: Vec<(SessionHandle<Everyone>, Every, Vec<u64>)>,
    random: Xorshift,
    next_id: u64,
}

impl Run {
    fn new(seed: u64, queue_bound: usize, every: &[u64]) -> Self {
        let rig = rig_with(ROOMY, queue_bound);
        let sessions = every
            .iter()
            .map(|n| {
                (
                    rig.opener.open(Every(*n), None).unwrap(),
                    Every(*n),
                    Vec::new(),
                )
            })
            .collect();
        Self {
            rig,
            sessions,
            random: Xorshift(seed | 1),
            next_id: 0,
        }
    }

    fn append_burst(&mut self, most: u64) {
        for _ in 0..=self.random.below(most) {
            put(&mut self.rig.writer, self.next_id + 1, self.next_id, 8);
            self.next_id += 1;
        }
        publish(&mut self.rig.writer);
    }

    fn pull_burst(&mut self, index: usize, most: u64) {
        let limit = 1 + self.random.below(most) as usize;
        let (handle, _, seen) = &mut self.sessions[index];
        let mut recorder = Recorder::limited(limit);
        pull(handle, &mut recorder);
        seen.extend(recorder.ids());
    }

    fn step(&mut self) {
        match self.random.below(3) {
            0 => self.append_burst(40),
            1 => {
                let _ = poll(&mut self.rig.shard);
            }
            _ => {
                let index = self.random.below(self.sessions.len() as u64) as usize;
                self.pull_burst(index, 16);
            }
        }
    }

    fn finish(self) -> Vec<(Every, Vec<u64>)> {
        let Rig {
            writer, mut shard, ..
        } = self.rig;
        drop(writer);
        let _ = poll(&mut shard);
        self.sessions
            .into_iter()
            .map(|(mut handle, every, mut seen)| {
                let (rest, pulled) = drain(&mut handle);
                seen.extend(rest);
                assert_eq!(close_of(pulled).reason, Reason::Shutdown);
                (every, seen)
            })
            .collect()
    }
}

fn expected(every: Every, total: u64) -> Vec<u64> {
    (0..total).filter(|id| id % every.0 == 0).collect()
}

#[test]
fn a_session_whose_queue_fills_becomes_replaying_and_receives_every_record_once_in_order() {
    const RECORDS: u64 = 10_000;
    let mut run = Run::new(0x2545_F491_4F6C_DD1D, 4, &[3]);
    while run.next_id < RECORDS {
        run.step();
    }
    let total = run.next_id;

    let received = run.finish();

    assert_eq!(received[0].1, expected(received[0].0, total));
}

#[test]
fn replay_rejoins_live_exactly_at_the_routed_cursor() {
    for seed in 1..=200 {
        let bound = 1 + (seed % 6) as usize;
        let mut run = Run::new(seed * 0x9E37_79B9, bound, &[1, 2, 5]);
        for _ in 0..400 {
            run.step();
        }
        let total = run.next_id;

        for (every, seen) in run.finish() {
            assert_eq!(seen, expected(every, total), "seed {seed} bound {bound}");
        }
    }
}

#[test]
fn a_replaying_session_evicted_past_its_cursor_closes_lagged_with_the_resume_slot() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        observer,
    } = rig_with(TIGHT, 1);
    let mut stalled = opener.open(Every(1), None).unwrap();
    for id in 0..4 {
        put(&mut writer, id + 1, id, 100);
    }
    publish(&mut writer);
    let _ = poll(&mut shard);
    for id in 4..24 {
        put(&mut writer, id + 1, id, HEAVY);
        publish(&mut writer);
        let _ = poll(&mut shard);
    }

    let close = close_of(drain(&mut stalled).1);

    assert_eq!(close.reason, Reason::Lagged);
    assert_eq!(close.resume, observer.complete_from());
    assert!(close.resume.is_some());
    assert_eq!(opener.report().lagged, 1);
}

#[test]
fn memory_of_a_stalled_session_stays_constant() {
    const RECORDS: u64 = 100_000;
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let stalled = opener.open(Every(1), None).unwrap();
    let mut footprint = None;
    for id in 0..RECORDS {
        put(&mut writer, id + 1, id, 8);
        if id % 64 == 0 {
            publish(&mut writer);
            let _ = poll(&mut shard);
        }
        if id == RECORDS / 10 {
            footprint = Some(stalled.queue_capacity());
            assert!(stalled.queued() <= ENTRY_QUEUE_BOUND);
        }
    }
    publish(&mut writer);
    let _ = poll(&mut shard);

    assert_eq!(stalled.queued(), ENTRY_QUEUE_BOUND);
    assert_eq!(Some(stalled.queue_capacity()), footprint);
}

#[test]
fn an_idle_session_holds_no_queue_memory_until_its_first_entry() {
    let Rig { opener, .. } = roomy();

    let idle = opener.open(Every(1), None).unwrap();

    assert_eq!((idle.queued(), idle.queue_capacity()), (0, 0));
}

#[test]
fn a_replacement_applies_to_later_records_and_earlier_queued_ones_keep_the_old_subscription() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let mut session = opener.open(Every(2), None).unwrap();
    for id in 0..4 {
        put(&mut writer, id + 1, id, 8);
    }
    publish(&mut writer);
    let _ = poll(&mut shard);

    session.replace(Every(3), None).unwrap();
    for id in 4..10 {
        put(&mut writer, id + 1, id, 8);
    }
    publish(&mut writer);
    let _ = poll(&mut shard);

    let mut recorder = Recorder::unbounded();
    pull(&mut session, &mut recorder);
    assert_eq!(recorder.seen, [(0, 2), (2, 2), (6, 3), (9, 3)]);
}

fn routed_through_a_gap() -> (Rig, SessionHandle<Everyone>, std::rc::Rc<toy::Counts>) {
    let (router, counts) = Everyone::counting();
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = open::<Item>(JournalConfig::default()).unwrap();
    let (mut shard, opener) = Shard::new(ports.remove(0), router);
    let session = opener.open(Every(1), None).unwrap();
    put(&mut writer, 1, 1, 8);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    publish(&mut writer);
    let _ = poll(&mut shard);
    let rig = Rig {
        writer,
        shard,
        opener,
        observer,
    };
    (rig, session, counts)
}

#[test]
fn a_session_closed_by_a_gap_leaves_the_router_exactly_once() {
    let (_rig, mut session, counts) = routed_through_a_gap();
    assert_eq!(counts.removes.get(), 1);

    let (_, pulled) = drain(&mut session);
    assert!(matches!(pulled, Pulled::Closed(_)));
    drop(session);

    assert_eq!(counts.removes.get(), 1);
}

#[test]
fn a_session_dropped_while_its_close_is_pending_leaves_the_router_exactly_once() {
    let (_rig, session, counts) = routed_through_a_gap();

    drop(session);

    assert_eq!(counts.removes.get(), 1);
}

#[test]
fn a_replacement_that_replays_leaves_a_session_the_router_no_longer_holds_alone() {
    let (_rig, mut session, counts) = routed_through_a_gap();

    let _ = session.replace(Every(1), Some(0));
    drop(session);

    assert_eq!(counts.removes.get(), 1);
}

#[test]
fn a_replacement_costs_one_router_removal_and_one_insertion() {
    let (router, counts) = Everyone::counting();
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open::<Item>(JournalConfig::default()).unwrap();
    let (mut shard, opener) = Shard::new(ports.remove(0), router);
    let mut session = opener.open(Every(1), None).unwrap();
    put(&mut writer, 1, 1, 8);
    publish(&mut writer);
    let _ = poll(&mut shard);
    let before = (counts.inserts.get(), counts.removes.get());

    session.replace(Every(2), None).unwrap();

    assert_eq!(
        (
            counts.inserts.get() - before.0,
            counts.removes.get() - before.1
        ),
        (1, 1)
    );
    assert_eq!(opener.report().replaced, 1);
}

#[test]
fn a_replacement_with_from_replays_from_that_slot_and_drops_the_old_queue() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let mut session = opener.open(Every(1), None).unwrap();
    for id in 0..6 {
        put(&mut writer, id + 5, id, 8);
    }
    publish(&mut writer);
    let _ = poll(&mut shard);

    session.replace(Every(1), Some(8)).unwrap();

    let (ids, pulled) = drain(&mut session);
    assert_eq!(ids, [3, 4, 5]);
    assert_eq!(pulled, Pulled::Idle);
    put(&mut writer, 11, 6, 8);
    publish(&mut writer);
    let _ = poll(&mut shard);
    assert_eq!(drain(&mut session), (vec![6], Pulled::Idle));
}

#[test]
fn a_replay_on_an_empty_journal_is_refused_while_a_live_subscription_is_admitted() {
    let rig = roomy();

    let refused = rig.opener.open(Every(1), Some(5)).err().unwrap();

    assert_eq!(refused.reason, Reason::Incomplete);
    assert_eq!(refused.resume, None);
    assert!(rig.opener.open(Every(1), None).is_ok());
}

#[test]
fn a_replay_after_only_a_publisher_gap_is_refused_while_a_live_subscription_is_admitted() {
    let mut rig = roomy();
    rig.writer.gap(Cause::PublisherGone, Lost::Unknown);
    publish(&mut rig.writer);

    let refused = rig.opener.open(Every(1), Some(100)).err().unwrap();

    assert_eq!(refused.reason, Reason::Incomplete);
    assert_eq!(refused.resume, None);
    assert!(rig.opener.open(Every(1), None).is_ok());
}

#[test]
fn a_replacement_with_a_slot_below_the_complete_floor_closes_incomplete() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let mut session = opener.open(Every(1), None).unwrap();
    put(&mut writer, 10, 0, 8);
    publish(&mut writer);
    let _ = poll(&mut shard);

    let refused = session.replace(Every(1), Some(2)).unwrap_err();

    assert_eq!(refused.reason, Reason::Incomplete);
    assert!(refused.resume.is_some_and(|floor| floor > 2));
}

#[test]
fn an_event_no_session_matches_is_counted_as_routed_and_reaches_no_session() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let mut even = opener.open(Every(2), None).unwrap();
    put(&mut writer, 1, 1, 1);
    put(&mut writer, 2, 3, 1);
    publish(&mut writer);
    let _ = poll(&mut shard);

    assert_eq!(drain(&mut even), (vec![], Pulled::Idle));
    assert_eq!(opener.report().routed, 2);
}

#[test]
fn only_a_replacement_that_happened_is_counted_as_replaced() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let mut session = opener.open(Every(1), None).unwrap();
    put(&mut writer, 10, 0, 8);
    publish(&mut writer);
    let _ = poll(&mut shard);

    let refused = session.replace(Every(1), Some(2)).unwrap_err();
    assert_eq!(refused.reason, Reason::Incomplete);
    assert_eq!(opener.report().replaced, 0);

    session.replace(Every(1), Some(11)).unwrap();
    session.replace(Every(1), None).unwrap();
    assert_eq!(opener.report().replaced, 2);
}

#[test]
fn an_exhausted_source_drains_every_queue_then_closes_cleanly() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let mut live = opener.open(Every(1), None).unwrap();
    for id in 0..5 {
        put(&mut writer, id + 1, id, 8);
    }
    writer.close(Ended::SourceExhausted);
    let _ = poll(&mut shard);

    let (ids, pulled) = drain(&mut live);

    assert_eq!(ids, [0, 1, 2, 3, 4]);
    assert_eq!(close_of(pulled), Close::new(Reason::SourceExhausted, None));
}

#[test]
fn a_shutdown_resumes_from_the_horizon_of_the_last_delivered_record() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let mut live = opener.open(Every(1), None).unwrap();
    for id in 0..5 {
        put(&mut writer, id + 20, id, 8);
    }
    writer.close(Ended::Shutdown);
    let _ = poll(&mut shard);

    let close = close_of(drain(&mut live).1);

    assert_eq!(close.reason, Reason::Shutdown);
    assert_eq!(close.resume, Some(24));
}

struct NeverEvicted;

impl Evict for NeverEvicted {
    fn evict(&self) {}
}

const FIRST_SLOT: u64 = 20;

#[test]
fn a_session_drained_inside_the_first_slot_is_given_a_resume_slot_a_new_session_may_replay_from() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        observer,
    } = roomy();
    let draining = opener.evicting(Rc::new(NeverEvicted));
    let mut live = draining.open(Every(1), None).unwrap();
    for id in 0..3 {
        put(&mut writer, FIRST_SLOT, id, 8);
    }
    publish(&mut writer);
    let _ = poll(&mut shard);

    draining.drain();
    let (ids, pulled) = drain(&mut live);

    let close = close_of(pulled);
    assert_eq!(ids, [0, 1, 2]);
    assert_eq!(close.reason, Reason::Shutdown);
    assert_eq!(close.resume, observer.complete_from());
    assert_eq!(close.resume, Some(FIRST_SLOT + 1));
    assert!(opener.open(Every(1), close.resume).is_ok());
}

#[test]
fn a_draining_session_replaced_with_a_position_replays_up_to_the_drain_and_still_closes() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    let draining = opener.evicting(Rc::new(NeverEvicted));
    let mut live = draining.open(Every(1), None).unwrap();
    for id in 0..6 {
        put(&mut writer, id + 5, id, 8);
    }
    publish(&mut writer);
    let _ = poll(&mut shard);
    draining.drain();

    live.replace(Every(1), Some(8)).unwrap();
    put(&mut writer, 11, 6, 8);
    publish(&mut writer);
    let _ = poll(&mut shard);

    let (ids, pulled) = drain(&mut live);
    assert_eq!(ids, [3, 4, 5]);
    assert_eq!(close_of(pulled).reason, Reason::Shutdown);
}

#[test]
fn a_session_opened_after_the_journal_ended_replays_up_to_the_end_and_closes() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    put(&mut writer, 1, 0, 8);
    for id in 1..4 {
        put(&mut writer, id + 5, id, 8);
    }
    writer.close(Ended::SourceExhausted);
    let _ = poll(&mut shard);

    let mut replaying = opener.open(Every(1), Some(6)).unwrap();
    let mut live = opener.open(Every(1), None).unwrap();

    let (ids, pulled) = drain(&mut replaying);
    assert_eq!(ids, [1, 2, 3]);
    assert_eq!(close_of(pulled).reason, Reason::SourceExhausted);
    assert_eq!(close_of(drain(&mut live).1).reason, Reason::SourceExhausted);
}

#[test]
fn a_session_opened_from_a_slot_the_shard_has_not_routed_yet_waits_for_exactly_that_slot() {
    let Rig {
        mut writer,
        mut shard,
        opener,
        ..
    } = roomy();
    for id in 0..10 {
        put(&mut writer, id + 1, id, 8);
    }
    publish(&mut writer);

    let mut session = opener.open(Every(1), Some(8)).unwrap();
    let _ = poll(&mut shard);

    assert_eq!(drain(&mut session), (vec![7, 8, 9], Pulled::Idle));
}

#[test]
fn a_record_appended_while_the_shard_spins_is_delivered_without_a_wake() {
    let Rig {
        mut writer,
        shard,
        opener,
        ..
    } = roomy();
    let mut shard = shard.parking(ParkPolicy::default().with_spin(Duration::MAX));
    let mut session = opener.open(Every(1), None).unwrap();
    let (counting, waker) = counting();
    assert!(poll_with(&mut shard, &waker).is_pending());
    let spinning = wakes(&counting);

    put(&mut writer, 1, 1, 1);
    publish(&mut writer);
    assert_eq!(wakes(&counting), spinning);
    assert!(poll_with(&mut shard, &waker).is_pending());

    assert_eq!(drain(&mut session).0, [1]);
}

#[test]
fn a_record_appended_after_the_spin_expired_is_delivered_through_a_wake() {
    let Rig {
        mut writer,
        shard,
        opener,
        ..
    } = roomy();
    let mut shard = shard.parking(ParkPolicy::default().with_spin(SPIN));
    let mut session = opener.open(Every(1), None).unwrap();
    let (counting, waker) = counting();
    park_after_spinning(&mut shard, &counting, &waker);
    let parked = wakes(&counting);

    put(&mut writer, 1, 1, 1);
    publish(&mut writer);
    assert_eq!(wakes(&counting), parked + 1);
    assert!(poll_with(&mut shard, &waker).is_pending());

    assert_eq!(drain(&mut session).0, [1]);
}

#[test]
fn appends_racing_the_spin_to_park_transition_are_never_left_unseen() {
    const RECORDS: u64 = if cfg!(miri) { 40 } else { 20_000 };
    let Rig {
        mut writer,
        shard,
        opener,
        ..
    } = roomy();
    let mut shard = shard.parking(ParkPolicy::default().with_spin(SPIN));
    let mut session = opener.open(Every(1), None).unwrap();
    let (counting, waker) = counting();
    let appender = thread::spawn(move || {
        for id in 0..RECORDS {
            put(&mut writer, id + 1, id, 1);
            publish(&mut writer);
            if id % 7 == 0 {
                thread::yield_now();
            }
        }
        writer
    });

    let mut seen = Vec::new();
    while (seen.len() as u64) < RECORDS {
        let before = wakes(&counting);
        assert!(poll_with(&mut shard, &waker).is_pending());
        seen.extend(drain(&mut session).0);
        if wakes(&counting) == before && (seen.len() as u64) < RECORDS {
            let parked_at = Instant::now();
            thread::park_timeout(PATIENCE);
            assert!(
                parked_at.elapsed() < PATIENCE,
                "a wake was lost after {} records",
                seen.len()
            );
        }
    }
    let _writer = appender.join().unwrap();

    assert_eq!(seen, (0..RECORDS).collect::<Vec<_>>());
}

const SLOT_RECORDS: u64 = 7;
const LANE_DEPTH: usize = 89;
const STOP_AFTER: usize = 300;
const PULL_BURST: usize = 3;
const LAGGING_PACE: Duration = Duration::from_micros(50);

struct Lagging {
    taken: Arc<AtomicU64>,
    lanes: std::collections::VecDeque<u64>,
}

impl Lagging {
    fn put(writer: &mut Writer<Item>, id: u64) {
        put(writer, id / SLOT_RECORDS, id, 8);
    }
}

impl Source for Lagging {
    type Meta = Item;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, writer: &mut Writer<Item>) -> Polled {
        self.lanes.push_back(self.taken.fetch_add(1, Relaxed));
        if self.lanes.len() > LANE_DEPTH {
            Self::put(writer, self.lanes.pop_front().unwrap());
        }
        Polled::Empty
    }

    fn idle(&mut self) {
        thread::sleep(LAGGING_PACE);
    }

    fn finish(&mut self, writer: &mut Writer<Item>) {
        for id in self.lanes.drain(..) {
            Self::put(writer, id);
        }
    }
}

struct Stopping {
    shard: Shard<Everyone>,
    session: SessionHandle<Everyone>,
    ids: Vec<u64>,
    close: Option<Close>,
}

impl Stopping {
    fn step(&mut self) {
        let _ = poll(&mut self.shard);
        let mut recorder = Recorder::limited(PULL_BURST);
        if let Pulled::Closed(close) = pull(&mut self.session, &mut recorder) {
            self.close = Some(close);
        }
        self.ids.extend(recorder.ids());
    }
}

#[test]
fn a_shutdown_delivers_every_record_the_pump_appends_after_it_to_sessions_mid_queue_on_every_shard()
{
    let Opened {
        writer, mut ports, ..
    } = open(JournalConfig::default().with_budget(ROOMY).with_ports(2)).unwrap();
    let (signal, trigger) = ShutdownSignal::manual();
    let taken = Arc::new(AtomicU64::new(0));
    let source = Lagging {
        taken: Arc::clone(&taken),
        lanes: Default::default(),
    };
    let pump = thread::spawn(move || Pump::new(source, writer, signal).unwrap().run());
    let mut shards: Vec<Stopping> = ports
        .drain(..)
        .map(|port| {
            let (shard, opener) = Shard::new(port, Everyone::default());
            Stopping {
                session: opener.open(Every(1), None).unwrap(),
                shard,
                ids: Vec::new(),
                close: None,
            }
        })
        .collect();
    let started = Instant::now();

    while shards.iter().any(|stopping| stopping.close.is_none()) {
        shards.iter_mut().for_each(Stopping::step);
        if shards
            .iter()
            .all(|stopping| stopping.ids.len() >= STOP_AFTER)
        {
            trigger.request();
        }
        assert!(started.elapsed() < PATIENCE, "a session never closed");
    }

    let events = pump.join().unwrap().events;
    assert_eq!(events, taken.load(Relaxed));
    assert!(events as usize > STOP_AFTER + LANE_DEPTH);
    for stopping in shards {
        assert_eq!(stopping.ids, (0..events).collect::<Vec<_>>());
        assert_eq!(
            stopping.close,
            Some(Close::new(
                Reason::Shutdown,
                Some((events - 1) / SLOT_RECORDS)
            ))
        );
    }
}
