mod toy;

use {
    hydrant::{
        journal::{JournalConfig, Observer, Opened, SweepStats, Writer, open},
        shard::{ENTRY_QUEUE_BOUND, Evict, Opener, Pulled, Reason, SessionHandle, Shard, Tick},
    },
    std::{
        cell::{Cell, RefCell},
        future::Future,
        pin::Pin,
        rc::Rc,
        task::{Context, Waker},
        time::Duration,
    },
    tokio::{task::yield_now, time::advance},
    toy::{Every, Everyone, Item, Recorder, put},
};

const HEAVY: usize = 16 << 20;
const BUDGET: usize = 40 << 20;
const PING_INTERVAL: Duration = Duration::from_secs(4);
const TICK: Duration = Duration::from_secs(1);
const TICKS_TO_EVICT: usize = 2;
const SMALL: usize = 100;
const ROUTING_POLLS: usize = ENTRY_QUEUE_BOUND;
const HEAVY_RECORDS: u64 = 20;
const FILLER: usize = 8 << 10;
const FILLERS_PER_SWEEP: u64 = 64;

#[derive(Default)]
struct Evictions(Cell<usize>);

impl Evict for Evictions {
    fn evict(&self) {
        self.0.set(self.0.get() + 1);
    }
}

#[derive(Default)]
struct Reentering {
    opener: RefCell<Option<Opener<Everyone>>>,
    session: RefCell<Option<SessionHandle<Everyone>>>,
    evicted_when_called: Cell<Option<u64>>,
}

impl Evict for Reentering {
    fn evict(&self) {
        let opener = self.opener.borrow();
        let opener = opener.as_ref().expect("the evictor was given its opener");
        self.evicted_when_called.set(Some(opener.report().evicted));
        drop(self.session.take());
    }
}

struct Rig {
    writer: Writer<Item>,
    shard: Shard<Everyone>,
    opener: Opener<Everyone>,
    plain: Opener<Everyone>,
    evictions: Rc<Evictions>,
    observer: Observer<Item>,
}

fn rig() -> Rig {
    let Opened {
        writer,
        mut ports,
        observer,
    } = open(JournalConfig {
        budget: BUDGET,
        ports: 1,
        ..JournalConfig::default()
    })
    .unwrap();
    let (shard, opener) = Shard::ticking(
        ports.remove(0),
        Everyone::default(),
        Tick::new(PING_INTERVAL),
    );
    let evictions = Rc::new(Evictions::default());
    Rig {
        writer,
        shard,
        plain: opener.clone(),
        opener: opener.evicting(evictions.clone()),
        evictions,
        observer,
    }
}

impl Rig {
    async fn run_shard(&mut self) {
        let _ = Pin::new(&mut self.shard).poll(&mut Context::from_waker(Waker::noop()));
        yield_now().await;
    }

    async fn append(&mut self, id: u64, size: usize) {
        put(&mut self.writer, id + 1, id, size);
        self.writer.end_sweep(SweepStats::default());
        self.run_shard().await;
    }

    async fn pass_the_journal_beyond(&mut self, queued: u64) {
        for id in 0..queued {
            put(&mut self.writer, id + 1, id, SMALL);
        }
        self.writer.end_sweep(SweepStats::default());
        for _ in 0..ROUTING_POLLS {
            self.run_shard().await;
        }
        for id in queued..queued + HEAVY_RECORDS {
            self.append(id, HEAVY).await;
        }
    }

    async fn fill_the_queue_and_overflow_it(&mut self) -> u64 {
        for id in 0..ENTRY_QUEUE_BOUND as u64 {
            put(&mut self.writer, id + 1, id, SMALL);
        }
        self.writer.end_sweep(SweepStats::default());
        for _ in 0..ROUTING_POLLS {
            self.run_shard().await;
        }
        let overflow = self.observer.head();
        self.append(ENTRY_QUEUE_BOUND as u64, SMALL).await;
        overflow
    }

    async fn evict_the_oldest_segment(&mut self) {
        let mut id = ENTRY_QUEUE_BOUND as u64 + 1;
        while self.observer.tail() == 0 {
            for _ in 0..FILLERS_PER_SWEEP {
                put(&mut self.writer, id + 1, id, FILLER);
                id += 1;
            }
            self.writer.end_sweep(SweepStats::default());
            self.run_shard().await;
        }
    }

    async fn tick(&mut self) {
        advance(TICK).await;
        self.run_shard().await;
    }

    fn evicted(&self) -> usize {
        self.evictions.0.get()
    }

    fn open(&self) -> SessionHandle<Everyone> {
        self.opener.open(Every(1), None).unwrap()
    }
}

fn pull_with(session: &mut SessionHandle<Everyone>, mut sink: Recorder) -> Pulled {
    session.pull(&mut Context::from_waker(Waker::noop()), &mut sink)
}

#[tokio::test(start_paused = true)]
async fn a_live_session_that_is_never_polled_after_the_journal_passed_it_is_evicted_within_two_ticks()
 {
    let mut rig = rig();
    let _stalled = rig.open();
    rig.pass_the_journal_beyond(4).await;
    assert_eq!(rig.evicted(), 0);

    for _ in 0..TICKS_TO_EVICT {
        rig.tick().await;
    }

    assert_eq!(rig.evicted(), 1);
    assert_eq!(rig.opener.report().evicted, 1);
    assert_eq!(rig.opener.report().lagged, 0);
}

#[tokio::test(start_paused = true)]
async fn a_replaying_session_that_is_never_polled_after_the_journal_passed_its_queue_front_is_evicted_within_two_ticks()
 {
    let mut rig = rig();
    let _stalled = rig.open();
    let replay_cursor = rig.fill_the_queue_and_overflow_it().await;
    rig.evict_the_oldest_segment().await;
    assert!(rig.observer.tail() <= replay_cursor);

    for _ in 0..TICKS_TO_EVICT {
        rig.tick().await;
    }

    assert_eq!(rig.evicted(), 1);
}

#[tokio::test(start_paused = true)]
async fn an_evicted_session_is_evicted_once() {
    let mut rig = rig();
    let _stalled = rig.open();
    rig.pass_the_journal_beyond(4).await;

    for _ in 0..TICKS_TO_EVICT * 4 {
        rig.tick().await;
    }

    assert_eq!(rig.opener.report().evicted, 1);
}

#[tokio::test(start_paused = true)]
async fn a_session_polled_every_tick_is_never_evicted_and_closes_lagged() {
    let mut rig = rig();
    let mut slow = rig.open();
    rig.pass_the_journal_beyond(4).await;

    for _ in 0..TICKS_TO_EVICT * 4 {
        assert_eq!(pull_with(&mut slow, Recorder::limited(0)), Pulled::Full);
        rig.tick().await;
    }

    assert_eq!(rig.evicted(), 0);
    let Pulled::Closed(close) = pull_with(&mut slow, Recorder::unbounded()) else {
        panic!("a session behind the window closes when it reads");
    };
    assert_eq!(close.reason, Reason::Lagged);
    assert!(close.resume.is_some());
    assert_eq!(rig.opener.report().lagged, 1);
}

#[tokio::test(start_paused = true)]
async fn a_session_that_never_polls_but_is_inside_the_retained_window_is_not_evicted() {
    let mut rig = rig();
    let _idle = rig.open();
    rig.append(0, SMALL).await;
    rig.append(1, SMALL).await;

    for _ in 0..TICKS_TO_EVICT * 4 {
        rig.tick().await;
    }

    assert_eq!(rig.evicted(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_session_opened_without_an_evictor_is_never_evicted() {
    let mut rig = rig();
    let _stalled = rig.plain.open(Every(1), None).unwrap();
    rig.pass_the_journal_beyond(4).await;

    for _ in 0..TICKS_TO_EVICT * 4 {
        rig.tick().await;
    }

    assert_eq!(rig.opener.report().evicted, 0);
}

#[tokio::test(start_paused = true)]
async fn draining_a_connection_closes_only_its_sessions_with_the_shutdown_status_after_what_they_hold()
 {
    let mut rig = rig();
    let mut own = rig.open();
    let mut other = rig.plain.open(Every(1), None).unwrap();
    rig.append(0, SMALL).await;
    rig.append(1, SMALL).await;

    rig.opener.drain();
    rig.append(2, SMALL).await;

    let mut held = Recorder::unbounded();
    let Pulled::Closed(close) = own.pull(&mut Context::from_waker(Waker::noop()), &mut held) else {
        panic!("a drained session closes after what it holds");
    };
    assert_eq!(held.ids(), [0, 1]);
    assert_eq!(close.reason, Reason::Shutdown);
    assert!(close.resume.is_some());
    let mut kept = Recorder::unbounded();
    assert_eq!(
        other.pull(&mut Context::from_waker(Waker::noop()), &mut kept),
        Pulled::Idle
    );
    assert_eq!(kept.ids(), [0, 1, 2]);
}

#[tokio::test(start_paused = true)]
async fn an_evictor_that_reads_the_shard_and_drops_its_session_while_it_is_called_does_not_panic() {
    let mut rig = rig();
    let reentering = Rc::new(Reentering::default());
    let opener = rig.plain.evicting(reentering.clone());
    *reentering.session.borrow_mut() = Some(opener.open(Every(1), None).unwrap());
    *reentering.opener.borrow_mut() = Some(opener);
    rig.pass_the_journal_beyond(4).await;

    for _ in 0..TICKS_TO_EVICT {
        rig.tick().await;
    }

    assert_eq!(reentering.evicted_when_called.get(), Some(1));
    assert!(reentering.session.borrow().is_none());
    assert_eq!(rig.opener.report().evicted, 1);
    reentering.opener.take();
}

#[tokio::test(start_paused = true)]
async fn a_shard_given_a_zero_ping_interval_ticks_instead_of_panicking() {
    let Opened { mut ports, .. } = open::<Item>(JournalConfig {
        budget: BUDGET,
        ports: 1,
        ..JournalConfig::default()
    })
    .unwrap();
    let (mut shard, _opener) = Shard::ticking(
        ports.remove(0),
        Everyone::default(),
        Tick::new(Duration::ZERO),
    );

    let _ = Pin::new(&mut shard).poll(&mut Context::from_waker(Waker::noop()));
    advance(TICK).await;
    let _ = Pin::new(&mut shard).poll(&mut Context::from_waker(Waker::noop()));
}
