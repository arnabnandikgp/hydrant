use {
    super::{
        Cell, CoreState, ShardCore,
        close::{Close, Reason},
        router::{Router, SessionKey},
        tick::Ping,
    },
    crate::journal::{Cursor, EventRef, KindRef, Lookup, Read},
    std::{
        collections::VecDeque,
        rc::Rc,
        task::{Context, Poll, Waker},
    },
    tokio::task::coop::poll_proceed,
};

/// Evicts the sessions of one connection, as the transport that owns the connection knows how: by closing it.
pub trait Evict {
    /// Called by the shard, on its thread and outside any borrow of its state, for a session that stalled: one that was not pulled between two looks of the ticker while what it is owed fell behind the journal's tail. It is called at most once for each session.
    fn evict(&self);
}

/// The most entries queued for a session by default, 16 bytes each, before the session turns to replaying from the journal.
pub const ENTRY_QUEUE_BOUND: usize = 8_192;
const ENTRY_QUEUE_FIRST_CAPACITY: usize = 64;
/// How many earlier subscriptions a session keeps for records it has yet to replay. Those kept for queued records are not counted: each has a queued record, so the queue bounds them.
const RETIRED_BOUND: usize = 64;

#[derive(Clone, Copy)]
pub(super) struct Entry {
    pub seq: u64,
    pub mask: u64,
}

pub(super) enum Pushed {
    WasEmpty,
    Appended,
    Full,
}

pub(super) struct EntryQueue {
    entries: VecDeque<Entry>,
    bound: usize,
}

impl EntryQueue {
    fn new(bound: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            bound,
        }
    }

    pub fn push(&mut self, entry: Entry) -> Pushed {
        if self.entries.len() >= self.bound {
            return Pushed::Full;
        }
        if self.entries.capacity() == 0 {
            self.entries
                .reserve_exact(ENTRY_QUEUE_FIRST_CAPACITY.min(self.bound));
        }
        let was_empty = self.entries.is_empty();
        self.entries.push_back(entry);
        match was_empty {
            true => Pushed::WasEmpty,
            false => Pushed::Appended,
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn capacity(&self) -> usize {
        self.entries.capacity()
    }

    fn front(&self) -> Option<Entry> {
        self.entries.front().copied()
    }

    fn back(&self) -> Option<Entry> {
        self.entries.back().copied()
    }

    fn pop(&mut self) {
        self.entries.pop_front();
    }

    fn clear(&mut self) {
        self.entries.clear();
    }

    fn release(&mut self) {
        self.entries = VecDeque::new();
    }
}

#[derive(Clone, Copy)]
pub(super) enum Mode {
    Live,
    Replay { cursor: Cursor },
    Gone(Close),
}

#[derive(Clone, Copy)]
pub(super) struct Closing {
    pub at: u64,
    pub close: Close,
}

struct Retired<R: Router> {
    below: u64,
    subscription: Rc<R::Subscription>,
}

pub(super) struct SessionCell<R: Router> {
    pub mode: Mode,
    pub closing: Option<Closing>,
    pub queue: EntryQueue,
    pub subscription: Rc<R::Subscription>,
    retired: VecDeque<Retired<R>>,
    pub waker: Option<Waker>,
    delivered_horizon: Option<u64>,
    /// Set once the session starts from a position: its subscription may then refuse events the router matches, those below the position, so the router is asked whether it admits each queued record before it is delivered.
    floored: bool,
    pub ping: Ping,
    evict: Option<Rc<dyn Evict>>,
    polls: u32,
    polls_seen: u32,
}

impl<R: Router> SessionCell<R> {
    pub fn new(
        subscription: R::Subscription,
        mode: Mode,
        closing: Option<Closing>,
        queue_bound: usize,
        ping: Ping,
        evict: Option<Rc<dyn Evict>>,
    ) -> Self {
        Self {
            mode,
            closing,
            queue: EntryQueue::new(queue_bound),
            subscription: Rc::new(subscription),
            retired: VecDeque::new(),
            waker: None,
            delivered_horizon: None,
            floored: matches!(mode, Mode::Replay { .. }),
            ping,
            evict,
            polls: 0,
            polls_seen: 0,
        }
    }

    fn is_behind(&self, oldest: u64) -> bool {
        match (self.queue.front(), self.mode) {
            (Some(entry), _) => entry.seq < oldest,
            (None, Mode::Replay { cursor }) => cursor.seq() < oldest,
            (None, Mode::Live | Mode::Gone(_)) => false,
        }
    }

    pub fn take_stalled(&mut self, oldest: u64) -> Option<Rc<dyn Evict>> {
        let unpolled = self.polls == self.polls_seen;
        self.polls_seen = self.polls;
        if unpolled && self.is_behind(oldest) {
            self.evict.take()
        } else {
            None
        }
    }

    pub fn is_evicted_by(&self, evict: &Rc<dyn Evict>) -> bool {
        self.evict
            .as_ref()
            .is_some_and(|own| Rc::ptr_eq(own, evict))
    }

    pub fn is_routed(&self) -> bool {
        matches!(self.mode, Mode::Live) && self.closing.is_none()
    }

    pub fn is_open(&self) -> bool {
        !matches!(self.mode, Mode::Gone(_))
    }

    pub fn is_open_without_pending_close(&self) -> bool {
        self.is_open() && self.closing.is_none()
    }

    pub fn wake(&mut self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    fn park(&mut self, cx: &Context<'_>) {
        match &self.waker {
            Some(waker) if waker.will_wake(cx.waker()) => {}
            _ => self.waker = Some(cx.waker().clone()),
        }
    }

    /// The replaced subscription is kept only for records still owed under it, those from `since`, where it took over, up to `routed_to`.
    /// One with a queued record is always kept, since the record's mask is its own. One with only records to replay is kept up to `RETIRED_BOUND`: past it those records go to the subscription before it, which selects them again.
    fn replace_for_later_records(&mut self, subscription: R::Subscription, routed_to: u64) {
        let previous = std::mem::replace(&mut self.subscription, Rc::new(subscription));
        let since = self.retired.back().map_or(0, |older| older.below);
        let retired = Retired {
            below: routed_to,
            subscription: previous,
        };
        if self.queue.back().is_some_and(|entry| entry.seq >= since) {
            return self.retired.push_back(retired);
        }
        if !self.replays_between(since, routed_to) {
            return;
        }
        let full = self.retired.len() >= RETIRED_BOUND;
        match self.retired.back_mut() {
            Some(older) if full => older.below = routed_to,
            _ => self.retired.push_back(retired),
        }
    }

    fn replays_between(&self, since: u64, routed_to: u64) -> bool {
        match self.mode {
            Mode::Replay { cursor } => since.max(cursor.seq()) < routed_to,
            Mode::Live | Mode::Gone(_) => false,
        }
    }

    fn subscription_for(&mut self, seq: u64) -> &R::Subscription {
        while self.retired.front().is_some_and(|older| older.below <= seq) {
            self.retired.pop_front();
        }
        match self.retired.front() {
            Some(older) => &older.subscription,
            None => &self.subscription,
        }
    }

    /// The close a drain or a shutdown left pending, which a replay from a position must still meet. One left by a gap or an overrun is not kept: the replay reads the journal itself and meets them only if it crosses them.
    fn draining(&self) -> Option<Closing> {
        self.closing
            .filter(|closing| closing.close.reason == Reason::Shutdown)
    }

    fn rebuild(&mut self, subscription: R::Subscription, cursor: Cursor, closing: Option<Closing>) {
        self.subscription = Rc::new(subscription);
        self.retired.clear();
        self.queue.clear();
        self.mode = Mode::Replay { cursor };
        self.closing = closing;
        self.floored = true;
    }
}

/// Where a session's events go: the connection's write buffer.
///
/// Called only from `SessionHandle::pull`, on the thread of the shard that serves every one of its sessions, so no method may block.
pub trait Sink<R: Router> {
    /// Checked before every step of a pull, so while it is true nothing is delivered, and `pull` returns `Full` without registering a waker.
    /// The owner must pull again once there is room.
    fn is_full(&self) -> bool;
    /// `mask` is what the router produced for this event, and `subscription` is the one the event was matched under, an older one than the session's current if it was replaced since.
    fn record(&mut self, subscription: &R::Subscription, event: EventRef<'_, R::Meta>, mask: u64);

    /// Called when a ping is due, in place of an event. The default does nothing.
    fn ping(&mut self) {}
}

/// How a pull ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pulled {
    /// The sink is full. Pull again when it has room: no waker is registered.
    Full,
    /// The session has nothing more for now. The waker is registered and is woken when it has.
    Idle,
    /// The task's cooperative budget is spent. The waker was woken: pull again when polled.
    Yielded,
    /// The session ended. Every later pull returns the same close.
    Closed(Close),
}

enum Step {
    Progress,
    Idle,
    Closed(Close),
}

/// One session of a shard, held by the task of its connection on the shard's thread. Dropping it ends the session.
pub struct SessionHandle<R: Router> {
    core: Rc<ShardCore<R>>,
    cell: Cell<R>,
    key: SessionKey,
}

impl<R: Router> SessionHandle<R> {
    pub(super) fn new(core: Rc<ShardCore<R>>, cell: Cell<R>, key: SessionKey) -> Self {
        Self { core, cell, key }
    }

    /// The session's key in its shard.
    pub fn key(&self) -> SessionKey {
        self.key
    }

    /// The subscription the session matches under now.
    pub fn subscription(&self) -> Rc<R::Subscription> {
        Rc::clone(&self.cell.borrow().subscription)
    }

    /// The entries queued for the session and not yet pulled.
    pub fn queued(&self) -> usize {
        self.cell.borrow().queue.len()
    }

    /// The entries the session's queue has allocated room for: none until the first entry, then 64, and more as the queue grows.
    pub fn queue_capacity(&self) -> usize {
        self.cell.borrow().queue.capacity()
    }

    /// Replaces the session's subscription. With `from` of `None` the events routed from now on are matched under the new one, and those already queued keep the one they were matched under. With a position the queue is dropped and the session replays from there under the new one, as [`Opener::open`](super::Opener::open) does.
    ///
    /// # Errors
    ///
    /// The session's [`Close`] when it has ended, and a close with [`Reason::Incomplete`] when the journal cannot replay from `from`. The session is left as it was.
    pub fn replace(
        &mut self,
        subscription: R::Subscription,
        from: Option<u64>,
    ) -> Result<(), Close> {
        let mut state = self.core.0.borrow_mut();
        if let Mode::Gone(close) = self.cell.borrow().mode {
            return Err(close);
        }
        match from {
            None => {
                let mut cell = self.cell.borrow_mut();
                state.routing.report.replaced += 1;
                let routed_to = state.cursor.seq();
                if cell.is_routed() {
                    state.routing.router.remove(self.key, &cell.subscription);
                    state.routing.router.insert(self.key, &subscription);
                }
                cell.replace_for_later_records(subscription, routed_to);
                Ok(())
            }
            Some(position) => {
                // the cell is not borrowed while the shard routes up to the position, which may offer this session an event or close it
                let cursor = state.replay_cursor(position)?;
                let mut cell = self.cell.borrow_mut();
                if let Mode::Gone(close) = cell.mode {
                    return Err(close);
                }
                state.routing.report.replaced += 1;
                if cell.is_routed() {
                    state.routing.router.remove(self.key, &cell.subscription);
                }
                let closing = cell.draining().or(state.routing.ending());
                cell.rebuild(subscription, cursor, closing);
                Ok(())
            }
        }
    }

    /// Hands the session's events to `sink` until the sink is full, the session has no more, the task's budget is spent or the session ends. It never blocks.
    pub fn pull(&mut self, cx: &mut Context<'_>, sink: &mut impl Sink<R>) -> Pulled {
        let mut state = self.core.0.borrow_mut();
        let mut cell = self.cell.borrow_mut();
        cell.polls = cell.polls.wrapping_add(1);
        let mut puller = Puller {
            state: &mut state,
            cell: &mut cell,
            key: self.key,
        };
        loop {
            if sink.is_full() {
                return Pulled::Full;
            }
            let Poll::Ready(budget) = poll_proceed(cx) else {
                return Pulled::Yielded;
            };
            match puller.step(cx, sink) {
                Step::Progress => budget.made_progress(),
                Step::Idle => return Pulled::Idle,
                Step::Closed(close) => {
                    budget.made_progress();
                    return Pulled::Closed(close);
                }
            }
        }
    }
}

impl<R: Router> Drop for SessionHandle<R> {
    fn drop(&mut self) {
        self.core.retire(self.key);
    }
}

struct Puller<'p, R: Router> {
    state: &'p mut CoreState<R>,
    cell: &'p mut SessionCell<R>,
    key: SessionKey,
}

impl<R: Router> Puller<'_, R> {
    fn step(&mut self, cx: &Context<'_>, sink: &mut impl Sink<R>) -> Step {
        if let Mode::Gone(close) = self.cell.mode {
            return Step::Closed(close);
        }
        if self.cell.ping.take_due() {
            sink.ping();
            return Step::Progress;
        }
        if let Some(step) = self.deliver_queued(sink) {
            return step;
        }
        match self.cell.mode {
            Mode::Live => self.finish_or_park(cx),
            Mode::Replay { cursor } => self.replay(cursor, cx, sink),
            Mode::Gone(close) => Step::Closed(close),
        }
    }

    fn close(&mut self, close: Close) -> Step {
        let (state, cell) = (&mut *self.state, &mut *self.cell);
        let close = close.resolved(cell.delivered_horizon, state.port.complete_from());
        if cell.is_routed() {
            state.routing.router.remove(self.key, &cell.subscription);
        }
        if close.reason == Reason::Lagged {
            state.routing.report.lagged += 1;
        }
        cell.mode = Mode::Gone(close);
        cell.queue.release();
        Step::Closed(close)
    }

    fn deliver_queued(&mut self, sink: &mut impl Sink<R>) -> Option<Step> {
        let entry = self.cell.queue.front()?;
        if let Some(closing) = self.cell.closing.filter(|closing| closing.at <= entry.seq) {
            return Some(self.close(closing.close));
        }
        self.cell.queue.pop();
        Some(match self.state.port.lookup(entry.seq) {
            Lookup::Found(record) => match record.kind() {
                KindRef::Event(event) => {
                    let horizon = record.horizon();
                    let cell = &mut *self.cell;
                    let floored = cell.floored;
                    let subscription = cell.subscription_for(entry.seq);
                    if !floored || R::admits(subscription, event) {
                        sink.record(subscription, event, entry.mask);
                        cell.delivered_horizon = Some(horizon);
                    }
                    Step::Progress
                }
                KindRef::Gap { cause, resume } => self.close(Close::gap(cause, resume)),
            },
            Lookup::Lapped { resume } => self.close(Close::lagged(resume)),
        })
    }

    fn finish_or_park(&mut self, cx: &Context<'_>) -> Step {
        match self.cell.closing {
            Some(closing) => self.close(closing.close),
            None => {
                self.cell.park(cx);
                Step::Idle
            }
        }
    }

    fn replay(&mut self, mut cursor: Cursor, cx: &Context<'_>, sink: &mut impl Sink<R>) -> Step {
        let (state, cell) = (&mut *self.state, &mut *self.cell);
        if let Some(closing) = cell.closing.filter(|closing| cursor.seq() >= closing.at) {
            return self.close(closing.close);
        }
        if cursor == state.cursor {
            state.routing.router.insert(self.key, &cell.subscription);
            cell.mode = Mode::Live;
            return Step::Progress;
        }
        let step = match state.port.read_below(&mut cursor, state.cursor) {
            Read::Record(record) => match record.kind() {
                KindRef::Event(event) => {
                    let horizon = record.horizon();
                    let subscription = cell.subscription_for(record.seq());
                    let mask = R::select(subscription, event);
                    if mask != 0 {
                        sink.record(subscription, event, mask);
                        cell.delivered_horizon = Some(horizon);
                    }
                    Step::Progress
                }
                KindRef::Gap { cause, resume } => Step::Closed(Close::gap(cause, resume)),
            },
            Read::Lapped { resume } => Step::Closed(Close::lagged(resume)),
            Read::Idle | Read::Ended(_) => {
                cell.park(cx);
                Step::Idle
            }
        };
        match step {
            Step::Closed(close) => self.close(close),
            Step::Progress => {
                self.cell.mode = Mode::Replay { cursor };
                Step::Progress
            }
            Step::Idle => Step::Idle,
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            journal::{JournalConfig, Opened, SweepStats, Writer, open},
            shard::{Match, Opener, Shard},
        },
        std::{future::Future, pin::Pin},
    };

    const REPLACES: usize = 1_000;
    const FIRST_POSITION: u64 = 1;
    const REPLAYED_FROM: u64 = 2;
    const JOURNALED: usize = 3;

    #[derive(Default)]
    struct Marked(Vec<SessionKey>);

    impl Router for Marked {
        type Meta = bool;
        type Subscription = usize;

        fn insert(&mut self, key: SessionKey, _: &usize) {
            self.0.push(key);
        }

        fn remove(&mut self, key: SessionKey, _: &usize) {
            self.0.retain(|held| *held != key);
        }

        fn route(&mut self, event: EventRef<'_, bool>, matches: &mut Vec<Match>) {
            if *event.meta {
                matches.extend(self.0.iter().map(|&key| Match { key, mask: 1 }));
            }
        }

        fn select(_: &usize, event: EventRef<'_, bool>) -> u64 {
            u64::from(*event.meta)
        }
    }

    #[derive(Default)]
    struct Named(Vec<usize>);

    impl Sink<Marked> for Named {
        fn is_full(&self) -> bool {
            false
        }

        fn record(&mut self, name: &usize, _: EventRef<'_, bool>, _: u64) {
            self.0.push(*name);
        }
    }

    struct Rig {
        writer: Writer<bool>,
        shard: Shard<Marked>,
        opener: Opener<Marked>,
        position: u64,
    }

    impl Rig {
        fn new() -> Self {
            let Opened {
                writer, mut ports, ..
            } = open::<bool>(JournalConfig::default()).unwrap();
            let (shard, opener) = Shard::new(ports.remove(0), Marked::default());
            Self {
                writer,
                shard,
                opener,
                position: FIRST_POSITION,
            }
        }

        fn route(&mut self, marked: bool) {
            self.journal(marked);
            let _ = Pin::new(&mut self.shard).poll(&mut Context::from_waker(Waker::noop()));
        }

        fn journal(&mut self, marked: bool) {
            self.writer.put(&[], marked, self.position);
            self.position += 1;
            self.writer.end_sweep(SweepStats::default());
        }
    }

    fn retired(session: &SessionHandle<Marked>) -> usize {
        session.cell.borrow().retired.len()
    }

    fn names(session: &mut SessionHandle<Marked>) -> Vec<usize> {
        let mut named = Named::default();
        let pulled = session.pull(&mut Context::from_waker(Waker::noop()), &mut named);
        assert_eq!(pulled, Pulled::Idle);
        named.0
    }

    #[test]
    fn a_stalled_live_session_replaced_many_times_keeps_only_the_subscriptions_its_queued_records_were_matched_under()
     {
        let mut rig = Rig::new();
        let mut session = rig.opener.open(0, None).unwrap();
        rig.route(true);

        for name in 1..=REPLACES {
            rig.route(false);
            session.replace(name, None).unwrap();
        }

        assert_eq!((session.queued(), retired(&session)), (1, 1));
        rig.route(true);
        assert_eq!(names(&mut session), [0, REPLACES]);
    }

    #[test]
    fn a_stalled_replaying_session_replaced_many_times_holds_a_bounded_number_of_earlier_subscriptions()
     {
        let mut rig = Rig::new();
        (0..JOURNALED).for_each(|_| rig.route(true));
        let mut session = rig.opener.open(0, Some(REPLAYED_FROM)).unwrap();

        for name in 1..=REPLACES {
            rig.route(true);
            session.replace(name, None).unwrap();
        }

        assert_eq!(retired(&session), RETIRED_BOUND);
        rig.route(true);
        let before_the_first_replace = [0; JOURNALED - 1];
        let each_under_its_own = 1..RETIRED_BOUND;
        let merged_into_the_last_kept = [RETIRED_BOUND - 1; REPLACES - RETIRED_BOUND];
        let expected: Vec<usize> = (before_the_first_replace.into_iter())
            .chain([0])
            .chain(each_under_its_own)
            .chain(merged_into_the_last_kept)
            .chain([REPLACES])
            .collect();
        assert_eq!(names(&mut session), expected);
    }

    #[test]
    fn a_live_session_replaced_from_a_position_the_shard_has_not_routed_to_yet_replays_from_it() {
        let mut rig = Rig::new();
        rig.route(true);
        let mut session = rig.opener.open(0, None).unwrap();
        // not routed until the replace below seeks the position after it, so the shard offers it to the session then
        rig.journal(true);
        let replayed_from = rig.position;
        rig.journal(true);

        session.replace(1, Some(replayed_from)).unwrap();

        rig.route(true);
        assert_eq!(names(&mut session), [1, 1]);
    }
}
