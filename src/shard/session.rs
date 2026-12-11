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

pub trait Evict {
    fn evict(&self);
}

pub const ENTRY_QUEUE_BOUND: usize = 8_192;
const ENTRY_QUEUE_FIRST_CAPACITY: usize = 64;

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

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn front(&self) -> Option<Entry> {
        self.entries.front().copied()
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
            ping,
            evict,
            polls: 0,
            polls_seen: 0,
        }
    }

    fn is_behind(&self, oldest: u64) -> bool {
        match (self.queue.front(), self.mode) {
            (Some(entry), _) => entry.seq < oldest,
            (None, Mode::Replay { cursor }) => cursor.position() < oldest,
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

    fn replace_for_later_records(&mut self, subscription: R::Subscription, routed_to: u64) {
        let previous = std::mem::replace(&mut self.subscription, Rc::new(subscription));
        let already_retired = (self.retired.back()).is_some_and(|older| older.below == routed_to);
        if self.has_earlier_records(routed_to) && !already_retired {
            self.retired.push_back(Retired {
                below: routed_to,
                subscription: previous,
            });
        }
    }

    fn has_earlier_records(&self, routed_to: u64) -> bool {
        match self.mode {
            Mode::Replay { cursor } => cursor.position() < routed_to,
            Mode::Live | Mode::Gone(_) => !self.queue.is_empty(),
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

    fn rebuild(&mut self, subscription: R::Subscription, cursor: Cursor, closing: Option<Closing>) {
        self.subscription = Rc::new(subscription);
        self.retired.clear();
        self.queue.clear();
        self.mode = Mode::Replay { cursor };
        self.closing = closing;
    }
}

/// Called only from `SessionHandle::pull`, on the thread of the shard that serves every one of its sessions, so no method may block.
pub trait Sink<R: Router> {
    /// Checked before every step of a pull, so while it is true nothing is delivered, and `pull` returns `Full` without registering a waker.
    /// The owner must pull again once there is room.
    fn is_full(&self) -> bool;
    /// `mask` is what the router produced for this event, and `subscription` is the one the event was matched under, an older one than the session's current if it was replaced since.
    fn record(&mut self, subscription: &R::Subscription, event: EventRef<'_, R::Meta>, mask: u64);

    fn ping(&mut self) {}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pulled {
    Full,
    Idle,
    Yielded,
    Closed(Close),
}

enum Step {
    Progress,
    Idle,
    Closed(Close),
}

pub struct SessionHandle<R: Router> {
    core: Rc<ShardCore<R>>,
    cell: Cell<R>,
    key: SessionKey,
}

impl<R: Router> SessionHandle<R> {
    pub(super) fn new(core: Rc<ShardCore<R>>, cell: Cell<R>, key: SessionKey) -> Self {
        Self { core, cell, key }
    }

    pub fn key(&self) -> SessionKey {
        self.key
    }

    pub fn subscription(&self) -> Rc<R::Subscription> {
        Rc::clone(&self.cell.borrow().subscription)
    }

    pub fn queued(&self) -> usize {
        self.cell.borrow().queue.len()
    }

    pub fn queue_capacity(&self) -> usize {
        self.cell.borrow().queue.capacity()
    }

    pub fn replace(
        &mut self,
        subscription: R::Subscription,
        from: Option<u64>,
    ) -> Result<(), Close> {
        let mut state = self.core.0.borrow_mut();
        let mut cell = self.cell.borrow_mut();
        if let Mode::Gone(close) = cell.mode {
            return Err(close);
        }
        state.routing.report.replaced += 1;
        match from {
            None => {
                let routed_to = state.cursor.position();
                if cell.is_routed() {
                    state.routing.router.remove(self.key, &cell.subscription);
                    state.routing.router.insert(self.key, &subscription);
                }
                cell.replace_for_later_records(subscription, routed_to);
                Ok(())
            }
            Some(position) => {
                let cursor = state.replay_cursor(position)?;
                if cell.is_routed() {
                    state.routing.router.remove(self.key, &cell.subscription);
                }
                let closing = state.routing.ending();
                cell.rebuild(subscription, cursor, closing);
                Ok(())
            }
        }
    }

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
                    sink.record(cell.subscription_for(entry.seq), event, entry.mask);
                    cell.delivered_horizon = Some(horizon);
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
        if let Some(closing) = cell
            .closing
            .filter(|closing| cursor.position() >= closing.at)
        {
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
