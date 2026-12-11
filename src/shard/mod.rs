mod close;
mod park;
mod router;
mod session;
mod slab;
mod tick;

use {
    crate::journal::{
        Cursor, Ended, EventRef, Incomplete, KindRef, Port, PortStats, Read, Watched,
    },
    park::Rest,
    session::{Closing, Entry, Mode, Pushed, SessionCell},
    slab::Slab,
    std::{
        cell::RefCell,
        future::Future,
        pin::Pin,
        rc::Rc,
        task::{Context, Poll},
        time::Instant,
    },
    tick::{Beat, Ping, Ticker},
    tokio::task::coop::poll_proceed,
};
pub use {
    close::{Close, Reason},
    park::ParkPolicy,
    router::{Broadcast, Match, Router, SessionKey},
    session::{ENTRY_QUEUE_BOUND, Evict, Pulled, SessionHandle, Sink},
    tick::Tick,
};

type Cell<R> = Rc<RefCell<SessionCell<R>>>;

/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct ShardReport {
    pub delivered: u64,
    pub overruns: u64,
    pub gaps: u64,
    pub lagged: u64,
    pub evicted: u64,
    pub replaced: u64,
}

impl ShardReport {
    fn port_stats(&self) -> PortStats {
        PortStats {
            delivered: self.delivered,
            overruns: self.overruns,
            gaps: self.gaps,
            lagged: self.lagged,
            evicted: self.evicted,
        }
    }
}

#[derive(Clone, Copy)]
enum Stage {
    Running,
    Ended { at: u64, ended: Ended },
}

enum Routed {
    Progress,
    Yielded,
    Idle,
    Ended,
}

struct Routing<R: Router> {
    router: R,
    slab: Slab<Cell<R>>,
    dirty: Vec<SessionKey>,
    matches: Vec<Match>,
    stage: Stage,
    report: ShardReport,
    queue_bound: usize,
    first_ping: Ping,
}

struct CoreState<R: Router> {
    port: Port<R::Meta>,
    cursor: Cursor,
    routing: Routing<R>,
    park: ParkPolicy,
    rest: Rest,
}

pub(crate) struct ShardCore<R: Router>(RefCell<CoreState<R>>);

impl<R: Router> Routing<R> {
    fn ending(&self) -> Option<Closing> {
        match self.stage {
            Stage::Running => None,
            Stage::Ended { at, ended } => Some(Closing {
                at,
                close: Close::ended(ended),
            }),
        }
    }

    fn refusal(&self) -> Option<Close> {
        match self.stage {
            Stage::Ended {
                ended: Ended::Shutdown,
                ..
            } => Some(Close::ended(Ended::Shutdown)),
            _ => None,
        }
    }

    fn route_event(&mut self, seq: u64, entered: Cursor, event: EventRef<'_, R::Meta>) {
        self.report.delivered += 1;
        self.matches.clear();
        self.router.route(event, &mut self.matches);
        for index in 0..self.matches.len() {
            let Match { key, mask } = self.matches[index];
            self.offer(key, Entry { seq, mask }, entered);
        }
    }

    fn offer(&mut self, key: SessionKey, entry: Entry, entered: Cursor) {
        let Some(cell) = self.slab.get(key) else {
            return;
        };
        let mut cell = cell.borrow_mut();
        match cell.queue.push(entry) {
            Pushed::WasEmpty => self.dirty.push(key),
            Pushed::Appended => {}
            Pushed::Full => {
                self.router.remove(key, &cell.subscription);
                cell.mode = Mode::Replay { cursor: entered };
            }
        }
    }

    fn close_routed(&mut self, at: u64, close: Close) {
        self.close_each(Closing { at, close }, SessionCell::is_routed);
    }

    fn end(&mut self, at: u64, ended: Ended) {
        self.stage = Stage::Ended { at, ended };
        self.close_all(at, Close::ended(ended));
    }

    fn close_all(&mut self, at: u64, close: Close) {
        self.close_each(
            Closing { at, close },
            SessionCell::is_open_without_pending_close,
        );
    }

    fn close_evicting(&mut self, at: u64, evict: &Rc<dyn Evict>) {
        self.close_each(
            Closing {
                at,
                close: Close::ended(Ended::Shutdown),
            },
            |cell| cell.is_open_without_pending_close() && cell.is_evicted_by(evict),
        );
        self.wake_dirty();
    }

    fn close_each(&mut self, closing: Closing, selected: impl Fn(&SessionCell<R>) -> bool) {
        for (key, cell) in self.slab.iter() {
            let mut cell = cell.borrow_mut();
            if !selected(&cell) {
                continue;
            }
            if cell.is_routed() {
                self.router.remove(key, &cell.subscription);
            }
            cell.closing = Some(closing);
            self.dirty.push(key);
        }
    }

    fn beat(&mut self, oldest: u64, stalled: &mut Vec<Rc<dyn Evict>>) {
        for (_, cell) in self.slab.iter() {
            let mut cell = cell.borrow_mut();
            if let Beat::Raised = cell.ping.on_tick() {
                cell.wake();
            }
            if let Some(evict) = cell.take_stalled(oldest) {
                self.report.evicted += 1;
                stalled.push(evict);
            }
        }
    }

    fn retire(&mut self, key: SessionKey) {
        let Some(cell) = self.slab.remove(key) else {
            return;
        };
        let cell = cell.borrow();
        if cell.is_routed() {
            self.router.remove(key, &cell.subscription);
        }
    }

    fn wake_dirty(&mut self) {
        for key in self.dirty.drain(..) {
            if let Some(cell) = self.slab.get(key) {
                cell.borrow_mut().wake();
            }
        }
    }
}

impl<R: Router> CoreState<R> {
    fn route_step(&mut self) -> Routed {
        let before = self.cursor;
        match self.port.read(&mut self.cursor) {
            Read::Record(record) => {
                match record.kind() {
                    KindRef::Event(event) => {
                        self.routing.route_event(record.seq(), before, event);
                    }
                    KindRef::Gap { cause, resume } => {
                        self.routing.report.gaps += 1;
                        self.routing
                            .close_routed(record.seq(), Close::gap(cause, resume));
                    }
                }
                Routed::Progress
            }
            Read::Lapped { resume } => {
                self.routing.report.overruns += 1;
                self.routing
                    .close_routed(before.position(), Close::overrun(resume));
                Routed::Progress
            }
            Read::Idle => Routed::Idle,
            Read::Ended(ended) => {
                self.routing.end(self.cursor.position(), ended);
                Routed::Ended
            }
        }
    }

    fn route(&mut self, cx: &mut Context<'_>) -> Routed {
        if self.routing.slab.is_empty() && self.doze(cx) == Watched::Parked {
            return Routed::Idle;
        }
        loop {
            let Poll::Ready(budget) = poll_proceed(cx) else {
                return Routed::Yielded;
            };
            match self.route_step() {
                Routed::Progress => {
                    budget.made_progress();
                    self.rest = Rest::Draining;
                }
                Routed::Idle => {
                    if self.rest(cx) == Watched::Parked {
                        return Routed::Idle;
                    }
                }
                Routed::Ended => {
                    budget.made_progress();
                    return Routed::Ended;
                }
                Routed::Yielded => return Routed::Yielded,
            }
        }
    }

    fn rest(&mut self, cx: &Context<'_>) -> Watched {
        match self.rest.next_spin(self.park, Instant::now()) {
            Some(end) => {
                self.rest = Rest::Spinning(end);
                cx.waker().wake_by_ref();
                Watched::Parked
            }
            None => {
                self.rest = Rest::Draining;
                self.port.watch(cx, self.cursor)
            }
        }
    }

    fn doze(&mut self, cx: &Context<'_>) -> Watched {
        self.rest = Rest::Dormant;
        let watched = self.port.doze(cx);
        self.cursor = self.port.head();
        watched
    }

    fn resume(&mut self) {
        if self.rest == Rest::Dormant {
            self.rest = Rest::Draining;
            self.cursor = self.port.head();
            self.port.rouse();
        }
    }

    fn route_until(&mut self, target: Cursor) {
        while self.cursor.position() < target.position() {
            if !matches!(self.route_step(), Routed::Progress) {
                break;
            }
        }
        self.routing.wake_dirty();
    }

    fn replay_cursor(&mut self, position: u64) -> Result<Cursor, Close> {
        let target = self
            .port
            .cursor_from(position)
            .map_err(|Incomplete { complete_from }| Close::incomplete(complete_from))?;
        self.route_until(target);
        Ok(match target.position() > self.cursor.position() {
            true => self.cursor,
            false => target,
        })
    }

    fn admit(
        &mut self,
        subscription: R::Subscription,
        mode: Mode,
        evict: Option<Rc<dyn Evict>>,
    ) -> (SessionKey, Cell<R>) {
        let closing = self.routing.ending();
        let routed = matches!(mode, Mode::Live) && closing.is_none();
        let cell = Rc::new(RefCell::new(SessionCell::new(
            subscription,
            mode,
            closing,
            self.routing.queue_bound,
            self.routing.first_ping,
            evict,
        )));
        let key = self.routing.slab.insert(Rc::clone(&cell));
        if routed {
            self.routing.router.insert(key, &cell.borrow().subscription);
        }
        (key, cell)
    }
}

impl<R: Router> ShardCore<R> {
    fn retire(&self, key: SessionKey) {
        self.0.borrow_mut().routing.retire(key);
    }
}

pub struct Shard<R: Router> {
    core: Rc<ShardCore<R>>,
    ticker: Option<Ticker>,
    stalled: Vec<Rc<dyn Evict>>,
}

pub struct Opener<R: Router> {
    core: Rc<ShardCore<R>>,
    evict: Option<Rc<dyn Evict>>,
}

impl<R: Router> Clone for Opener<R> {
    fn clone(&self) -> Self {
        Self {
            core: Rc::clone(&self.core),
            evict: self.evict.clone(),
        }
    }
}

impl<R: Router> Shard<R> {
    pub fn new(port: Port<R::Meta>, router: R) -> (Self, Opener<R>) {
        Self::with_queue_bound(port, router, ENTRY_QUEUE_BOUND)
    }

    pub fn ticking(port: Port<R::Meta>, router: R, tick: Tick) -> (Self, Opener<R>) {
        let (mut shard, opener) = Self::assemble(port, router, ENTRY_QUEUE_BOUND, Ping::Due);
        shard.ticker = Some(Ticker::start(tick));
        (shard, opener)
    }

    pub fn with_queue_bound(
        port: Port<R::Meta>,
        router: R,
        queue_bound: usize,
    ) -> (Self, Opener<R>) {
        Self::assemble(port, router, queue_bound, Ping::Off)
    }

    pub fn parking(self, policy: ParkPolicy) -> Self {
        self.core.0.borrow_mut().park = policy;
        self
    }

    fn assemble(
        port: Port<R::Meta>,
        router: R,
        queue_bound: usize,
        first_ping: Ping,
    ) -> (Self, Opener<R>) {
        let core = Rc::new(ShardCore(RefCell::new(CoreState {
            cursor: port.start(),
            port,
            routing: Routing {
                router,
                slab: Slab::default(),
                dirty: Vec::new(),
                matches: Vec::new(),
                stage: Stage::Running,
                report: ShardReport::default(),
                queue_bound,
                first_ping,
            },
            park: ParkPolicy::default(),
            rest: Rest::Draining,
        })));
        (
            Self {
                core: Rc::clone(&core),
                ticker: None,
                stalled: Vec::new(),
            },
            Opener { core, evict: None },
        )
    }
}

impl<R: Router> Opener<R> {
    pub fn open(
        &self,
        subscription: R::Subscription,
        from: Option<u64>,
    ) -> Result<SessionHandle<R>, Close> {
        let mut state = self.core.0.borrow_mut();
        if let Some(refusal) = state.routing.refusal() {
            return Err(refusal.resolved(None, state.port.complete_from()));
        }
        state.resume();
        let mode = match from {
            None => Mode::Live,
            Some(position) => Mode::Replay {
                cursor: state.replay_cursor(position)?,
            },
        };
        let (key, cell) = state.admit(subscription, mode, self.evict.clone());
        Ok(SessionHandle::new(Rc::clone(&self.core), cell, key))
    }

    pub fn evicting(&self, evict: Rc<dyn Evict>) -> Self {
        Self {
            core: Rc::clone(&self.core),
            evict: Some(evict),
        }
    }

    pub fn drain(&self) {
        let Some(evict) = &self.evict else {
            return;
        };
        let mut state = self.core.0.borrow_mut();
        let at = state.cursor.position();
        state.routing.close_evicting(at, evict);
    }

    pub fn report(&self) -> ShardReport {
        self.core.0.borrow().routing.report
    }

    pub fn complete_from(&self) -> Option<u64> {
        self.core.0.borrow().port.complete_from()
    }
}

impl<R: Router> Unpin for Shard<R> {}

impl<R: Router> Future for Shard<R> {
    type Output = ShardReport;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<ShardReport> {
        let this = self.get_mut();
        let mut state = this.core.0.borrow_mut();
        state.port.relay();
        let routed = state.route(cx);
        if let Some(ticker) = &mut this.ticker {
            while let Poll::Ready(()) = ticker.poll_tick(cx) {
                let oldest = state.port.tail();
                state.routing.beat(oldest, &mut this.stalled);
            }
        }
        state.routing.wake_dirty();
        let report = state.routing.report;
        state.port.publish(report.port_stats());
        drop(state);
        for evict in this.stalled.drain(..) {
            evict.evict();
        }
        match routed {
            Routed::Ended => Poll::Ready(report),
            _ => Poll::Pending,
        }
    }
}
