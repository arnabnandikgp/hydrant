use {
    super::{
        assembly::{Aborted, Assembly, Progress, Torn},
        attach::Joined,
        cell::Cell,
        clock::SweepClock,
        frontier::{Frontier, Reading},
        ledger::Ledger,
        publishable::Assembled,
    },
    crate::journal::{Cause, Draft, Lost, Meta, Sealed, Writer},
    agave_event_system::wincode::ReadResult,
    std::collections::VecDeque,
};

const CLOCK_RESAMPLE_CELLS: u64 = 64;
/// The most complete updates held for ordering at once: a ring of 64 lanes of 8,192 cells holds half as many unread, so the bound is reached only when held updates cannot be released.
const HELD_BOUND: usize = 1 << 20;

/// What [`Lanes`] hands out, in the order it is to be written.
#[derive(Debug, PartialEq, Eq)]
pub enum Delivery<O> {
    /// A complete update.
    Update {
        /// The lane it was published on.
        lane: usize,
        /// The update, sealed.
        output: O,
    },
    /// A loss, to write as a gap.
    Gap(Cause, Lost),
}

impl<O> From<(Cause, Lost)> for Delivery<O> {
    fn from((cause, lost): (Cause, Lost)) -> Self {
        Self::Gap(cause, lost)
    }
}

impl<M: Meta> Delivery<Sealed<M>> {
    /// Writes the delivery to the journal: the update as an event, the loss as a gap.
    pub fn commit(self, writer: &mut Writer<M>) {
        match self {
            Self::Update { output, .. } => writer.commit(output),
            Self::Gap(cause, lost) => writer.gap(cause, lost),
        }
    }
}

pub(super) trait Drained {
    fn is_lane_drained(&self, lane: usize) -> Option<bool>;
}

struct LaneState<E: Assembled> {
    assembly: Assembly<E>,
    ledger: Ledger,
    loss: Option<(Cause, Lost)>,
    held: VecDeque<Held<E>>,
}

impl<E: Assembled> LaneState<E> {
    fn new(ledger: Ledger) -> Self {
        Self {
            assembly: Assembly::Idle,
            ledger,
            loss: None,
            held: VecDeque::new(),
        }
    }
}

struct Held<E: Assembled> {
    header: E::Header,
    output: Sealed<E::Meta>,
    loss: Option<(Cause, Lost)>,
    reading: Reading,
}

#[derive(Clone, Copy)]
struct Waiting {
    reading: Reading,
    lane: usize,
}

/// Assembles the cells of every lane into updates and puts the lanes in one order, by publish time and by [`Assembled::precedes`].
///
/// A [`Reader`](super::Reader) feeds it from the ring. It is public for the tools and tests that feed it cells themselves.
pub struct Lanes<E: Assembled> {
    lanes: Vec<LaneState<E>>,
    unread: Ledger,
    frontier: Frontier,
    fronts: Vec<Reading>,
    waiting: Option<Waiting>,
    held: usize,
    held_bound: usize,
    outbox: VecDeque<Delivery<Sealed<E::Meta>>>,
    sampler: fn() -> SweepClock,
    clock: SweepClock,
    cells: u64,
}

impl<E: Assembled> Default for Lanes<E> {
    fn default() -> Self {
        Self::sampling(0, SweepClock::wall)
    }
}

impl<E: Assembled> Lanes<E> {
    /// The largest room an update is drafted in: the data of the most cells it may have, and both bounds.
    pub const LARGEST_DRAFT: usize = E::LARGEST_UPDATE + E::PREFIX_BOUND + E::SUFFIX_BOUND;

    /// The lanes of a ring of `lanes` lanes, with a clock sampled from the system.
    pub fn new(lanes: usize) -> Self {
        Self::sampling(lanes, SweepClock::sample)
    }

    /// As [`new`](Self::new), with the function that samples the clock.
    pub fn sampling(lanes: usize, sampler: fn() -> SweepClock) -> Self {
        Self {
            lanes: Vec::new(),
            unread: Ledger::Unseen,
            frontier: Frontier::new(lanes),
            fronts: Vec::new(),
            waiting: None,
            held: 0,
            held_bound: HELD_BOUND,
            outbox: VecDeque::new(),
            sampler,
            clock: sampler(),
            cells: 0,
        }
    }

    pub(super) fn joined(lanes: usize, joined: Joined) -> Self {
        let mut fresh = Self::new(lanes);
        match joined {
            Joined::Fresh => {}
            Joined::Recovered => fresh.unread = Ledger::Resuming,
        }
        fresh
    }

    pub(super) fn rescan(&mut self, lanes: usize) {
        self.unread = Ledger::Unseen;
        self.frontier = Frontier::new(lanes);
        self.waiting = None;
    }

    /// Takes the next cell read from `lane`, or the failure to decode it, and writes its data into a draft of `writer`. What it makes ready comes out of [`pop`](Self::pop).
    ///
    /// A cell that does not decode, does not continue the update in flight, or finds the journal without room tears its update: one `Torn` gap, and the rest of the update is skipped.
    pub fn accept(
        &mut self,
        lane: usize,
        cell: ReadResult<Cell<'_, E>>,
        writer: &mut Writer<E::Meta>,
    ) {
        let reading = self
            .frontier
            .receive(lane, cell.as_ref().ok().map(Cell::stamp));
        self.cells += 1;
        if self.cells.is_multiple_of(CLOCK_RESAMPLE_CELLS) {
            self.clock = (self.sampler)();
        }
        match cell {
            Ok(cell) => self.assemble(lane, &cell, reading, writer),
            Err(_) => {
                self.lane(lane).assembly.abort(writer);
                self.report_tear(lane);
            }
        }
        self.release();
        if self.held > self.held_bound {
            self.shed(writer);
        }
    }

    pub(super) fn settle(&mut self, ring: &impl Drained) {
        while let Some(Waiting { reading, lane }) = self.waiting {
            let is_drained = |lane| ring.is_lane_drained(lane) == Some(true);
            let blocker = self.frontier.settle(reading, lane, is_drained);
            // with no blocker left the release looks at no lane again for this reading
            let lane = blocker.unwrap_or(usize::MAX);
            self.waiting = Some(Waiting { reading, lane });
            if blocker.is_some() {
                return;
            }
            self.release();
        }
    }

    /// Whether an update is whole and withheld until another lane is known to hold nothing that goes before it.
    pub(super) fn is_withholding(&self) -> bool {
        self.waiting.is_some()
    }

    /// Notes that these lanes hold no unread cell, which lets go the updates that were held in case an earlier one was still to come from them.
    pub fn observe_drained(&mut self, lanes: impl IntoIterator<Item = usize>) {
        for lane in lanes {
            self.frontier.drained(lane);
        }
        self.release();
    }

    /// The cells accepted, in total.
    pub fn cells(&self) -> u64 {
        self.cells
    }

    /// Notes that the ring was found empty: every lane is drained. The clock is sampled again.
    pub fn idle(&mut self) {
        self.sample_clock();
        self.drained();
    }

    /// As [`idle`](Self::idle), with the clock left as it was sampled last.
    pub(super) fn drained(&mut self) {
        self.frontier.empty();
        self.release();
    }

    pub(super) fn sample_clock(&mut self) {
        self.clock = (self.sampler)();
    }

    /// The next update or loss that is ready, in order.
    pub fn pop(&mut self) -> Option<Delivery<Sealed<E::Meta>>> {
        self.outbox.pop_front()
    }

    /// Everything that is ready, in order.
    pub fn drain(&mut self) -> impl Iterator<Item = Delivery<Sealed<E::Meta>>> + '_ {
        std::iter::from_fn(|| self.pop())
    }

    /// Whether anything is held, ready or half assembled.
    pub fn has_pending(&self) -> bool {
        !self.fronts.is_empty() || !self.outbox.is_empty() || self.is_assembling()
    }

    pub(super) fn complete_in_flight(
        &mut self,
        bound: usize,
        mut read: impl FnMut(&mut Self) -> Option<()>,
    ) {
        for _ in 0..bound {
            if !self.is_assembling() || read(self).is_none() {
                return;
            }
        }
    }

    fn is_assembling(&self) -> bool {
        self.lanes
            .iter()
            .any(|lane| lane.assembly.in_flight().is_some())
    }

    /// Aborts the updates in flight, makes everything held ready and queues a gap of `cause` after it.
    ///
    /// After `Cause::Reconnected` the cells come from the queue that replaced the one read so far: the first head of each lane reports what the lane published and this reader never read, all of it for a lane or a publisher the reader had not seen.
    pub fn close_with(&mut self, cause: Cause, writer: &mut Writer<E::Meta>) {
        match cause {
            Cause::Reconnected => {
                self.unread = Ledger::Unseen;
                self.close(writer, Ledger::requeue);
            }
            _ => self.close(writer, Ledger::detach),
        }
        self.outbox.push_back(Delivery::Gap(cause, Lost::Unknown));
    }

    /// As [`finish`](Self::finish), then hands everything ready to `commit`.
    pub fn flush<T>(
        &mut self,
        writer: &mut Writer<E::Meta>,
        mut commit: impl FnMut(Delivery<Sealed<E::Meta>>, &mut Writer<E::Meta>) -> T,
    ) {
        self.finish(writer);
        while let Some(delivery) = self.pop() {
            commit(delivery, writer);
        }
    }

    /// Aborts the updates in flight and makes everything held ready, with the losses not yet reported.
    pub fn finish(&mut self, writer: &mut Writer<E::Meta>) {
        self.close(writer, Ledger::detach);
    }

    fn close(&mut self, writer: &mut Writer<E::Meta>, leave: fn(&mut Ledger)) {
        for lane in &mut self.lanes {
            lane.assembly.abort(writer);
            leave(&mut lane.ledger);
        }
        self.idle();
        let unreported = self.lanes.iter_mut().filter_map(|lane| lane.loss.take());
        self.outbox.extend(unreported.map(Delivery::from));
    }

    fn assemble(
        &mut self,
        lane: usize,
        cell: &Cell<'_, E>,
        reading: Reading,
        writer: &mut Writer<E::Meta>,
    ) {
        let progress = if cell.index() == 0 {
            self.begin(lane, cell, writer)
        } else {
            self.lane(lane).assembly.extend(cell, writer)
        };
        match progress {
            Ok(Progress::Complete(header, draft)) => {
                let output = self.seal(&header, cell.stamp(), draft, writer);
                self.hold(header, output, reading);
            }
            Ok(Progress::Partial) => {}
            Err(Torn) => self.report_tear(lane),
        }
    }

    fn seal(
        &self,
        header: &E::Header,
        stamp: u64,
        mut draft: Draft,
        writer: &mut Writer<E::Meta>,
    ) -> Sealed<E::Meta> {
        let meta = E::seal(header, stamp, &mut writer.frame(&mut draft), &self.clock);
        Sealed::new(draft, meta, E::position(header))
    }

    fn begin(
        &mut self,
        lane: usize,
        head: &Cell<'_, E>,
        writer: &mut Writer<E::Meta>,
    ) -> Result<Progress<E>, Torn> {
        if self.lane(lane).assembly.abort(writer) == Aborted::InFlight {
            self.report_tear(lane);
        }
        let state = self.lane(lane);
        state.loss = state.ledger.observe(head.origin(), lane as u32);
        state.assembly.begin(head, writer)
    }

    fn hold(&mut self, header: E::Header, output: Sealed<E::Meta>, reading: Reading) {
        let state = self.lane(reading.lane());
        let loss = state.loss.take();
        let first = state.held.is_empty();
        state.held.push_back(Held {
            header,
            output,
            loss,
            reading,
        });
        self.held += 1;
        self.fronts.extend(first.then_some(reading));
    }

    fn lane(&mut self, lane: usize) -> &mut LaneState<E> {
        if self.lanes.len() <= lane {
            let unread = self.unread;
            self.lanes.resize_with(lane + 1, || LaneState::new(unread));
        }
        &mut self.lanes[lane]
    }

    fn report_tear(&mut self, lane: usize) {
        let unreported = self.lane(lane).loss.take();
        self.outbox.extend(unreported.map(Delivery::from));
        self.outbox.push_back(Delivery::Gap(
            Cause::Torn { lane: lane as u32 },
            Lost::Unknown,
        ));
    }

    fn release(&mut self) {
        while let Some(lane) = self.releasable() {
            self.hand_out(lane);
        }
    }

    fn hand_out(&mut self, lane: usize) {
        let state = &mut self.lanes[lane];
        let Some(Held { output, loss, .. }) = state.held.pop_front() else {
            return;
        };
        let next = state.held.front().map(|held| held.reading);
        self.held -= 1;
        self.fronts.retain(|front| front.lane() != lane);
        self.fronts.extend(next);
        self.outbox.extend(loss.map(Delivery::from));
        self.outbox.push_back(Delivery::Update { lane, output });
    }

    // at the bound the oldest held update leaves whatever withholds it: an update still assembling that precedes it is torn, so the loss is reported and the order kept
    fn shed(&mut self, writer: &mut Writer<E::Meta>) {
        let Some(oldest) = self.fronts.iter().copied().min() else {
            return;
        };
        let oldest = self.inverted_before(oldest).unwrap_or(oldest);
        let Some(header) = self.lanes[oldest.lane()]
            .held
            .front()
            .map(|held| held.header)
        else {
            return;
        };
        for lane in 0..self.lanes.len() {
            let assembly = &mut self.lanes[lane].assembly;
            let precedes = |earlier: &E::Header| E::precedes(earlier, &header);
            if assembly.in_flight().is_some_and(precedes) {
                assembly.shed(writer);
                self.report_tear(lane);
            }
        }
        self.waiting = None;
        self.hand_out(oldest.lane());
        self.release();
    }

    fn releasable(&mut self) -> Option<usize> {
        let resumed = self.waiting.take();
        let mut candidate = self.fronts.iter().copied().min()?;
        loop {
            if self.is_blocked(candidate, resumed) {
                return None;
            }
            if !self.has_predecessor(candidate) {
                return self.oldest_before(candidate, resumed);
            }
            candidate = self.tied_after(candidate)?;
        }
    }

    fn is_blocked(&mut self, candidate: Reading, resumed: Option<Waiting>) -> bool {
        let from = resumed
            .filter(|waiting| waiting.reading == candidate)
            .map_or(0, |waiting| waiting.lane);
        let blocker = self.frontier.blocker(candidate, from);
        self.waiting = blocker.map(|lane| Waiting {
            reading: candidate,
            lane,
        });
        blocker.is_some()
    }

    // a head of another lane that precedes the candidate under a later stamp goes first, once the frontier clears it too; if that head is itself withheld by an update that is not a head, the candidate goes in stamp order, so nothing waits on an update that cannot be reached
    fn oldest_before(&mut self, candidate: Reading, resumed: Option<Waiting>) -> Option<usize> {
        let mut oldest = candidate;
        for _ in 0..self.fronts.len() {
            let Some(older) = self.inverted_before(oldest) else {
                return Some(oldest.lane());
            };
            if self.is_blocked(older, resumed) {
                return None;
            }
            if self.has_predecessor(older) {
                break;
            }
            oldest = older;
        }
        Some(candidate.lane())
    }

    fn tied_after(&self, passed: Reading) -> Option<Reading> {
        self.fronts
            .iter()
            .copied()
            .filter(|front| front.is_tied_with(&passed) && *front > passed)
            .min()
    }

    fn inverted_before(&self, later: Reading) -> Option<Reading> {
        if self.fronts.len() < 2 {
            return None;
        }
        let first = self.lanes[later.lane()].held.front()?;
        self.fronts
            .iter()
            .copied()
            .filter(|front| front.lane() != later.lane() && !front.is_tied_with(&later))
            .filter(|front| {
                let head = self.lanes[front.lane()].held.front();
                head.is_some_and(|earlier| E::precedes(&earlier.header, &first.header))
            })
            .min()
    }

    fn has_predecessor(&self, candidate: Reading) -> bool {
        let Some(first) = self.lanes[candidate.lane()].held.front() else {
            return false;
        };
        let in_flight = self
            .lanes
            .iter()
            .filter_map(|lane| lane.assembly.in_flight());
        let tied = self
            .fronts
            .iter()
            .filter(|front| front.lane() != candidate.lane() && front.is_tied_with(&candidate))
            .flat_map(|front| {
                self.lanes[front.lane()]
                    .held
                    .iter()
                    .take_while(|held| held.reading.is_tied_with(&candidate))
            })
            .map(|held| &held.header);
        in_flight
            .chain(tied)
            .any(|earlier| E::precedes(earlier, &first.header))
    }
}

#[cfg(test)]
mod tests;
