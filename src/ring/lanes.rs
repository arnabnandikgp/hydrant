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

#[derive(Debug, PartialEq, Eq)]
pub enum Delivery<O> {
    Update { lane: usize, output: O },
    Gap(Cause, Lost),
}

impl<O> From<(Cause, Lost)> for Delivery<O> {
    fn from((cause, lost): (Cause, Lost)) -> Self {
        Self::Gap(cause, lost)
    }
}

impl<M: Meta> Delivery<Sealed<M>> {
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

pub struct Lanes<E: Assembled> {
    lanes: Vec<LaneState<E>>,
    unread: Ledger,
    frontier: Frontier,
    fronts: Vec<Reading>,
    waiting: Option<Waiting>,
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
    pub fn new(lanes: usize) -> Self {
        Self::sampling(lanes, SweepClock::sample)
    }

    pub fn sampling(lanes: usize, sampler: fn() -> SweepClock) -> Self {
        Self {
            lanes: Vec::new(),
            unread: Ledger::Unseen,
            frontier: Frontier::new(lanes),
            fronts: Vec::new(),
            waiting: None,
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
    }

    pub(super) fn settle(&mut self, ring: &impl Drained) {
        while let Some(Waiting { reading, lane }) = self.waiting {
            if ring.is_lane_drained(lane) != Some(true) {
                return;
            }
            self.frontier.drained(lane);
            match self.frontier.blocker(reading, lane) {
                Some(lane) => self.waiting = Some(Waiting { reading, lane }),
                None => self.release(),
            }
        }
    }

    pub fn observe_drained(&mut self, lanes: impl IntoIterator<Item = usize>) {
        for lane in lanes {
            self.frontier.drained(lane);
        }
        self.release();
    }

    pub fn cells(&self) -> u64 {
        self.cells
    }

    pub fn idle(&mut self) {
        self.clock = (self.sampler)();
        self.frontier.empty();
        self.release();
    }

    pub fn pop(&mut self) -> Option<Delivery<Sealed<E::Meta>>> {
        self.outbox.pop_front()
    }

    pub fn drain(&mut self) -> impl Iterator<Item = Delivery<Sealed<E::Meta>>> + '_ {
        std::iter::from_fn(|| self.pop())
    }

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

    pub fn close_with(&mut self, cause: Cause, writer: &mut Writer<E::Meta>) {
        self.finish(writer);
        self.outbox.push_back(Delivery::Gap(cause, Lost::Unknown));
    }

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

    pub fn finish(&mut self, writer: &mut Writer<E::Meta>) {
        for lane in &mut self.lanes {
            lane.assembly.abort(writer);
            lane.ledger.detach();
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
                let output = self.seal(&header, draft, writer);
                self.hold(header, output, reading);
            }
            Ok(Progress::Partial) => {}
            Err(Torn) => self.report_tear(lane),
        }
    }

    fn seal(
        &self,
        header: &E::Header,
        mut draft: Draft,
        writer: &mut Writer<E::Meta>,
    ) -> Sealed<E::Meta> {
        let meta = E::seal(header, &mut writer.frame(&mut draft), &self.clock);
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
            let state = &mut self.lanes[lane];
            let Some(Held { output, loss, .. }) = state.held.pop_front() else {
                return;
            };
            let next = state.held.front().map(|held| held.reading);
            self.fronts.retain(|front| front.lane() != lane);
            self.fronts.extend(next);
            self.outbox.extend(loss.map(Delivery::from));
            self.outbox.push_back(Delivery::Update { lane, output });
        }
    }

    fn releasable(&mut self) -> Option<usize> {
        let resumed = self.waiting.take();
        let mut candidate = self.fronts.iter().copied().min()?;
        loop {
            let from = resumed
                .filter(|waiting| waiting.reading == candidate)
                .map_or(0, |waiting| waiting.lane);
            if let Some(lane) = self.frontier.blocker(candidate, from) {
                self.waiting = Some(Waiting {
                    reading: candidate,
                    lane,
                });
                return None;
            }
            if !self.has_predecessor(candidate) {
                return Some(candidate.lane());
            }
            candidate = self.tied_after(candidate)?;
        }
    }

    fn tied_after(&self, passed: Reading) -> Option<Reading> {
        self.fronts
            .iter()
            .copied()
            .filter(|front| front.is_tied_with(&passed) && *front > passed)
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
