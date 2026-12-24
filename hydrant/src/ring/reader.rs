use {
    super::{
        attach::{Attacher, ConnectError},
        cell::{Cell, CellCopy},
        dirs::RingDirs,
        lanes::{Delivery, Drained, Lanes},
        publishable::Assembled,
        watcher::RESCAN_PERIOD,
    },
    crate::{
        journal::{Cause, Lost, Meta, Sealed, Writer},
        pump::{Polled, SourceState, SourceStats},
    },
    agave_event_system::subscriber::{StreamBatch, Subscriber, Typed},
    std::{
        mem::ManuallyDrop,
        num::NonZeroUsize,
        time::{Duration, Instant},
    },
};

pub(crate) const SPIN_BEFORE_PARK: Duration = Duration::from_micros(12);
pub(crate) const PARK: Duration = RESCAN_PERIOD;
/// Of this many polls in a row that find the ring empty, one reads the clock, to decide whether to sleep and whether to look for a queue created anew. The others only look at the ring, so a cell published to an idle ring is found within one look.
const IDLE_POLLS_PER_CLOCK: u32 = 8;
/// Of this many polls in a row that find the ring empty, one has the lanes sample their clock and counts the cells the ring refused, as does the poll that goes to sleep. A multiple of [`IDLE_POLLS_PER_CLOCK`].
const IDLE_POLLS_PER_UPKEEP: u32 = 64;
/// The cells the ring refused are counted again after this many cells read, while the ring is never found empty.
const CELLS_PER_REJECTED_COUNT: u64 = 64;

/// The one reader of a ring. It receives the cells, assembles and orders the updates, and hands each on as a sealed draft of a journal, with a gap for every publish it did not receive.
///
/// A reader keeps its subscriber slot and its mapping of the ring until the process exits: dropping it releases neither.
///
/// The slot holds the cursors the next reader takes over, so a reader that stops must leave it exactly as a killed one does. The ring's library unmaps only when it releases the slot, so the mapping stays with it. A process that connects again after a drop therefore adds one mapping of the ring's size each time, of address space and of whatever pages it touched. A reader that follows a re-created stream does drop its handle on the old queue, which nobody will read again.
pub struct Reader<E: Assembled> {
    subscriber: ManuallyDrop<Subscriber<Typed<E>>>,
    lanes: Lanes<E>,
    idle_since: Option<Instant>,
    idle_polls: u32,
    spin: Duration,
    batch: Option<NonZeroUsize>,
    rejected: u64,
    attacher: Attacher,
    refused: Option<ConnectError>,
}

impl<E: Assembled> Reader<E> {
    /// Attaches to the stream of `E` in the events directory, under the reader lock of its state directory. A reader that takes over from one that exited goes on where that one stopped.
    ///
    /// # Errors
    ///
    /// A [`ConnectError`]. `NotPublished` is the one to retry on.
    pub fn connect(dirs: impl Into<RingDirs>) -> Result<Self, ConnectError> {
        let mut attacher = Attacher::open(dirs.into(), E::STREAM.as_str())?;
        let (subscriber, joined) = attacher.attach::<E>()?;
        Ok(Self {
            lanes: Lanes::joined(lane_count(&subscriber), joined),
            batch: None,
            rejected: rejected_cells(&subscriber),
            subscriber: ManuallyDrop::new(subscriber),
            idle_since: None,
            idle_polls: 0,
            spin: SPIN_BEFORE_PARK,
            attacher,
            refused: None,
        })
    }

    /// The reader with this long a spin: for how long after the last cell it goes on polling the ring before it sleeps on it. 12 µs by default.
    ///
    /// A reader that sleeps is woken by the next publish, which costs that publish a system call and the update the time the reader's thread takes to run again, about a microsecond in all. A spin longer than the gaps between updates keeps the reader awake under load, at the price of its core, and `Duration::MAX` never sleeps.
    pub fn spinning_for(mut self, spin: Duration) -> Self {
        self.spin = spin;
        self
    }

    /// Largest supported single-lane read reservation in cells.
    pub const MAX_BATCH_CELLS: usize = 32;

    /// Opts into bounded, single-lane reservations, capped at 32 cells.
    /// A limit of one exercises the batch API. The default is scalar receive.
    /// Every reservation is consumed in full before polling another lane,
    /// settling the frontier or returning a step. Call [Self::flush] before
    /// stopping to commit any additional ready updates and gaps.
    pub fn with_batch_limit(mut self, max: NonZeroUsize) -> Self {
        self.batch = Some(max.min(NonZeroUsize::new(Self::MAX_BATCH_CELLS).unwrap()));
        self
    }

    /// The effective reservation limit, or `None` for scalar receive.
    pub fn batch_limit(&self) -> Option<NonZeroUsize> {
        self.batch
    }

    /// What the reader last saw of the publisher.
    pub fn state(&self) -> SourceState {
        self.attacher.watch().state
    }

    /// How many queues of the stream the reader has seen. It moves when the publisher creates the stream anew.
    pub fn generation(&self) -> u64 {
        self.attacher.watch().generation
    }

    /// Returns one ready step before taking more input. Otherwise receives at most two reservations, the second only while withholding a complete update. Each takes one cell by default or at most the configured batch limit. With no cell it spins, and after 12 µs without one, or the spin given to [`spinning_for`](Self::spinning_for), it sleeps on the ring for at most 20 ms.
    ///
    /// While idle it also looks for a queue the publisher created anew, attaches to it, and reports the change as a `Reconnected` gap.
    pub fn poll(&mut self, writer: &mut Writer<E::Meta>) -> Step<Sealed<E::Meta>> {
        let read = match self.try_receive(writer) {
            Step::Empty => self.idle(writer),
            read => read,
        };
        if !matches!(read, Step::Empty) {
            #[cfg(feature = "hop-timing")]
            crate::hop::busy();
            self.idle_since = None;
            self.idle_polls = 0;
        }
        read
    }

    /// Ends the reading: receives on, for a bounded number of cells, to complete the updates that are half read, then hands every update held and every loss not yet reported to `commit`.
    pub fn flush<T>(
        &mut self,
        writer: &mut Writer<E::Meta>,
        mut commit: impl FnMut(Step<Sealed<E::Meta>>, &mut Writer<E::Meta>) -> T,
    ) {
        let subscriber = &mut *self.subscriber;
        self.lanes
            .complete_in_flight(finish_bound(subscriber), |lanes| {
                receive(subscriber, lanes, writer)
            });
        self.rejected = rejected_cells(subscriber);
        self.lanes.flush(writer, |delivery, writer| {
            commit(Step::from(delivery), writer)
        });
    }

    /// The cells read and the cells the ring refused, in total. The refused cells are as counted last: when the reader was made, on one empty poll in 64 and before every sleep, after crossing each 64-cell boundary while the ring is never empty, and by [`flush`](Self::flush).
    pub fn stats(&self) -> SourceStats {
        SourceStats {
            cells: self.lanes.cells(),
            rejected_cells: self.rejected,
        }
    }

    fn try_receive(&mut self, writer: &mut Writer<E::Meta>) -> Step<Sealed<E::Meta>> {
        if self.refused.is_some() {
            return Step::End;
        }
        if let Some(delivery) = self.lanes.pop() {
            return delivery.into();
        }
        if self.accept_next(writer).is_none() {
            self.lanes.drained();
            return self.lanes.pop().map_or(Step::Empty, Step::from);
        }
        if let Some(delivery) = self.lanes.pop() {
            return delivery.into();
        }
        if !self.lanes.is_withholding() {
            return Step::Partial;
        }
        // an update is whole and is held until no other lane can still hold an earlier one: one more look at the ring, which reads every lane, proves it of them all when it finds none, and costs less than asking the ring lane by lane
        if self.accept_next(writer).is_none() {
            self.lanes.drained();
            return self.lanes.pop().map_or(Step::Partial, Step::from);
        }
        self.settled()
    }

    fn settled(&mut self) -> Step<Sealed<E::Meta>> {
        self.lanes.settle(&*self.subscriber);
        self.lanes.pop().map_or(Step::Partial, Step::from)
    }

    fn accept_next(&mut self, writer: &mut Writer<E::Meta>) -> Option<()> {
        let before = self.lanes.cells();
        if let Some(limit) = self.batch {
            let batch = self.subscriber.try_recv_batch(limit).ok()?;
            accept_batch(&mut self.lanes, batch, writer);
        } else {
            receive(&mut self.subscriber, &mut self.lanes, writer)?;
        }
        self.sample_rejections(before);
        Some(())
    }

    fn sample_rejections(&mut self, before: u64) {
        if before / CELLS_PER_REJECTED_COUNT != self.lanes.cells() / CELLS_PER_REJECTED_COUNT {
            self.rejected = rejected_cells(&self.subscriber);
        }
    }

    fn idle(&mut self, writer: &mut Writer<E::Meta>) -> Step<Sealed<E::Meta>> {
        #[cfg(feature = "hop-timing")]
        crate::hop::idle_poll(true);
        self.idle_polls = self.idle_polls.wrapping_add(1);
        if !self.idle_polls.is_multiple_of(IDLE_POLLS_PER_CLOCK) {
            std::hint::spin_loop();
            return Step::Empty;
        }
        self.idle_with_the_clock(writer)
    }

    // kept out of the loop that only looks at the ring
    #[inline(never)]
    fn idle_with_the_clock(&mut self, writer: &mut Writer<E::Meta>) -> Step<Sealed<E::Meta>> {
        let now = Instant::now();
        let idle_for = now.saturating_duration_since(*self.idle_since.get_or_insert(now));
        let step = IdleStep::after(idle_for, self.spin);
        if step == IdleStep::Park || self.idle_polls.is_multiple_of(IDLE_POLLS_PER_UPKEEP) {
            self.lanes.sample_clock();
            self.rejected = rejected_cells(&self.subscriber);
        }
        let read = match step {
            IdleStep::Spin => {
                std::hint::spin_loop();
                Step::Empty
            }
            // the poll after a sleep that ended without a cell reads the clock again, so the reader goes back to sleep at once
            IdleStep::Park => {
                self.idle_polls = IDLE_POLLS_PER_CLOCK - 1;
                self.park(writer)
            }
        };
        self.follow_publisher(writer, now);
        read
    }

    fn park(&mut self, writer: &mut Writer<E::Meta>) -> Step<Sealed<E::Meta>> {
        match self.accept_parked(writer) {
            Some(()) => self.settled(),
            None => Step::Empty,
        }
    }

    fn accept_parked(&mut self, writer: &mut Writer<E::Meta>) -> Option<()> {
        let before = self.lanes.cells();
        if let Some(limit) = self.batch {
            let batch = self.subscriber.recv_batch_timeout(limit, PARK).ok()?;
            woke(writer);
            accept_batch(&mut self.lanes, batch, writer);
        } else {
            let message = self.subscriber.recv_timeout(PARK).ok()?;
            woke(writer);
            accept(
                &mut self.lanes,
                message.lane_metadata().lane(),
                message.payload(),
                writer,
            );
        }
        self.sample_rejections(before);
        Some(())
    }

    fn follow_publisher(&mut self, writer: &mut Writer<E::Meta>, now: Instant) {
        if self.attacher.has_unattached_queue(now) {
            self.reconnect(writer);
        }
    }

    fn reconnect(&mut self, writer: &mut Writer<E::Meta>) {
        match self.attacher.attach::<E>() {
            Ok((subscriber, _)) => {
                self.lanes.close_with(Cause::Reconnected, writer);
                self.lanes.rescan(lane_count(&subscriber));
                *self.subscriber = subscriber;
            }
            Err(ConnectError::NotPublished) => {}
            Err(error) => {
                eprintln!("error: the stream was re-created and cannot be joined: {error}");
                self.refused = Some(error);
            }
        }
    }
}

/// What one [`Reader::poll`] yielded.
#[derive(Debug, PartialEq, Eq)]
pub enum Step<O> {
    /// A complete update, in order, to commit.
    Event(O),
    /// A loss, to write as a gap.
    Gap(Cause, Lost),
    /// A cell was read and nothing is ready yet.
    Partial,
    /// No cell was read.
    Empty,
    /// The stream was created anew as one this reader cannot join. Nothing more is read.
    End,
}

impl<O> From<Delivery<O>> for Step<O> {
    fn from(delivery: Delivery<O>) -> Self {
        match delivery {
            Delivery::Update { output, .. } => Self::Event(output),
            Delivery::Gap(cause, lost) => Self::Gap(cause, lost),
        }
    }
}

impl<M: Meta> Step<Sealed<M>> {
    /// Writes the step to the journal and says what the pump is to do next.
    pub fn commit(self, writer: &mut Writer<M>) -> Polled {
        match self {
            Self::Event(output) => {
                #[cfg(feature = "hop-timing")]
                crate::hop::committing();
                writer.commit(output);
                #[cfg(feature = "hop-timing")]
                crate::hop::committed();
            }
            Self::Gap(cause, lost) => writer.gap(cause, lost),
            Self::Empty => return Polled::Empty,
            Self::End => return Polled::End,
            Self::Partial => {}
        }
        Polled::Progress
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IdleStep {
    Spin,
    Park,
}

impl IdleStep {
    fn after(idle_for: Duration, spin: Duration) -> Self {
        if idle_for < spin {
            Self::Spin
        } else {
            Self::Park
        }
    }
}

impl<Mode> Drained for Subscriber<Mode> {
    fn is_lane_drained(&self, lane: usize) -> Option<bool> {
        Subscriber::is_lane_drained(self, lane)
    }
}

fn receive<E: Assembled>(
    subscriber: &mut Subscriber<Typed<E>>,
    lanes: &mut Lanes<E>,
    writer: &mut Writer<E::Meta>,
) -> Option<()> {
    let message = subscriber.try_recv().ok()?;
    accept(
        lanes,
        message.lane_metadata().lane(),
        message.payload(),
        writer,
    );
    Some(())
}

fn finish_bound<E: Assembled>(subscriber: &Subscriber<Typed<E>>) -> usize {
    lane_count(subscriber).saturating_mul(E::MAX_CHUNKS as usize)
}

fn woke<M: Meta>(writer: &mut Writer<M>) {
    #[cfg(feature = "hop-timing")]
    crate::hop::woke();
    writer.wake_parked();
}

fn accept_batch<E: Assembled>(
    lanes: &mut Lanes<E>,
    batch: StreamBatch<'_, Typed<E>>,
    writer: &mut Writer<E::Meta>,
) {
    // Dropping acknowledges even unread cells. Queue every result, including
    // decode failures, before releasing the reservation to the subscriber.
    let lane = batch.lane_metadata().lane();
    for item in batch.iter() {
        accept(lanes, lane, item.payload(), writer);
    }
}

fn accept<E: Assembled>(
    lanes: &mut Lanes<E>,
    lane: usize,
    payload: &[u8],
    writer: &mut Writer<E::Meta>,
) {
    #[cfg(feature = "hop-timing")]
    let received_at = crate::hop::now();
    let mut copy = CellCopy::new();
    let cell = Cell::from_payload(payload, &mut copy);
    #[cfg(feature = "hop-timing")]
    let last = cell.as_ref().is_ok_and(|cell| {
        crate::hop::received(received_at, cell.stamp(), cell.index(), cell.count());
        cell.index() + 1 == cell.count()
    });
    lanes.accept(lane, cell, writer);
    #[cfg(feature = "hop-timing")]
    crate::hop::accepted(last);
}

fn lane_count<E: Assembled>(subscriber: &Subscriber<Typed<E>>) -> usize {
    subscriber.lanes_metadata().iter().count()
}

fn rejected_cells<E: Assembled>(subscriber: &Subscriber<Typed<E>>) -> u64 {
    subscriber
        .lanes_metadata()
        .iter()
        .map(|lane| lane.rejected_items())
        .fold(0, u64::saturating_add)
}

#[cfg(test)]
mod tests;
