use {
    super::{
        CLOSED, Journal, PIN_SLOTS, PORTS_PER_WORD, SEQ_MASK,
        arm::arm,
        header::Control,
        layout::table_slot,
        record::{Ended, Meta, Record, RecordRef},
        region::SegmentHead,
        segment::{Segment, expect_reads},
    },
    std::{
        cell::Cell,
        marker::PhantomData,
        ptr::NonNull,
        sync::{
            Arc,
            atomic::{
                self, AtomicU64,
                Ordering::{Acquire, Relaxed, SeqCst},
            },
        },
        task::Context,
    },
};

#[cfg(feature = "tokio")]
use super::stats::PortStats;

const UNLIMITED: u64 = u64::MAX;

/// Where a reader stands in a journal: the sequence of the record it reads next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cursor {
    next: u64,
}

/// A replay from the position asked for would miss events, or nothing says it would not.
#[derive(Debug, PartialEq, Eq)]
pub struct Incomplete {
    /// The lowest position a replay is complete from now, or `None` while the journal has set none. At [`NO_COMPLETE_REPLAY`](super::NO_COMPLETE_REPLAY) no replay is complete.
    pub complete_from: Option<u64>,
}

impl Incomplete {
    /// A floor at the largest position stands for one past it, which no position reaches: no replay is complete.
    ///
    /// That also refuses a replay from the largest position when the horizon stopped one below it, which would be complete. The refusal is forced by what a floor is, not chosen:
    /// the floor is one `u64` in the journal's control page, which a follower in another process reads and which the wire carries as it is, and the step past a horizon at the largest position saturates to the same value as the step past the one below it.
    /// Telling the two apart takes a bit the page and the wire do not have, so the ambiguous value is read as the case in which a replay would miss events.
    pub(super) fn refuses(floor: u64, position: u64) -> bool {
        position < floor || floor == super::NO_COMPLETE_REPLAY
    }
}

/// What [`Port::read`] found at a cursor.
pub enum Read<'p, M> {
    /// The record at the cursor, which has moved past it.
    Record(RecordRef<'p, M>),
    /// No record is published at the cursor yet.
    Idle,
    /// The record at the cursor was evicted. The cursor has moved to the tail, the oldest record kept.
    Lapped {
        /// The replay floor at that moment, as `complete_from` gives it: the lowest position a replay is complete from, `None` while the journal has set none, and [`NO_COMPLETE_REPLAY`](crate::journal::NO_COMPLETE_REPLAY) when no replay is complete.
        resume: Option<u64>,
    },
    /// Every record was read and the writer closed the journal.
    Ended(Ended),
}

/// What [`Port::lookup`] found at a sequence.
pub enum Lookup<'p, M> {
    /// The record at the sequence.
    Found(RecordRef<'p, M>),
    /// No record is kept there: it was evicted, or none was ever written at the sequence.
    Lapped {
        /// The replay floor at that moment, as `complete_from` gives it: the lowest position a replay is complete from, `None` while the journal has set none, and [`NO_COMPLETE_REPLAY`](crate::journal::NO_COMPLETE_REPLAY) when no replay is complete.
        resume: Option<u64>,
    },
}

/// What [`Port::watch`] left the port in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Watched {
    /// Nothing is published past the cursor. The waker is registered and is woken when the writer publishes or closes.
    Parked,
    /// A record is published past the cursor or the journal is closed: read again. The waker may be woken all the same. It is also the answer, with nothing to read, when the kernel refused the barrier a first sleep needs, so that a port never sleeps where a publish could pass it unseen.
    Ready,
}

#[derive(Clone, Copy)]
struct Pin {
    number: u64,
    /// Every sequence of the segment below this was written: a seal or a head a lookup measured since the pin was taken, or 0 before any.
    written: u64,
    segment: NonNull<Segment>,
    head: NonNull<SegmentHead>,
}

// SAFETY: a pin only points into the journal's pool and heads, which are `Sync` and outlive the port that owns the pin
unsafe impl Send for Pin {}

impl Pin {
    fn new(number: u64, segment: &Segment, head: &SegmentHead) -> Self {
        Self {
            number,
            written: 0,
            segment: NonNull::from(segment),
            head: NonNull::from(head),
        }
    }

    #[inline]
    fn sealed(&self) -> u32 {
        // SAFETY: the heads are allocated once in the journal's region, which outlives the port holding this pin
        unsafe { self.head.as_ref() }.sealed()
    }

    fn records(&self) -> NonNull<u8> {
        // SAFETY: the pool is allocated once with the journal and outlives the port holding this pin
        unsafe { self.segment.as_ref() }.records()
    }

    fn release(&self) {
        // SAFETY: the pool is allocated once with the journal and outlives the port holding this pin
        unsafe { self.segment.as_ref() }.unpin();
    }
}

#[derive(Clone, Copy)]
struct Run {
    start: u64,
    end: u64,
    records: NonNull<u8>,
    segment: NonNull<Segment>,
}

// SAFETY: a run only points into the journal's pool and records, which are `Sync` and outlive the port that owns the run
unsafe impl Send for Run {}

impl Run {
    const NONE: Self = Self {
        start: 0,
        end: 0,
        records: NonNull::dangling(),
        segment: NonNull::dangling(),
    };

    fn over(pin: Pin, start: u64, end: u64) -> Self {
        Self {
            start,
            end,
            records: pin.records(),
            segment: pin.segment,
        }
    }

    #[inline]
    fn holds(&self, seq: u64, limit: u64) -> bool {
        seq >= self.start && seq < self.end.min(limit)
    }
}

enum Located {
    Record { seq: u64, pin: Pin, index: usize },
    Idle,
    Lapped { resume: Option<u64> },
    Ended(Ended),
}

/// One reader of a journal, in the process of its writer.
///
/// It reads records in place. To do so it pins at most two segments, which the writer does not reuse while they are pinned, so a port that stops reading, or whose thread stalls or ends without dropping it, holds two segments back and never the writer: the journal has two segments for each port outside its budget. It is `Send` and not `Sync`.
pub struct Port<M> {
    journal: Arc<Journal<M>>,
    control: Control,
    index: usize,
    pins: [Option<Pin>; PIN_SLOTS],
    recent: usize,
    run: Run,
    known_head: u64,
    table_mask: u64,
    closed: bool,
    guess: Guess,
    thread_bound: PhantomData<Cell<()>>,
}

/// Where the record after the last one read and its payload most likely lie.
///
/// The record follows the last one read, and the writer fills a segment's arena downwards, one draft after the other, so the payload of the next record ends where the last one read starts. A port that finds the head moved asks the processor for those lines at once, the record's first, so that they travel from the writer's core together instead of one after the other.
/// It is only a hint: what the port reads is still located through the head and the record, and a wrong guess costs the lines it asked for.
#[derive(Clone, Copy)]
struct Guess {
    record: usize,
    end: usize,
    len: usize,
}

impl Cursor {
    /// The sequence of the record the cursor reads next. It is a sequence of the journal and not a position of an event.
    pub fn seq(&self) -> u64 {
        self.next
    }
}

impl<M> std::fmt::Debug for Read<'_, M> {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Record(record) => record.fmt(out),
            Self::Idle => out.write_str("Idle"),
            Self::Lapped { resume } => write!(out, "Lapped {{ resume: {resume:?} }}"),
            Self::Ended(ended) => write!(out, "Ended({ended:?})"),
        }
    }
}

impl<M: Meta> Port<M> {
    pub(super) fn new(journal: Arc<Journal<M>>, index: usize) -> Self {
        Self {
            control: journal.control,
            table_mask: journal.layout.table_mask,
            journal,
            index,
            pins: [None; PIN_SLOTS],
            recent: 0,
            run: Run::NONE,
            known_head: 0,
            closed: false,
            guess: Guess {
                record: 0,
                end: 0,
                len: 0,
            },
            thread_bound: PhantomData,
        }
    }

    /// A cursor at sequence 0, the first record the journal ever held. Once that record is evicted, a read from it answers `Lapped` and moves to the tail.
    pub fn start(&self) -> Cursor {
        Cursor { next: 0 }
    }

    /// The record at the cursor, which moves past it. It never blocks.
    ///
    /// Inside a segment it has located it loads no atomic until the cursor reaches the head it saw last.
    #[inline]
    pub fn read(&mut self, cursor: &mut Cursor) -> Read<'_, M> {
        self.read_within(cursor, UNLIMITED)
    }

    /// The record at `seq`, for a reader that keeps sequences and reads their records later, as the sessions of a shard do.
    ///
    /// `Lapped` also answers a sequence that no record was written at: one at or past the head, or one past the seal of its segment.
    pub fn lookup(&mut self, seq: u64) -> Lookup<'_, M> {
        let number = seq >> self.journal.layout.shift;
        let noted = self
            .pins
            .iter()
            .position(|pin| pin.is_some_and(|pin| pin.number == number && seq < pin.written));
        let segment = match noted {
            Some(hit) => {
                self.recent = hit;
                self.pins[hit].map(|pin| pin.segment)
            }
            None => self.written_in(number, seq),
        };
        match segment {
            Some(segment) => Lookup::Found(self.record_at(segment, seq)),
            None => Lookup::Lapped {
                resume: self.control.complete_from(),
            },
        }
    }

    /// The segment of `number` if it can be pinned and `seq` was written in it, measured against the head this port knows, which is loaded anew only for a sequence at or past it. The end found is noted in the pin.
    #[cold]
    #[inline(never)]
    fn written_in(&mut self, number: u64, seq: u64) -> Option<NonNull<Segment>> {
        let slot = self.slot(number)?;
        if seq >= self.known_head {
            self.refresh_head();
        }
        let written = self.written_end(self.pins[slot].as_ref()?);
        let pin = self.pins[slot].as_mut()?;
        pin.written = written;
        (seq < written).then_some(pin.segment)
    }

    /// One past the last sequence written in the pinned segment, as far as the head this port knows tells: the seal of a segment the head has left, the head inside the one it is in.
    #[inline]
    fn written_end(&self, pin: &Pin) -> u64 {
        let shift = self.journal.layout.shift;
        match self.known_head >> shift > pin.number {
            true => (pin.number << shift) + u64::from(pin.sealed()),
            false => self.known_head,
        }
    }

    /// A cursor at the first record whose horizon reaches `position`: every event at or above the position follows it, among events below it that the caller skips.
    ///
    /// It searches the segments and then the records of one by horizon, in a logarithmic number of loads.
    ///
    /// # Errors
    ///
    /// [`Incomplete`] when the journal holds no event yet, when `position` is below the replay floor, and when the floor is [`NO_COMPLETE_REPLAY`](super::NO_COMPLETE_REPLAY).
    pub fn cursor_from(&mut self, position: u64) -> Result<Cursor, Incomplete> {
        let unestablished = self.control.complete_from().is_none();
        if unestablished || self.control.head.load(Acquire) & SEQ_MASK == 0 {
            return Err(Incomplete {
                complete_from: None,
            });
        }
        let next = loop {
            if let Some(next) = self.first_reaching(position) {
                break next;
            }
        };
        match self.control.complete_from() {
            Some(complete_from) if Incomplete::refuses(complete_from, position) => {
                Err(Incomplete {
                    complete_from: Some(complete_from),
                })
            }
            _ => Ok(Cursor { next }),
        }
    }

    /// The replay floor: the lowest position a replay is complete from, or `None` until the first event or the first loss sets one.
    pub fn complete_from(&self) -> Option<u64> {
        self.control.complete_from()
    }

    /// The sequence of the oldest record the journal keeps.
    pub fn tail(&self) -> u64 {
        self.control.tail.load(Acquire)
    }

    /// Registers the waker of `cx` to be woken when the writer publishes, then looks at the head once more, so that a record published meanwhile is not slept through. A port has one waker: the last one registered.
    pub fn watch(&mut self, cx: &Context<'_>, cursor: Cursor) -> Watched {
        let slot = &self.journal.slots[self.index];
        slot.waker.register(cx.waker());
        self.parked_word().fetch_or(self.bit(), Relaxed);
        atomic::fence(SeqCst);
        // the bit is stored, with a barrier, before the arming is looked at, and the head is loaded after it: see `arm`
        let armed = arm(&self.journal.armed, &*self.journal);
        self.journal.relay(self.index);
        self.refresh_head();
        // a port that could not make the writer cross a barrier must not sleep on its bit
        if !armed || self.closed || self.known_head > cursor.next {
            Watched::Ready
        } else {
            Watched::Parked
        }
    }

    /// A cursor at the head, which reads only the records published from now on.
    pub fn head(&mut self) -> Cursor {
        self.refresh_head();
        Cursor {
            next: self.known_head,
        }
    }

    /// Wakes the ports this one was asked to wake. The writer wakes at most four parked ports itself and leaves each a share of the others, so a port that is woken must call this or [`watch`](Self::watch) soon, as a shard does at every poll.
    pub fn relay(&self) {
        self.journal.relay(self.index);
    }

    fn refresh_head(&mut self) {
        let word = self.control.head.load(Acquire);
        self.known_head = word & SEQ_MASK;
        self.closed = word & CLOSED != 0;
    }

    #[inline(always)]
    fn read_within(&mut self, cursor: &mut Cursor, limit: u64) -> Read<'_, M> {
        let seq = cursor.next;
        if self.run.holds(seq, limit) {
            cursor.next = seq + 1;
            self.note_guess(self.run.segment, (seq - self.run.start) as usize);
            return Read::Record(self.run_record(seq));
        }
        if seq >= self.known_head && self.nothing_at(seq) {
            return Read::Idle;
        }
        let located = self.locate(cursor, limit);
        self.resolve(located)
    }

    /// Whether no record is published at `seq` and the journal is open: one load of the head and one comparison, the closed bit being the highest of the word.
    ///
    /// A reader that polls does nothing else until the writer publishes, so the publish costs it one mispredicted branch, and the dispatch on what `locate` found is not a second one.
    #[inline(always)]
    fn nothing_at(&self, seq: u64) -> bool {
        self.control.head.load(Acquire) <= seq
    }

    #[inline(never)]
    fn locate(&mut self, cursor: &mut Cursor, limit: u64) -> Located {
        loop {
            if cursor.next >= limit {
                return Located::Idle;
            }
            if cursor.next >= self.known_head {
                self.refresh_head();
                if cursor.next >= self.known_head {
                    return self.at_head();
                }
                self.guess.expect(Record::<M>::EVENT_BYTES);
            }
            let layout = &self.journal.layout;
            let number = cursor.next >> layout.shift;
            let index = (cursor.next & layout.mask()) as u32;
            let Some(pin) = self.pin(number) else {
                return self.evicted(cursor);
            };
            let shift = self.journal.layout.shift;
            let crossed = self.known_head >> shift > number;
            if crossed && index >= pin.sealed() {
                cursor.next = (number + 1) << shift;
                continue;
            }
            let seq = cursor.next;
            cursor.next += 1;
            let start = number << shift;
            let end = match crossed {
                true => start + u64::from(pin.sealed()),
                false => self.known_head,
            };
            self.run = Run::over(pin, start, end);
            return Located::Record {
                seq,
                pin,
                index: index as usize,
            };
        }
    }

    fn at_head(&self) -> Located {
        if self.closed {
            Located::Ended(self.control.ended())
        } else {
            Located::Idle
        }
    }

    fn evicted(&self, cursor: &mut Cursor) -> Located {
        cursor.next = self.control.tail.load(Acquire);
        Located::Lapped {
            resume: self.control.complete_from(),
        }
    }

    fn resolve(&mut self, located: Located) -> Read<'_, M> {
        match located {
            Located::Record { seq, pin, index } => {
                self.note_guess(pin.segment, index);
                Read::Record(self.record_in(pin.segment, seq, index))
            }
            Located::Idle => Read::Idle,
            Located::Lapped { resume } => Read::Lapped { resume },
            Located::Ended(ended) => Read::Ended(ended),
        }
    }

    #[inline(always)]
    fn note_guess(&mut self, segment: NonNull<Segment>, index: usize) {
        // SAFETY: as in `record_in`, which every caller calls next with the same segment and index
        let segment = unsafe { segment.as_ref() };
        // SAFETY: as above
        let record = unsafe { segment.record::<M>(index) };
        self.guess.note(record, segment);
    }

    fn record_at(&self, segment: NonNull<Segment>, seq: u64) -> RecordRef<'_, M> {
        self.record_in(segment, seq, (seq & self.journal.layout.mask()) as usize)
    }

    fn record_in(&self, segment: NonNull<Segment>, seq: u64, index: usize) -> RecordRef<'_, M> {
        // SAFETY: the pool is allocated once with the journal, which the port keeps alive for as long as this borrow
        let segment = unsafe { segment.as_ref() };
        // SAFETY: the segment is one this port holds a validated pin on, and every caller checked `index` against the seal of a segment the head has left or against an Acquire-loaded head inside the segment, so the record was written before that store; a lookup checks it against the end noted in the pin, which is such a seal or head, noted since the pin was taken
        let record = unsafe { segment.record::<M>(index) };
        RecordRef {
            seq,
            record,
            segment,
        }
    }

    #[inline(always)]
    fn run_record(&self, seq: u64) -> RecordRef<'_, M> {
        let at = (seq - self.run.start) as usize * size_of::<Record<M>>();
        // SAFETY: the run is cleared whenever its pin is released, so the pin is held, and `seq` lies in `start..end`, below the sealed or Acquire-loaded head of that segment
        let record = unsafe { &*self.run.records.as_ptr().add(at).cast::<Record<M>>() };
        // SAFETY: the pool is allocated once with the journal, which the port keeps alive for as long as this borrow
        let segment = unsafe { self.run.segment.as_ref() };
        RecordRef {
            seq,
            record,
            segment,
        }
    }

    #[inline]
    fn pin(&mut self, number: u64) -> Option<Pin> {
        let slot = self.slot(number)?;
        self.pins[slot]
    }

    /// The slot of the pin on the segment of `number`, taken now if this port holds none.
    #[inline]
    fn slot(&mut self, number: u64) -> Option<usize> {
        match self
            .pins
            .iter()
            .position(|pin| pin.is_some_and(|pin| pin.number == number))
        {
            Some(hit) => {
                self.recent = hit;
                Some(hit)
            }
            None => self.repin(number),
        }
    }

    #[cold]
    #[inline(never)]
    fn repin(&mut self, number: u64) -> Option<usize> {
        let victim = self.victim();
        self.unpin(victim);
        let layout = &self.journal.layout;
        let slot = layout.table[table_slot(self.table_mask, number)].load(Acquire) as usize;
        let (segment, head) = (&layout.pool[slot], &layout.heads[slot]);
        segment.pin(head, number).then(|| {
            self.pins[victim] = Some(Pin::new(number, segment, head));
            self.recent = victim;
            victim
        })
    }

    fn victim(&self) -> usize {
        self.pins
            .iter()
            .position(Option::is_none)
            .unwrap_or((self.recent + 1) % PIN_SLOTS)
    }

    fn unpin(&mut self, victim: usize) {
        if let Some(pin) = self.pins[victim].take() {
            if self.run.segment == pin.segment {
                self.run = Run::NONE;
            }
            pin.release();
        }
    }

    fn first_reaching(&mut self, position: u64) -> Option<u64> {
        let head = self.control.head.load(Acquire) & SEQ_MASK;
        let tail = self.control.tail.load(Acquire);
        if tail >= head {
            // the writer stores a head at or above a tail before the tail, so a tail above the head is a head loaded before an eviction: both are loaded again
            return (tail == head).then_some(head);
        }
        let layout = &self.journal.layout;
        let (tail_number, last_number) = (tail >> layout.shift, (head - 1) >> layout.shift);
        let number = self.last_starting_below(position, tail_number, last_number);
        let pin = self.pin(number)?;
        let layout = &self.journal.layout;
        let count = match number == head >> layout.shift {
            true => head & layout.mask(),
            false => u64::from(pin.sealed()),
        };
        if count > layout.capacity() {
            return None;
        }
        let count = count as usize;
        let index = self.first_horizon_reaching(pin, count, position);
        if index == 0 && count > 0 && number != tail_number && self.horizon_at(pin, 0) >= position {
            return None;
        }
        Some(match index {
            index if index < count => (number << layout.shift) | index as u64,
            _ if number < last_number => (number + 1) << layout.shift,
            _ => head,
        })
    }

    fn last_starting_below(&self, position: u64, tail_number: u64, last_number: u64) -> u64 {
        let first_horizon = &self.journal.layout.first_horizon;
        let (mut low, mut high) = (tail_number, last_number);
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            if first_horizon[table_slot(self.table_mask, mid)].load(Acquire) < position {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        low
    }

    fn first_horizon_reaching(&self, pin: Pin, count: usize, position: u64) -> usize {
        let (mut low, mut high) = (0, count);
        while low < high {
            let mid = low + (high - low) / 2;
            if self.horizon_at(pin, mid) >= position {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        low
    }

    fn horizon_at(&self, pin: Pin, index: usize) -> u64 {
        self.record_in(pin.segment, 0, index).horizon()
    }
}

#[cfg(feature = "tokio")]
impl<M: Meta> Port<M> {
    #[inline]
    pub(crate) fn read_below(&mut self, cursor: &mut Cursor, limit: Cursor) -> Read<'_, M> {
        self.read_within(cursor, limit.next)
    }

    pub(crate) fn rouse(&self) {
        self.journal.slots[self.index].waker.wake();
    }

    pub(crate) fn publish(&self, stats: PortStats) {
        self.journal.slots[self.index].stats.store(stats);
    }
}

#[cfg(any(feature = "tokio", test))]
impl<M: Meta> Port<M> {
    pub(crate) fn doze(&mut self, cx: &Context<'_>) -> Watched {
        self.release();
        self.journal.slots[self.index].waker.register(cx.waker());
        atomic::fence(SeqCst);
        self.refresh_head();
        match self.closed {
            true => Watched::Ready,
            false => Watched::Parked,
        }
    }

    fn release(&mut self) {
        (0..PIN_SLOTS).for_each(|held| self.unpin(held));
    }
}

impl<M> Port<M> {
    fn parked_word(&self) -> &AtomicU64 {
        &self.journal.parked[self.index / PORTS_PER_WORD]
    }

    fn bit(&self) -> u64 {
        1 << (self.index % PORTS_PER_WORD)
    }
}

impl Guess {
    /// Notes `record`, the last one read, and its payload. A gap or a large payload leaves the guess of the payload as it was.
    #[inline(always)]
    fn note<M>(&mut self, record: &Record<M>, segment: &Segment) {
        self.record = std::ptr::from_ref(record).addr() + size_of::<Record<M>>();
        let payload = &record.payload;
        if payload.len > 0 && !payload.is_large() {
            self.end = segment.records().as_ptr().addr() + payload.offset as usize;
            self.len = payload.len as usize;
        }
    }

    #[inline(always)]
    fn expect(&self, event_bytes: usize) {
        if self.record != 0 {
            expect_reads(std::ptr::without_provenance(self.record), event_bytes);
        }
        if self.len > 0 {
            expect_reads(
                std::ptr::without_provenance(self.end.wrapping_sub(self.len)),
                self.len,
            );
        }
    }
}

impl<M> Drop for Port<M> {
    fn drop(&mut self) {
        self.parked_word().fetch_and(!self.bit(), Relaxed);
        self.journal.retire(self.index);
        self.journal.slots[self.index].waker.take();
        self.pins
            .iter_mut()
            .filter_map(Option::take)
            .for_each(|pin| pin.release());
    }
}

#[cfg(test)]
mod tests;
