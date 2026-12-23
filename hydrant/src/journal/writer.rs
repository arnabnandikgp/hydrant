mod budget;
mod place;

use {
    super::{
        CLOSED, ConfigError, HEAD_BATCH, INLINE_RESERVATION_MAX, Journal, SEQ_MASK,
        arm::DISARM_AFTER,
        draft::{Arena, Draft, FrameMut, LARGEST_ROOM, Marks, Room, Sealed},
        header::Control,
        large::{LargeBuf, LargePool},
        record::{Cause, Ended, Kind, Lost, Meta, Payload},
        segment::Segment,
        share::Shared,
        stats::PumpStats,
    },
    bytes::Bytes,
    std::{
        collections::VecDeque,
        io,
        mem::MaybeUninit,
        path::Path,
        sync::{
            Arc,
            atomic::{
                self,
                Ordering::{Relaxed, Release, SeqCst},
            },
        },
    },
};

/// A later version may add a counter: start from `default()` and set the ones that are counted.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct SweepStats {
    /// Cells the source read from its ring, in total.
    pub cells: u64,
    /// Cells the ring refused from its publishers because it was full, in total.
    pub rejected_cells: u64,
}

struct LiveSegment {
    number: u64,
    slot: u32,
    records: u32,
    larges: u32,
    reserved: u32,
    back: usize,
    large: usize,
    last_horizon: u64,
}

impl LiveSegment {
    #[inline(always)]
    fn slot(&self) -> usize {
        self.slot as usize
    }

    #[inline(always)]
    fn stage(&mut self, segment: &Segment, body: Body) -> (Payload, usize) {
        match body {
            Body::Inline(payload) => (payload, 0),
            Body::Large(held) => {
                let payload = Payload::large(self.larges, held.start, held.len, held.at);
                // SAFETY: only the pump stages, and the record naming this handle is written after it, so its seat is empty and unread
                unsafe { segment.hold(self.larges, held.master) };
                self.larges += 1;
                (payload, held.class)
            }
        }
    }
}

const LIVE_SEGMENT_BYTES: usize = 48;
const DRAINING_BYTES: usize = 16;

const _: () = assert!(size_of::<LiveSegment>() == LIVE_SEGMENT_BYTES);
const _: () = assert!(size_of::<Draining>() == DRAINING_BYTES);

struct Draining {
    slot: u32,
    large: usize,
}

#[derive(Clone, Copy, Default)]
struct SlotDrafts {
    open: u32,
    epoch: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Slot {
    Reserved,
    Unreserved,
}

struct Held {
    master: Bytes,
    start: u32,
    len: u32,
    class: usize,
    at: u64,
}

enum Body {
    Inline(Payload),
    Large(Held),
}

struct Placed {
    body: Body,
    wire_len: usize,
    slot: Slot,
}

/// How far the next event raises the replay floor, after a loss whose extent only that event bounds.
#[derive(Clone, Copy, PartialEq, Eq)]
enum FloorPending {
    Settled,
    /// A loss of unknown extent in the generation being written, or no event yet: what was lost lies at or below the horizon the next event leaves.
    PastHorizon,
    /// A generation just started, whose events all lie at or above its resume: what the reconnect lost lies below the position of the first, which the generation holds whole.
    AtPosition,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum HeadStore {
    Batched,
    Due,
}

struct Geometry {
    record_bytes: usize,
    capacity: u64,
    segment_bytes: usize,
}

/// The one writer of a journal.
///
/// An update is written in three steps, so that its bytes are copied once, straight into the journal: a [`Draft`] reserves the memory, [`write`](Self::write) fills it, and [`commit`](Self::commit) appends the record that names it. [`put`](Self::put) does the three for bytes that are already whole.
///
/// Dropping the writer closes the journal as [`Ended::Shutdown`].
pub struct Writer<M: Meta> {
    journal: Arc<Journal<M>>,
    id: u64,
    control: Control,
    geometry: Geometry,
    older: VecDeque<LiveSegment>,
    open: Option<LiveSegment>,
    draining: Vec<Draining>,
    free: Vec<usize>,
    drafts: Vec<SlotDrafts>,
    pub(super) large: LargePool,
    /// The box of the last draft with a buffer of its own that was committed or discarded.
    large_box: Option<Box<MaybeUninit<LargeBuf>>>,
    scratch: Vec<u8>,
    next_number: u64,
    large_live: usize,
    large_draining: usize,
    unpublished: usize,
    /// How many unpublished records make the writer store the head: 16, or 1 while the pump keeps up with its source.
    head_batch: usize,
    head_store: HeadStore,
    /// Publishes in a row that ran the barrier and found no reader to wake.
    quiet: u32,
    horizon: u64,
    complete_from: u64,
    floor_pending: FloorPending,
    stats: PumpStats,
    /// Whether a counter that few sweeps move was moved since the counters were last stored for the observers: a gap, or what the source counted.
    rare_stats_moved: bool,
    closed: bool,
    published: Option<Shared>,
    #[cfg(test)]
    relocations: u64,
}

impl<M: Meta> Writer<M> {
    pub(super) fn new(journal: Arc<Journal<M>>) -> Self {
        let pool = journal.layout.pool.len();
        let geometry = Geometry {
            record_bytes: journal.layout.record_bytes,
            capacity: journal.layout.capacity(),
            segment_bytes: journal.layout.segment_bytes,
        };
        let layout = &journal.layout;
        let large = LargePool::new(Arc::clone(&layout.returns), layout.area.clone());
        Self {
            control: journal.control,
            id: journal.id,
            journal,
            geometry,
            older: VecDeque::new(),
            open: None,
            draining: Vec::new(),
            free: (0..pool).rev().collect(),
            drafts: vec![SlotDrafts::default(); pool],
            large,
            large_box: None,
            scratch: Vec::new(),
            next_number: 0,
            large_live: 0,
            large_draining: 0,
            unpublished: 0,
            head_batch: HEAD_BATCH,
            head_store: HeadStore::Batched,
            quiet: 0,
            horizon: 0,
            complete_from: 0,
            floor_pending: FloorPending::PastHorizon,
            stats: PumpStats::default(),
            rare_stats_moved: true,
            closed: false,
            published: None,
            #[cfg(test)]
            relocations: 0,
        }
    }

    /// Reserves memory for an update of at most `room`: in the open segment up to the inline reservation of 16 KiB, in a buffer of its own above it.
    ///
    /// Panics when a shared journal has no slot free for a room above the inline reservation, which `try_draft` answers with `None`.
    #[inline]
    pub fn draft(&mut self, room: Room) -> Draft {
        self.try_draft(room).expect("a free slot")
    }

    /// As [`draft`](Self::draft), for a caller that can do without the draft.
    ///
    /// `None` when the room is above the inline reservation and every slot of its octave in a shared journal's large area lies under a draft still open or a buffer still read.
    ///
    /// # Panics
    ///
    /// When the room's total is above what a record can name, 4 GiB less 16 KiB.
    #[inline]
    pub fn try_draft(&mut self, room: Room) -> Option<Draft> {
        let bound = room.total();
        assert!(
            bound <= LARGEST_ROOM,
            "a draft's room is larger than a record can name"
        );
        let (arena, large) = if bound > INLINE_RESERVATION_MAX {
            let buf = self.draft_large(bound)?;
            let spare = self.large_box.take().unwrap_or_else(Box::new_uninit);
            (Arena::NONE, Some(Box::write(spare, buf)))
        } else {
            (self.reserve(bound), None)
        };
        Some(Draft {
            journal: self.id,
            arena,
            large,
            prefix_room: room.prefix as u32,
            bound: bound as u32,
            filled: 0,
            marks: Marks::default(),
        })
    }

    /// Whether a draft of this room can always be taken: a shared journal has no place for an update above the largest it was opened for, and `draft` panics on one.
    pub fn holds(&self, room: usize) -> Result<(), ConfigError> {
        let largest = self.large.largest();
        let inline = room <= INLINE_RESERVATION_MAX;
        match room <= LARGEST_ROOM && (inline || LargePool::class_of(room) <= largest) {
            true => Ok(()),
            false => Err(ConfigError::DraftTooLarge {
                room,
                largest: largest.min(LARGEST_ROOM),
            }),
        }
    }

    /// Takes the buffer out of the box a draft held it in, and keeps the box for the next draft that has a buffer, so that such a draft allocates no box but the first.
    fn unboxed(&mut self, buf: Box<LargeBuf>) -> LargeBuf {
        let boxed = Box::into_raw(buf);
        // SAFETY: the pointer is that of a box, so it is valid for a read, and the value is read once: the box is made again as one of memory that holds no value, which drops none
        let (buf, spare) = unsafe { (boxed.read(), Box::from_raw(boxed.cast())) };
        self.large_box = Some(spare);
        buf
    }

    // a spare of another class may lie in the last slot of the octave, so spares are released before the room is refused
    fn draft_large(&mut self, bound: usize) -> Option<LargeBuf> {
        self.large.collect();
        if !self.large.has_spare(bound) {
            self.make_room(LargePool::class_of(bound));
        }
        while !self.large.has_place(bound) {
            if !self.large.release_largest() {
                return None;
            }
        }
        Some(self.large.take(bound))
    }

    /// Appends `bytes` to the data of the draft, and forgets a prefix or a suffix put around it before.
    ///
    /// # Panics
    ///
    /// When the draft was made by the writer of another journal, and when the bytes run past the room of the draft.
    #[inline]
    pub fn write(&mut self, draft: &mut Draft, bytes: &[u8]) {
        self.own(draft);
        draft.marks = Marks::default();
        let start = (draft.prefix_room + draft.filled) as usize;
        let end = start + bytes.len();
        assert!(end <= draft.bound as usize, "a chunk exceeds its draft");
        let Arena {
            slot,
            start: at,
            epoch,
        } = draft.arena;
        match &mut draft.large {
            Some(buf) => buf.bytes_mut()[start..end].copy_from_slice(bytes),
            None if self.is_current(slot, epoch) => {
                // SAFETY: the draft is open and current, so its range is unreferenced by any record and its segment cannot be recycled
                let region = unsafe {
                    self.segment(slot)
                        .arena_mut(at as usize + start, bytes.len())
                };
                region.copy_from_slice(bytes);
            }
            None => {}
        }
        draft.filled += bytes.len() as u32;
    }

    /// The draft's data and the room around it, to put a prefix and a suffix with. Call it once the data is whole: a later `write` forgets what was put.
    ///
    /// # Panics
    ///
    /// When the draft was made by the writer of another journal.
    #[inline]
    pub fn frame<'a>(&'a mut self, draft: &'a mut Draft) -> FrameMut<'a> {
        self.own(draft);
        let Draft {
            arena: Arena { slot, start, epoch },
            large,
            marks,
            prefix_room,
            bound,
            filled,
            ..
        } = draft;
        *marks = Marks::default();
        let bound = *bound as usize;
        let region = match large {
            Some(buf) => &mut buf.bytes_mut()[..bound],
            None if self.is_current(*slot, *epoch) => {
                // SAFETY: the draft is open and current, so its range is unreferenced by any record and its segment cannot be recycled
                unsafe { self.segment(*slot).arena_mut(*start as usize, bound) }
            }
            None => {
                self.scratch.resize(bound, 0);
                &mut self.scratch[..]
            }
        };
        FrameMut::new(region, marks, *prefix_room as usize, *filled as usize)
    }

    /// The bytes the sealed update is stored as: its prefix, data and suffix. They are empty when the journal evicted the draft's segment while the draft was open.
    ///
    /// # Panics
    ///
    /// When the draft was made by the writer of another journal.
    pub fn wire<'a>(&'a self, sealed: &'a Sealed<M>) -> &'a [u8] {
        let draft = &sealed.draft;
        self.own(draft);
        let (start, len) = (draft.wire_start(), draft.wire_len());
        let Arena {
            slot,
            start: at,
            epoch,
        } = draft.arena;
        match &draft.large {
            Some(buf) => &buf.bytes()[start..start + len],
            None if self.is_current(slot, epoch) => {
                // SAFETY: the draft is open and current: only this thread writes it and its segment cannot be recycled
                unsafe { self.segment(slot).inline(at as usize + start, len) }
            }
            None => &[],
        }
    }

    /// Hands the draft's memory back without appending a record.
    ///
    /// # Panics
    ///
    /// When the draft was made by the writer of another journal.
    pub fn discard(&mut self, draft: Draft) {
        self.own(&draft);
        let bound = draft.bound as usize;
        let Arena { slot, start, epoch } = draft.arena;
        match draft.large {
            Some(buf) => {
                let buf = self.unboxed(buf);
                self.large.give_back(buf);
            }
            None if self.is_current(slot, epoch) => {
                self.drafts[slot as usize].open -= 1;
                if let Some(open) = self.open.as_mut().filter(|open| open.slot == slot) {
                    open.reserved -= 1;
                    if open.back == start as usize {
                        open.back += bound;
                    }
                }
            }
            None => {}
        }
    }

    /// Appends an event whose payload is `wire`, copied once: a draft, a write and a commit.
    ///
    /// # Panics
    ///
    /// As [`draft`](Self::draft).
    pub fn put(&mut self, wire: &[u8], meta: M, position: u64) {
        let mut draft = self.draft(Room {
            prefix: 0,
            data: wire.len(),
            suffix: 0,
        });
        self.write(&mut draft, wire);
        self.commit(Sealed::new(draft, meta, position));
    }

    /// Appends the sealed update as an event record and raises the horizon to its position.
    ///
    /// Readers see the record once the head is published: with the record itself while the writer [publishes each record](Self::publish_each_record) or a reader is parked, and otherwise after 16 records at most or at the end of the sweep. To make room the writer evicts the oldest segment, without waiting for whoever reads it.
    ///
    /// An update whose draft lay in a segment the journal evicted meanwhile is lost, and a gap of cause [`Cause::Abandoned`] is appended in its place.
    ///
    /// # Panics
    ///
    /// When the draft was made by the writer of another journal.
    #[inline]
    pub fn commit(&mut self, sealed: Sealed<M>) {
        let Sealed {
            draft,
            meta,
            position,
        } = sealed;
        self.own(&draft);
        let Arena { slot, start, epoch } = draft.arena;
        if draft.large.is_none()
            && let Some(offset) = self.take_open_draft(slot, epoch, start, &draft)
        {
            let wire_len = draft.wire_len();
            let payload = Payload::inline(offset as u32, wire_len as u32);
            return self.commit_placed(
                meta,
                position,
                wire_len,
                Body::Inline(payload),
                Slot::Reserved,
            );
        }
        let Some(placed) = self.place(draft) else {
            self.gap(Cause::Abandoned, Lost::Unknown);
            return;
        };
        self.commit_placed(meta, position, placed.wire_len, placed.body, placed.slot);
    }

    #[inline(always)]
    fn take_open_draft(
        &mut self,
        slot: u32,
        epoch: u64,
        start: u32,
        draft: &Draft,
    ) -> Option<usize> {
        let open = self.open.as_mut().filter(|open| open.slot == slot)?;
        let tracked = &mut self.drafts[slot as usize];
        (tracked.epoch == epoch).then(|| {
            tracked.open -= 1;
            open.reserved -= 1;
            start as usize + draft.wire_start()
        })
    }

    #[inline(always)]
    fn commit_placed(&mut self, meta: M, position: u64, wire_len: usize, body: Body, slot: Slot) {
        self.horizon = self.horizon.max(position);
        self.stats.appended += 1;
        self.stats.bytes += wire_len as u64;
        if self.floor_pending != FloorPending::Settled {
            self.settle_floor(position);
        }
        self.append(Kind::Event(meta), position, body, slot);
    }

    /// Appends a gap record and raises the replay floor past what was lost.
    ///
    /// The gap's resume is one past the horizon, or one past the bound of [`Lost::AtMost`] when that is higher. After [`Lost::Unknown`] the floor is settled by the next event, one past the horizon that event leaves. [`Cause::Reconnected`] starts a new generation at its resume: the horizon is set to it, whatever positions follow.
    pub fn gap(&mut self, cause: Cause, lost: Lost) {
        self.count_gap(cause);
        let resume = match (cause.starts_a_generation(), lost) {
            (true, _) => self.start_generation(),
            (false, Lost::AtMost(bound)) => {
                let resume = self.horizon.max(bound).saturating_add(1);
                self.raise_complete_from(resume);
                resume
            }
            (false, Lost::Unknown) => {
                self.floor_pending = FloorPending::PastHorizon;
                self.past_horizon()
            }
        };
        self.append(
            Kind::Gap { cause, resume },
            0,
            Body::Inline(Payload::NONE),
            Slot::Unreserved,
        );
        if cause.starts_a_generation() {
            self.horizon = resume;
        }
    }

    // records of the new generation are placed at or above `resume` whatever their positions, so a replay from it starts right after the gap
    // what the reconnect lost is unknown until the generation's first event, and lies below it: an event at the resume or behind it leaves the replay from the resume complete, one past it raises the floor to itself
    // a loss of unknown extent still pending is not bounded by the reconnect and stays pending
    fn start_generation(&mut self) -> u64 {
        let resume = self.past_horizon();
        self.raise_complete_from(resume);
        if self.floor_pending == FloorPending::Settled {
            self.floor_pending = FloorPending::AtPosition;
        }
        resume
    }

    #[cold]
    fn settle_floor(&mut self, position: u64) {
        let floor = match self.floor_pending {
            FloorPending::Settled => return,
            FloorPending::PastHorizon => self.past_horizon(),
            FloorPending::AtPosition => position,
        };
        self.floor_pending = FloorPending::Settled;
        self.raise_complete_from(floor);
    }

    /// Ends a sweep: publishes the head if records are unpublished, gives back spare buffers the budget has no room for, and stores the counters, with those of the source, for the observers.
    pub fn end_sweep(&mut self, sweep: SweepStats) {
        if self.unpublished > 0 {
            self.publish();
        }
        self.large.collect();
        while self.over_budget(0) && self.large.release_largest() {}
        self.stats.sweeps += 1;
        if (self.stats.cells, self.stats.rejected_cells) != (sweep.cells, sweep.rejected_cells) {
            self.stats.cells = sweep.cells;
            self.stats.rejected_cells = sweep.rejected_cells;
            self.rare_stats_moved = true;
        }
        self.publish_stats();
    }

    /// Has the head published with every record from now on, or with `false` once every 16 records and at the end of a sweep, which is how a writer starts.
    ///
    /// A pump asks for every record while its source runs dry within a sweep: the record just written is then the newest there is, and a reader that polls the head would otherwise wait for the sweep to end, or for the records behind it in a burst. It asks for batches after a sweep that never found the source empty, when it is behind and a store of the head for each record would take from the rate it catches up at.
    pub fn publish_each_record(&mut self, each: bool) {
        self.head_batch = if each { 1 } else { HEAD_BATCH };
    }

    /// Wakes the parked ports now and has the next record publish the head at once. A source calls it when it wakes from a sleep with something to write.
    pub fn wake_parked(&mut self) {
        if self.journal.any_parked() {
            self.head_store = HeadStore::Due;
            self.journal.wake_parked();
        }
    }

    pub(super) fn share_at(&mut self, dir: &Path) -> io::Result<()> {
        self.published = Some(Shared::start(dir, &self.journal)?);
        Ok(())
    }

    /// Closes the journal: every reader reads the records left and then `ended`. A shared journal is withdrawn from its directory.
    pub fn close(mut self, ended: Ended) {
        self.finish(ended);
    }

    /// The counters as of now.
    pub fn stats(&self) -> PumpStats {
        PumpStats {
            retained: self.retained() as u64,
            horizon: self.horizon,
            ..self.stats
        }
    }

    #[cfg(test)]
    pub(crate) fn relocations(&self) -> u64 {
        self.relocations
    }

    fn segment(&self, slot: u32) -> &Segment {
        &self.journal.layout.pool[slot as usize]
    }

    fn is_current(&self, slot: u32, epoch: u64) -> bool {
        self.drafts[slot as usize].epoch == epoch
    }

    #[inline(always)]
    fn own(&self, draft: &Draft) {
        assert!(
            draft.journal == self.id,
            "a draft belongs to the journal that made it"
        );
    }

    fn finish(&mut self, ended: Ended) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.seal_open();
        self.control.set_ended(ended);
        self.store_head(self.next_seq() | CLOSED);
        // a port that dozes sets no flag and arms nothing: it registers its waker, runs a barrier and loads the head, so the close runs one between its store and its wakes
        atomic::fence(SeqCst);
        self.journal.wake_all();
        self.publish_stats();
        self.published = None;
    }

    fn count_gap(&mut self, cause: Cause) {
        self.rare_stats_moved = true;
        self.stats.gaps[cause.index()] += 1;
        self.stats.lost_events = self.stats.lost_events.saturating_add(cause.events());
    }

    // a publisher may claim the largest position, after which there is none: the floor stops there, and a floor there refuses every replay
    fn past_horizon(&self) -> u64 {
        self.horizon.saturating_add(1)
    }

    fn raise_complete_from(&mut self, floor: u64) {
        if floor > self.complete_from {
            self.complete_from = floor;
            self.control.complete_from.store(floor, Release);
        }
    }

    #[inline(always)]
    fn next_seq(&self) -> u64 {
        match &self.open {
            Some(open) => self.seq_after(open),
            None => self.seq_after_sealed(),
        }
    }

    #[inline(always)]
    fn seq_after(&self, newest: &LiveSegment) -> u64 {
        (newest.number << self.journal.layout.shift) | u64::from(newest.records)
    }

    // between the seal of one segment and the opening of the next the newest segment is the last sealed one
    #[cold]
    #[inline(never)]
    fn seq_after_sealed(&self) -> u64 {
        self.older.back().map_or(0, |newest| self.seq_after(newest))
    }

    // a reader that loads a tail above the head it loaded takes the head for one loaded before the eviction and loads both again, so the head is never left below the tail: it is stored first, at the tail itself when the newest segment is the one evicted
    fn publish_through(&mut self, tail: u64) {
        if self.control.head.load(Relaxed) & SEQ_MASK < tail {
            self.store_head(self.next_seq().max(tail));
        }
    }

    #[inline]
    fn publish(&mut self) {
        self.store_head(self.next_seq());
    }

    // the barrier between the store of the head and the load of the readers' flags is run only while a reader may be asleep: see `arm`
    #[inline(always)]
    fn store_head(&mut self, word: u64) {
        self.control.head.store(word, Release);
        #[cfg(feature = "hop-timing")]
        crate::hop::head_stored();
        self.unpublished = 0;
        self.head_store = HeadStore::Batched;
        if self.journal.is_armed() {
            self.wake_sleepers(word);
        }
    }

    #[inline(never)]
    fn wake_sleepers(&mut self, word: u64) {
        atomic::fence(SeqCst);
        let ports = self.journal.wake_parked();
        let followers = self.journal.ring_bell(word);
        if ports || followers {
            self.quiet = 0;
            return;
        }
        self.quiet += 1;
        if self.quiet >= DISARM_AFTER {
            self.quiet = 0;
            self.journal.disarm();
        }
    }

    fn publish_stats(&mut self) {
        self.stats.retained = self.retained() as u64;
        self.stats.horizon = self.horizon;
        match self.rare_stats_moved {
            true => self.journal.stats.store(&self.stats),
            false => self.journal.stats.store_swept(&self.stats),
        }
        self.rare_stats_moved = false;
    }
}

impl<M: Meta> Drop for Writer<M> {
    fn drop(&mut self) {
        self.finish(Ended::Shutdown);
    }
}

#[cfg(test)]
mod tests;
