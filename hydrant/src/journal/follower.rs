#[cfg(feature = "fuzzing")]
pub mod fuzzing;
mod geometry;
mod same_box;
mod seek;
mod transport;

#[cfg(test)]
pub(crate) mod memory;
#[cfg(test)]
mod tests;

use {
    super::{
        CLOSED, INLINE_RESERVATION_MAX, SEQ_MASK,
        header::SHUTDOWN,
        record::{Cause, Ended, Kind, Meta, Payload, Record},
    },
    crate::ring::reader::{PARK, SPIN_BEFORE_PARK},
    geometry::{
        COMPLETE_FROM_AT, ENDED_AT, Geometry, HEAD_AT, NUMBER_IN_HEAD, SEALED_IN_HEAD, TAIL_AT,
    },
    std::{
        fmt, io,
        marker::PhantomData,
        mem::{MaybeUninit, align_of, offset_of, size_of},
        ops::Range,
        path::Path,
        ptr,
        sync::atomic::{self, Ordering::Acquire},
        thread,
        time::{Duration, Instant},
    },
};
pub use {
    same_box::SameBox,
    transport::{Spare, Transport, Width},
};

const SLOT_BYTES: usize = 256;
const WORD: usize = size_of::<u32>();
const PAYLOAD_TAG_AT: usize = 16;
const KIND_AT: usize = 40;
const KIND_BODY: usize = 8;
const INLINE_TAG: u32 = 0;
const LARGE_TAG: u32 = 1;
const EVENT_TAG: u32 = 0;
const GAP_TAG: u32 = 1;
const LARGEST_RECORDED: u64 = u32::MAX as u64;
const LARGEST_INLINE: u64 = INLINE_RESERVATION_MAX as u64;
const UNREADABLE: u64 = u64::MAX;
/// The most idle polls between two readings of the clock: a follower that polls without a pause spends less than a tenth of a nanosecond a poll on it.
const MOST_POLLS_PER_CLOCK: u32 = 256;
/// Two readings of the clock closer than this are those of a follower that polls without sleeping: a thirty-second of a park period at the most polls between them leaves the daemon checked within a sixteenth of a period.
const FAST: Duration = PARK.checked_div(64).unwrap();
/// The readings in a row that must lie that close before the clock is read less often than at every poll.
const FAST_POLLS: u32 = 64;

const _: () = {
    assert!(offset_of!(Record<[u64; 10]>, payload) == PAYLOAD_TAG_AT);
    assert!(offset_of!(Record<[u64; 10]>, kind) == KIND_AT);
};

/// A record that a follower may read out of memory another process wrote.
///
/// # Safety
///
/// The type is `#[repr(C)]`, holds no pointer or reference, and is valid for every bit pattern, padding included. Its schema tag changes whenever its layout does.
pub unsafe trait Plain: Meta {}

/// A record type together with the tag its journal is shared under.
pub trait Schema: Plain {
    /// The tag a journal of this record is shared under; it changes with the layout.
    const SCHEMA: u64;
}

macro_rules! plain {
    ($($type:ty),*) => {
        $(
            // SAFETY: every bit pattern of an integer is a valid value
            unsafe impl Plain for $type {}
        )*
    };
}

plain!(u8, u16, u32, u64, i8, i16, i32, i64);

// SAFETY: an array is valid when every element is, whatever the bits
unsafe impl<P: Plain, const N: usize> Plain for [P; N] {}

/// Why a follower could not attach.
///
/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum AttachError {
    /// No journal is shared in the directory, or the process that shared it has exited.
    NotServing,
    /// A journal is shared there and this follower cannot read it.
    Mismatch(Why),
    /// Any other failure. Off Linux every attach fails with it, of kind `Unsupported`.
    Io(io::Error),
}

impl fmt::Display for AttachError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotServing => out.write_str("no journal is being served there"),
            Self::Mismatch(why) => {
                write!(out, "the journal is not one this follower can read: {why}")
            }
            Self::Io(error) => write!(out, "the journal cannot be attached: {error}"),
        }
    }
}

/// What about a journal a follower cannot read.
///
/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Why {
    /// The file does not start with the magic of a journal.
    Magic,
    /// The journal's format is of another version.
    Version,
    /// The journal is shared under another schema tag.
    Schema,
    /// The journal's records have another size.
    RecordSize,
    /// The header places a region outside the file or out of alignment.
    Layout,
    /// The link in the directory does not name a descriptor of a process.
    Link,
    /// The file is not sealed against shrinking, so it could be cut under the follower.
    Unsealed,
    /// The bell is not one of this version.
    Bell,
}

impl fmt::Display for Why {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.write_str(match self {
            Self::Magic => "it is not a hydrant journal",
            Self::Version => "its format version differs",
            Self::Schema => "its schema tag differs from the follower's",
            Self::RecordSize => "its record size differs from the follower's",
            Self::Layout => "its header places regions outside the file",
            Self::Link => "its link does not name a daemon file descriptor",
            Self::Unsealed => "its file is not sealed against shrinking",
            Self::Bell => "its bell is of another version",
        })
    }
}

impl std::error::Error for AttachError {}

impl From<io::Error> for AttachError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// How a copy of a payload went.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Copied {
    /// The whole range was copied, and the payload was still kept after the copy: the bytes are the payload's.
    Whole,
    /// The payload was evicted before or during the copy, or the journal could not be read. What the destination holds is unspecified.
    ///
    /// The `next` that follows reports the loss: `Lapped` when the payload was evicted, `Gone` when the journal could not be read.
    Lapped,
    /// Nothing was copied: the range does not lie inside the payload of the event returned last, the destination has another length, or the vector could not grow.
    Refused,
}

/// How a park ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Parked {
    /// The park ended before its time was up: read again. It is a hint and no proof that a record was published. The head moved past the cursor or the journal closed, or the sleep ended for another reason: a signal interrupted it, the word it sleeps on had already changed when it went to sleep, or the kernel woke it without cause. The `next` that follows may be `Idle`.
    Woken,
    /// Nothing was published within the bounded time of one sleep.
    TimedOut,
    /// The process that shared the journal has exited and left no record unread, or the journal could not be read.
    Gone,
}

/// An event record as a follower returns it: the follower's own copy of the record, without the payload.
#[derive(Debug, Clone, Copy)]
pub struct Followed<'f, M> {
    /// The sequence of the record in the journal.
    pub seq: u64,
    /// The highest position of the events appended up to this record.
    pub horizon: u64,
    /// The position the event was committed at.
    pub position: u64,
    /// The metadata the event was committed with.
    pub meta: &'f M,
    /// The length of the payload in bytes, to copy with [`Follower::copy`] or [`Follower::copy_into`].
    pub len: usize,
}

/// What [`Follower::next`] found.
#[derive(Debug)]
pub enum Next<'f, M> {
    /// An event. Its payload stays in the journal until it is copied.
    Event(Followed<'f, M>),
    /// A gap: events are missing between the records around it.
    Gap {
        /// Why they are missing.
        cause: Cause,
        /// The position a replay goes on from: one past the horizon at the gap, or one past the bound the publisher gave for the loss when that is higher.
        resume: u64,
    },
    /// No record is published past the last one returned.
    Idle,
    /// The record to read was evicted. The follower goes on at the tail, the oldest record kept.
    Lapped {
        /// The replay floor at that moment, as `complete_from` gives it: the lowest position a replay is complete from, `None` while the journal has set none, and [`NO_COMPLETE_REPLAY`](crate::journal::NO_COMPLETE_REPLAY) when no replay is complete.
        resume: Option<u64>,
    },
    /// Every record was read and the writer closed the journal.
    Ended(Ended),
    /// The process that shared the journal exited without closing it, or the journal's bytes are not those of a journal. Nothing more is read.
    Gone,
}

/// The follower's own copy of one record.
///
/// It claims no byte initialised: a record has padding, which a writer in this process leaves unwritten, and a copy of the record out of that writer's memory carries the padding along. Only the discriminants are read as bytes, and they are fields.
#[repr(C, align(64))]
struct Slot([MaybeUninit<u8>; SLOT_BYTES]);

fn tag(slot: &Slot, at: usize) -> u32 {
    let word = slot.0[at..at + WORD].as_ptr().cast::<[u8; WORD]>();
    // SAFETY: the pointer covers the four bytes just sliced, and they are initialised: the slot starts zeroed, a transport fills it from a file or a device, whose bytes all are, or from a record this process wrote, and the word is a discriminant, which the writer of a record always stores, the cause's whenever the kind is a gap
    u32::from_le_bytes(unsafe { word.read() })
}

fn well_formed(slot: &Slot) -> bool {
    let payload = matches!(tag(slot, PAYLOAD_TAG_AT), INLINE_TAG | LARGE_TAG);
    let kind = match tag(slot, KIND_AT) {
        EVENT_TAG => true,
        GAP_TAG => (tag(slot, KIND_AT + KIND_BODY) as usize) < Cause::KINDS,
        _ => false,
    };
    payload && kind
}

#[derive(Clone, Copy)]
struct Place {
    number: u64,
    slot: usize,
    index: u64,
}

impl Place {
    fn seq(&self, shift: u32) -> u64 {
        (self.number << shift) | self.index
    }
}

#[derive(Clone, Copy)]
struct Held {
    seq: u64,
    number: u64,
    slot: usize,
    payload: Payload,
    len: usize,
}

enum Located {
    Ready(Place),
    Skipped,
    Idle,
    Ended(Ended),
    Lapped,
}

enum Advance {
    Record(Place),
    Idle,
    Ended(Ended),
    Lapped,
    Failed,
}

/// A reader of a journal that another process writes, over a transport `T`: by default a read-only mapping of a journal on the same machine.
///
/// It trusts nothing it reads. Each record is copied out, the journal is asked again whether the record was still kept, and the copy is checked before it is read as a value, so a journal that is evicted, cut short or corrupted under the follower ends in `Lapped` or `Gone` and never in a panic.
pub struct Follower<M: Plain, T: Transport = SameBox> {
    transport: T,
    geometry: Geometry,
    cursor: u64,
    slot: Box<Slot>,
    held: Option<Held>,
    gone: bool,
    checked: Instant,
    looked: Instant,
    idle_polls: u32,
    clock_stride: u32,
    fast_polls: u32,
    guess: Guess,
    record: PhantomData<fn() -> M>,
}

/// The file offsets at which the record after the last one read and its payload most likely lie: the record follows the last one, and the payload ends where the last one starts, since the writer fills a segment's arena downwards. As for a port, a follower that finds the head moved asks for those lines, the record's first, before it copies the record, and what it copies is still located through the head and the record and validated after the copy.
#[derive(Clone, Copy)]
struct Guess {
    record: u64,
    end: u64,
    len: u64,
}

impl<M: Plain> Follower<M> {
    /// Attaches to the journal shared in `dir` under the tag `schema`, at its head: records published before the attach are not read, unless [`seek`](Self::seek) goes back to them.
    ///
    /// # Errors
    ///
    /// [`AttachError::NotServing`] when nothing is shared there, [`AttachError::Mismatch`] when what is shared cannot be read by this follower, and [`AttachError::Io`] otherwise, which off Linux is every attach.
    pub fn attach(dir: &Path, schema: u64) -> Result<Self, AttachError> {
        Self::over(SameBox::open(dir)?, schema)
    }
}

impl<M: Plain> Follower<M> {
    /// As [`attach`](Self::attach), polling every 20 ms while nothing is shared in `dir`.
    ///
    /// It blocks the calling thread until a daemon serves, and returns at once on any error but `NotServing`.
    pub fn attach_when_serving(dir: &Path, schema: u64) -> Result<Self, AttachError> {
        loop {
            match Self::attach(dir, schema) {
                Err(AttachError::NotServing) => thread::sleep(PARK),
                attached => return attached,
            }
        }
    }
}

impl<M: Plain, T: Transport> Follower<M, T> {
    pub(crate) fn over(transport: T, schema: u64) -> Result<Self, AttachError> {
        const {
            assert!(
                size_of::<Record<M>>() <= SLOT_BYTES
                    && align_of::<Record<M>>() <= align_of::<Slot>()
            );
        };
        let geometry = Geometry::read(&transport, schema, size_of::<Record<M>>())?;
        let cursor = transport.load(HEAD_AT, Width::Whole) & SEQ_MASK;
        Ok(Self {
            transport,
            geometry,
            cursor,
            slot: Box::new(Slot([MaybeUninit::new(0); SLOT_BYTES])),
            held: None,
            gone: false,
            checked: Instant::now(),
            looked: Instant::now(),
            idle_polls: 0,
            clock_stride: 1,
            fast_polls: 0,
            guess: Guess {
                record: 0,
                end: 0,
                len: 0,
            },
            record: PhantomData,
        })
    }

    /// The record after the one returned last.
    ///
    /// It never sleeps: on `Idle` call it again for the lowest latency, at the cost of a core, or call `park` to give the core up.
    #[expect(clippy::should_implement_trait, reason = "next borrows the follower")]
    pub fn next(&mut self) -> Next<'_, M> {
        self.held = None;
        match self.advance() {
            Advance::Record(place) => self.deliver(place),
            Advance::Idle => self.idle(),
            Advance::Ended(ended) => self.ended_unless_unreadable(ended),
            Advance::Lapped => self.lapped(),
            Advance::Failed => self.fail(),
        }
    }

    /// Copies `range` of the payload of the event `next` returned last into `out`.
    ///
    /// `Refused` means the range is not inside the payload of the event `next` returned last, or `out` is not as long as the range.
    pub fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied {
        let Some((held, at)) = self.reach(&range).filter(|_| out.len() == range.len()) else {
            return Copied::Refused;
        };
        self.fetch(&held, at, &mut Spare::of_initialised(out))
    }

    /// As [`copy`](Self::copy), into a vector.
    ///
    /// On `Whole` the vector holds exactly the range. On `Refused` it is untouched. On `Lapped` it is left empty, because the copy may already have overwritten what it held.
    pub fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
        let Some((held, at)) = self.reach(&range) else {
            return Copied::Refused;
        };
        let wanted = range.len();
        if out.try_reserve(wanted.saturating_sub(out.len())).is_err() {
            return Copied::Refused;
        }
        out.clear();
        let mut spare = Spare::over(&mut out.spare_capacity_mut()[..wanted]);
        let copied = self.fetch(&held, at, &mut spare);
        if copied == Copied::Whole {
            // SAFETY: a whole fetch filled the spare, so the first `wanted` bytes are initialised
            unsafe { out.set_len(wanted) };
        }
        copied
    }

    /// The sequence of the event whose payload can be copied: the one `next` returned last, or `None` when it returned anything but an event.
    pub fn held_seq(&self) -> Option<u64> {
        self.held.map(|held| held.seq)
    }

    /// What tells the journal this follower attached to from every other one, a later one served by the same daemon in the same directory among them: a word its header was given once.
    pub fn generation(&self) -> u64 {
        self.geometry.generation
    }

    /// An upper bound, in bytes, on the payload of any event whose bytes [`copy`](Self::copy) can read, to size buffers with: a longer one is refused.
    ///
    /// A payload lies in its segment or in the large area. In a segment it is a draft of at most the inline reservation of 16 KiB, which keeps its length when it is relocated or carried to the open segment, so `copy` reads no more there however large the segments are. In the large area it lies in one slot, so it is at most the largest slot, the power of two the largest update and 16 KiB round up to. A journal without a large area has its large payloads refused.
    pub fn largest_payload(&self) -> usize {
        let geometry = &self.geometry;
        let large = geometry.large.as_ref().map_or(0, |_| geometry.large_slot);
        let inline = LARGEST_INLINE.min(geometry.segment_bytes);
        large.max(inline).min(LARGEST_RECORDED) as usize
    }

    fn reach(&self, range: &Range<usize>) -> Option<(Held, u64)> {
        let held = self.held?;
        let inside = range.start <= range.end && range.end <= held.len;
        let at = inside.then(|| self.payload_at(&held, range)).flatten()?;
        Some((held, at))
    }

    fn fetch(&mut self, held: &Held, at: u64, spare: &mut Spare<'_>) -> Copied {
        if self.transport.copy(at, spare).is_err() || !spare.is_full() {
            return self.unreadable();
        }
        atomic::fence(Acquire);
        match self.holds(held.slot, held.number) {
            true => Copied::Whole,
            false => self.evicted(held),
        }
    }

    // the cursor goes back to the event, so the `next` that follows finds its segment evicted and answers `Lapped`: left one past the event, it stands in the segment after when the event was the last its own could hold, and that segment may still be kept
    #[cold]
    fn evicted(&mut self, held: &Held) -> Copied {
        self.cursor = held.seq;
        Copied::Lapped
    }

    #[cold]
    fn unreadable(&mut self) -> Copied {
        self.lose();
        Copied::Lapped
    }

    // the cursor goes past any head, so no `next` that follows reads a record: `locate` finds nothing past it, `idle` answers `Gone` for a gone follower and `ended_unless_unreadable` once the journal is closed, `park` answers `Gone` without loading the head, and `seek` refuses to move it
    #[cold]
    fn lose(&mut self) {
        self.gone = true;
        self.cursor = UNREADABLE;
    }

    fn lost(&self) -> bool {
        self.cursor == UNREADABLE
    }

    // a daemon publishes its last records, and closes the journal, before it exits: the head is loaded after the exit was seen, so what it published last is read before `Gone`
    fn left_unread(&self) -> bool {
        !self.lost() && self.passed(self.word(HEAD_AT))
    }

    fn gone_unless_left_unread(&self) -> Parked {
        match self.left_unread() {
            true => Parked::Woken,
            false => Parked::Gone,
        }
    }

    /// Waits for the head to pass the cursor: it spins for 12 µs and then sleeps for a bounded time.
    ///
    /// It sleeps until the daemon publishes, so the next event arrives a wake-up later than for a caller that polls `next`.
    /// `Woken` does not say that the daemon published: a sleep also ends early when it is interrupted, so the `next` after it may be `Idle`.
    /// `Gone` is returned only after the daemon exited and every record it published was read, and a follower that never parks learns it from `next` at idle.
    pub fn park(&mut self) -> Parked {
        if self.gone {
            return self.gone_unless_left_unread();
        }
        let started = Instant::now();
        loop {
            let word = self.word(HEAD_AT);
            if self.passed(word) {
                return Parked::Woken;
            }
            if started.elapsed() >= SPIN_BEFORE_PARK {
                return self.sleep(word);
            }
            std::hint::spin_loop();
        }
    }

    fn sleep(&mut self, word: u64) -> Parked {
        match self.transport.park(word) {
            Parked::Gone => {
                self.gone = true;
                self.gone_unless_left_unread()
            }
            parked => parked,
        }
    }

    fn passed(&self, word: u64) -> bool {
        word & SEQ_MASK > self.cursor || word & CLOSED != 0
    }

    fn word(&self, at: usize) -> u64 {
        self.transport.load(at, Width::Whole)
    }

    fn half(&self, at: usize) -> u64 {
        self.transport.load(at, Width::Half)
    }

    fn head(&self) -> u64 {
        self.word(HEAD_AT) & SEQ_MASK
    }

    fn complete_from(&self) -> Option<u64> {
        Some(self.word(COMPLETE_FROM_AT)).filter(|floor| *floor != 0)
    }

    fn slot_of(&self, number: u64) -> Option<usize> {
        let slot = self.half(self.geometry.table_entry(number)) as usize;
        (slot < self.geometry.pool && self.holds(slot, number)).then_some(slot)
    }

    fn holds(&self, slot: usize, number: u64) -> bool {
        self.word(self.geometry.head_of(slot) + NUMBER_IN_HEAD) == number
    }

    fn sealed(&self, slot: usize) -> u64 {
        self.half(self.geometry.head_of(slot) + SEALED_IN_HEAD)
    }

    fn ended(&self) -> Ended {
        match self.half(ENDED_AT) as u32 {
            SHUTDOWN => Ended::Shutdown,
            _ => Ended::SourceExhausted,
        }
    }

    fn advance(&mut self) -> Advance {
        loop {
            match self.locate() {
                Located::Skipped => {}
                Located::Ready(place) => return self.read(place),
                Located::Idle => return Advance::Idle,
                Located::Ended(ended) => return Advance::Ended(ended),
                Located::Lapped => return Advance::Lapped,
            }
        }
    }

    fn locate(&mut self) -> Located {
        let word = self.word(HEAD_AT);
        let head = word & SEQ_MASK;
        if self.cursor >= head {
            return match word & CLOSED {
                0 => Located::Idle,
                _ => Located::Ended(self.ended()),
            };
        }
        let Guess { record, end, len } = self.guess;
        if record > 0 {
            self.transport
                .prefetch(record, self.geometry.record_bytes as usize);
        }
        if len > 0 {
            self.transport.prefetch(end.wrapping_sub(len), len as usize);
        }
        let shift = self.geometry.shift;
        let number = self.cursor >> shift;
        let Some(slot) = self.slot_of(number) else {
            return Located::Lapped;
        };
        let index = self.cursor & self.geometry.mask();
        let crossed = head >> shift > number;
        if crossed && index >= self.sealed(slot) {
            return self.skip_sealed(slot, number);
        }
        Located::Ready(Place {
            number,
            slot,
            index,
        })
    }

    fn skip_sealed(&mut self, slot: usize, number: u64) -> Located {
        if !self.holds(slot, number) {
            return Located::Lapped;
        }
        self.cursor = (number + 1) << self.geometry.shift;
        Located::Skipped
    }

    fn read(&mut self, place: Place) -> Advance {
        let geometry = &self.geometry;
        let at = geometry.segment_at(place.slot) + place.index * geometry.record_bytes;
        let bytes = &mut self.slot.0[..geometry.record_bytes as usize];
        let mut spare = Spare::over(bytes);
        if self.transport.copy(at, &mut spare).is_err() || !spare.is_full() {
            return Advance::Failed;
        }
        atomic::fence(Acquire);
        if !self.holds(place.slot, place.number) {
            return Advance::Lapped;
        }
        match well_formed(&self.slot) {
            true => Advance::Record(place),
            false => Advance::Failed,
        }
    }

    fn deliver(&mut self, place: Place) -> Next<'_, M> {
        let seq = place.seq(self.geometry.shift);
        self.cursor = seq + 1;
        // SAFETY: `read` re-checked the segment number after the copy and `well_formed` checked every discriminant, and `Plain` makes any bytes of `M` valid, so the aligned slot holds a valid `Record<M>`
        let record = unsafe { &*ptr::from_ref(&*self.slot).cast::<Record<M>>() };
        let geometry = &self.geometry;
        self.guess.record =
            geometry.segment_at(place.slot) + (place.index + 1) * geometry.record_bytes;
        match &record.kind {
            Kind::Event(meta) => {
                let len = record.payload.len as usize;
                if len > 0 && !record.payload.is_large() {
                    self.guess.end =
                        geometry.segment_at(place.slot) + u64::from(record.payload.offset);
                    self.guess.len = len as u64;
                }
                self.held = Some(Held {
                    seq,
                    number: place.number,
                    slot: place.slot,
                    payload: record.payload,
                    len,
                });
                Next::Event(Followed {
                    seq,
                    horizon: record.horizon,
                    position: record.position,
                    meta,
                    len,
                })
            }
            Kind::Gap { cause, resume } => Next::Gap {
                cause: *cause,
                resume: *resume,
            },
        }
    }

    fn idle(&mut self) -> Next<'_, M> {
        self.check_daemon();
        match self.gone && !self.left_unread() {
            true => Next::Gone,
            false => Next::Idle,
        }
    }

    /// Asks whether the daemon has exited, once a park period.
    ///
    /// The clock is not read at every idle poll of a follower that polls without a pause: it would spend most of each poll reading it, and would look at the head that much less often.
    /// It is read at every poll until [`FAST_POLLS`] readings in a row lay less than [`FAST`] apart. From then it is read once in `clock_stride` polls, a count that doubles at each such reading up to [`MOST_POLLS_PER_CLOCK`], and a reading that lies further from the last one puts it back to every poll.
    /// So a follower that polls at a steady pace, whatever the pace, learns that the daemon exited within a park period and a sixteenth, and one that polled without a pause and then slows down learns it at most [`MOST_POLLS_PER_CLOCK`] polls later than that.
    fn check_daemon(&mut self) {
        if self.gone {
            return;
        }
        self.idle_polls += 1;
        if self.idle_polls < self.clock_stride {
            return;
        }
        self.idle_polls = 0;
        let now = Instant::now();
        let apart = now.saturating_duration_since(self.looked);
        self.looked = now;
        if apart < FAST {
            self.fast_polls = self.fast_polls.saturating_add(1);
            if self.fast_polls >= FAST_POLLS {
                self.clock_stride = (self.clock_stride * 2).min(MOST_POLLS_PER_CLOCK);
            }
        } else {
            self.fast_polls = 0;
            self.clock_stride = 1;
        }
        if now.saturating_duration_since(self.checked) >= PARK {
            self.checked = now;
            self.gone = self.transport.gone();
        }
    }

    fn lapped(&mut self) -> Next<'_, M> {
        self.cursor = self.word(TAIL_AT);
        Next::Lapped {
            resume: self.complete_from(),
        }
    }

    #[cold]
    fn ended_unless_unreadable(&self, ended: Ended) -> Next<'_, M> {
        match self.cursor {
            UNREADABLE => Next::Gone,
            _ => Next::Ended(ended),
        }
    }

    fn fail(&mut self) -> Next<'_, M> {
        self.lose();
        Next::Gone
    }

    fn payload_at(&self, held: &Held, range: &Range<usize>) -> Option<u64> {
        let geometry = &self.geometry;
        let start = range.start as u64;
        let (len, payload) = (u64::from(held.payload.len), &held.payload);
        match payload.is_large() {
            false => {
                let offset = u64::from(payload.offset);
                let inside = offset.checked_add(len)? <= geometry.segment_bytes;
                (inside && len <= LARGEST_INLINE)
                    .then(|| geometry.segment_at(held.slot) + offset + start)
            }
            true => {
                let at = payload.at();
                let end = at.checked_add(len)?;
                let large = geometry.large.as_ref()?;
                let large = (len <= geometry.large_slot).then_some(large)?;
                (at >= large.start && end <= large.end).then_some(at + start)
            }
        }
    }
}
