use {
    super::{region::SegmentHead, segment::Segment},
    bytes::Bytes,
    std::{fmt, mem::offset_of, ops::Range, ptr},
};

/// The metadata stored in every event record. Every type that is `Copy + Send + Sync + 'static` is one.
pub trait Meta: Copy + Send + Sync + 'static {}

impl<M: Copy + Send + Sync + 'static> Meta for M {}

/// Why events are missing where a gap record stands.
///
/// Followers in other processes read it out of shared memory, so its layout and its tags are part of the journal's format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C, u32)]
pub enum Cause {
    /// An update could not be assembled from its cells: a cell did not decode, the cells were not those of one update in order, or the journal had no room for it. How many events that was is not known.
    Torn {
        /// The lane of the ring the cells came from.
        lane: u32,
    } = 0,
    /// The publisher created its stream anew and the reader attached to the new queue. What the old queue still held is lost. The records that follow form a new generation, whose positions may start over.
    Reconnected = 1,
    /// The ring refused publishes of one lane, because it was full or the update was too long, between two events the reader read from that lane.
    Dropped {
        /// The lane of the ring.
        lane: u32,
        /// How many publishes were refused.
        events: u64,
    } = 2,
    /// A lane published events this reader never read: before the reader attached, or between the queue it read and the one that replaced it.
    MissedBeforeAttach {
        /// The lane of the ring.
        lane: u32,
        /// How many publishes were missed.
        events: u64,
    } = 3,
    /// The process that published has exited. What it had not published is unknown.
    PublisherGone = 4,
    /// An update was lost after the publisher sent it: a draft was committed after the journal had evicted the segment it was written in, or a reader found an event in the journal whose payload it could not read.
    Abandoned = 5,
}

impl Cause {
    pub(super) const KINDS: usize = 6;
    /// A name for each cause, at its [`index`](Self::index), for metric labels.
    pub const NAMES: [&'static str; Self::KINDS] = [
        "torn",
        "reconnected",
        "dropped",
        "missed_before_attach",
        "publisher_gone",
        "abandoned",
    ];

    /// The index of the cause in [`NAMES`](Self::NAMES) and in the counters by cause, below 6.
    pub fn index(self) -> usize {
        match self {
            Self::Torn { .. } => 0,
            Self::Reconnected => 1,
            Self::Dropped { .. } => 2,
            Self::MissedBeforeAttach { .. } => 3,
            Self::PublisherGone => 4,
            Self::Abandoned => 5,
        }
    }

    pub(super) fn starts_a_generation(self) -> bool {
        matches!(self, Self::Reconnected)
    }

    pub(super) fn events(self) -> u64 {
        match self {
            Self::Dropped { events, .. } | Self::MissedBeforeAttach { events, .. } => events,
            Self::Reconnected | Self::Torn { .. } | Self::PublisherGone | Self::Abandoned => 0,
        }
    }
}

/// What is known of the positions of the events lost at a gap, as [`Writer::gap`](super::Writer::gap) is told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lost {
    /// Every event lost had a position at most this.
    AtMost(u64),
    /// Nothing bounds them yet. The next event appended does: what was lost lies at or below the horizon it leaves.
    Unknown,
}

/// Why a journal was closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    /// Its source ended.
    SourceExhausted,
    /// A shutdown was requested, or its writer was dropped.
    Shutdown,
}

#[repr(C, align(64))]
pub(crate) struct Record<M> {
    pub(super) horizon: u64,
    pub(super) position: u64,
    pub(super) payload: Payload,
    pub(super) kind: Kind<M>,
}

impl<M> Record<M> {
    /// The bytes of a record an event fills: a gap's cause and resume may reach further.
    pub(super) const EVENT_BYTES: usize = {
        let event = std::mem::offset_of!(Self, kind) + size_of::<u64>() + size_of::<M>();
        if event < size_of::<Self>() {
            event
        } else {
            size_of::<Self>()
        }
    };
}

#[repr(C, u32)]
pub(crate) enum Kind<M> {
    Event(M) = 0,
    Gap { cause: Cause, resume: u64 } = 1,
}

pub(super) const INLINE: u32 = 0;
pub(super) const LARGE: u32 = 1;

#[derive(Clone, Copy)]
#[repr(C)]
pub(crate) struct Payload {
    pub(super) tag: u32,
    pub(super) handle: u32,
    pub(super) offset: u32,
    pub(super) len: u32,
    pub(super) at: u64,
}

impl Payload {
    pub(super) const NONE: Self = Self::inline(0, 0);

    pub(super) const fn inline(offset: u32, len: u32) -> Self {
        Self {
            tag: INLINE,
            handle: 0,
            offset,
            len,
            at: 0,
        }
    }

    pub(super) const fn large(handle: u32, start: u32, len: u32, at: u64) -> Self {
        Self {
            tag: LARGE,
            handle,
            offset: start,
            len,
            at,
        }
    }

    #[inline]
    pub(super) fn is_large(&self) -> bool {
        self.tag == LARGE
    }

    #[inline]
    pub(super) fn at(&self) -> u64 {
        self.at
    }
}

/// One record, read in place through a [`Port`](super::Port) and borrowed from it: the port keeps the record's segment pinned until it reads elsewhere.
pub struct RecordRef<'p, M> {
    pub(super) seq: u64,
    pub(super) record: &'p Record<M>,
    pub(super) segment: &'p Segment,
}

/// What a record is.
pub enum KindRef<'p, M> {
    /// An event.
    Event(EventRef<'p, M>),
    /// A gap: events are missing between the records around it.
    Gap {
        /// Why they are missing.
        cause: Cause,
        /// The position a replay goes on from: one past the horizon at the gap, or one past the bound the publisher gave for the loss when that is higher.
        resume: u64,
    },
}

/// An event record: its metadata, its position and its payload, borrowed from the port that read it.
pub struct EventRef<'p, M> {
    /// The metadata the event was committed with.
    pub meta: &'p M,
    /// The position the event was committed at.
    pub position: u64,
    /// The payload, as stored: prefix, data and suffix.
    pub payload: PayloadRef<'p>,
}

/// The payload of an event, in one of the two places a journal keeps payloads.
#[derive(Clone, Copy)]
pub enum PayloadRef<'p> {
    /// Bytes in the record's segment, for a payload of at most 16 KiB.
    Inline(&'p [u8]),
    /// A buffer of its own, for a longer payload.
    Large(Large<'p>),
}

/// A payload kept in a reference-counted buffer, which can be held past the borrow of the record without a copy.
#[derive(Clone, Copy)]
pub struct Large<'p> {
    master: &'p Bytes,
    start: u32,
    len: u32,
}

impl<'p> Large<'p> {
    /// The whole of `bytes` as a large payload, for a caller that hands on events that did not come out of a journal. `bytes` must be shorter than 4 GiB.
    pub fn whole(bytes: &'p Bytes) -> Self {
        Self {
            master: bytes,
            start: 0,
            len: bytes.len() as u32,
        }
    }

    pub(super) fn within(master: &'p Bytes, start: u32, len: u32) -> Self {
        Self { master, start, len }
    }

    fn range(&self) -> Range<usize> {
        self.start as usize..(self.start + self.len) as usize
    }

    /// The payload.
    #[inline]
    pub fn bytes(&self) -> &'p [u8] {
        &self.master[self.range()]
    }

    /// The payload as [`Bytes`] that share the buffer. The buffer is not given back to the journal while a share is alive, eviction or not, so drop it once it is sent.
    #[inline]
    pub fn share(&self) -> Bytes {
        self.master.slice(self.range())
    }

    /// A range of the payload as [`Bytes`] that share the buffer, as [`share`](Self::share) does.
    ///
    /// # Panics
    ///
    /// When the range ends past the payload or starts after it ends.
    pub fn slice(&self, range: Range<usize>) -> Bytes {
        let start = self.start as usize;
        assert!(range.end <= self.len as usize, "a slice of the update");
        self.master.slice(start + range.start..start + range.end)
    }

    /// The slice `part`, which must be borrowed from this payload, as [`Bytes`] that share the buffer.
    ///
    /// # Panics
    ///
    /// When `part` does not lie inside the buffer.
    pub fn slice_ref(&self, part: &[u8]) -> Bytes {
        self.master.slice_ref(part)
    }

    /// The length of the payload in bytes.
    pub fn len(&self) -> usize {
        self.len as usize
    }

    /// Whether the payload has no bytes.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl<M> Clone for EventRef<'_, M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<M> Copy for EventRef<'_, M> {}

impl<'p> PayloadRef<'p> {
    /// The payload.
    #[inline]
    pub fn bytes(self) -> &'p [u8] {
        match self {
            Self::Inline(bytes) => bytes,
            Self::Large(large) => large.bytes(),
        }
    }

    /// The length of the payload in bytes.
    #[inline]
    pub fn len(&self) -> usize {
        self.bytes().len()
    }

    /// Whether the payload has no bytes.
    pub fn is_empty(&self) -> bool {
        self.bytes().is_empty()
    }
}

impl<'p, M> RecordRef<'p, M> {
    /// The sequence of the record in the journal.
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// The highest position of the events appended up to this record, itself included, since the last reconnect of the publisher.
    pub fn horizon(&self) -> u64 {
        self.record.horizon
    }

    /// The position of an event, and 0 for a gap.
    pub fn position(&self) -> u64 {
        self.record.position
    }

    /// The record as an event or a gap.
    pub fn kind(&self) -> KindRef<'p, M> {
        match &self.record.kind {
            Kind::Event(meta) => KindRef::Event(EventRef {
                meta,
                position: self.record.position,
                payload: self.payload(),
            }),
            Kind::Gap { cause, resume } => KindRef::Gap {
                cause: *cause,
                resume: *resume,
            },
        }
    }

    fn payload(&self) -> PayloadRef<'p> {
        let payload = &self.record.payload;
        match payload.is_large() {
            // SAFETY: the port that produced this reference holds a validated pin on the segment
            true => PayloadRef::Large(unsafe { self.segment.large(payload) }),
            // SAFETY: the port that produced this reference holds a validated pin on the segment, and the range belongs to a committed record
            false => PayloadRef::Inline(unsafe {
                self.segment
                    .inline(payload.offset as usize, payload.len as usize)
            }),
        }
    }
}

impl<M> fmt::Debug for RecordRef<'_, M> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("RecordRef")
            .field("seq", &self.seq)
            .field("horizon", &self.record.horizon)
            .finish_non_exhaustive()
    }
}

macro_rules! offset_in {
    ($value:expr, $pattern:pat, $field:ident) => {{
        let value = $value;
        let $pattern = &value else {
            panic!("the value is not the variant the offset is asked of")
        };
        // SAFETY: the field borrows from `value`, so both pointers lie in one allocation
        unsafe {
            ptr::from_ref($field)
                .cast::<u8>()
                .offset_from(ptr::from_ref(&value).cast::<u8>()) as usize
        }
    }};
}

#[derive(Clone, Copy)]
#[repr(C)]
struct EightyBytes([u64; 10]);

const _: () = {
    assert!(size_of::<Cause>() == 24 && align_of::<Cause>() == 8);
    assert!(offset_in!(Cause::Torn { lane: 0 }, Cause::Torn { lane }, lane) == 8);
    assert!(
        offset_in!(
            Cause::Dropped { lane: 0, events: 0 },
            Cause::Dropped { lane, .. },
            lane
        ) == 8
    );
    assert!(
        offset_in!(
            Cause::Dropped { lane: 0, events: 0 },
            Cause::Dropped { events, .. },
            events
        ) == 16
    );
    assert!(
        offset_in!(
            Cause::MissedBeforeAttach { lane: 0, events: 0 },
            Cause::MissedBeforeAttach { lane, .. },
            lane
        ) == 8
    );
    assert!(
        offset_in!(
            Cause::MissedBeforeAttach { lane: 0, events: 0 },
            Cause::MissedBeforeAttach { events, .. },
            events
        ) == 16
    );
    assert!(size_of::<Kind<EightyBytes>>() == 88 && align_of::<Kind<EightyBytes>>() == 8);
    assert!(offset_in!(Kind::Event(EightyBytes([0; 10])), Kind::Event(meta), meta) == 8);
    assert!(
        offset_in!(
            Kind::<EightyBytes>::Gap {
                cause: Cause::Abandoned,
                resume: 0
            },
            Kind::Gap { cause, .. },
            cause
        ) == 8
    );
    assert!(
        offset_in!(
            Kind::<EightyBytes>::Gap {
                cause: Cause::Abandoned,
                resume: 0
            },
            Kind::Gap { resume, .. },
            resume
        ) == 32
    );

    assert!(size_of::<Payload>() == 24 && align_of::<Payload>() == 8);
    assert!(offset_of!(Payload, tag) == 0);
    assert!(offset_of!(Payload, handle) == 4);
    assert!(offset_of!(Payload, offset) == 8);
    assert!(offset_of!(Payload, len) == 12);
    assert!(offset_of!(Payload, at) == 16);
    assert!(size_of::<Record<EightyBytes>>() == 128 && align_of::<Record<EightyBytes>>() == 64);
    assert!(offset_of!(Record<EightyBytes>, horizon) == 0);
    assert!(offset_of!(Record<EightyBytes>, position) == 8);
    assert!(offset_of!(Record<EightyBytes>, payload) == 16);
    assert!(offset_of!(Record<EightyBytes>, kind) == 40);
    assert!(size_of::<SegmentHead>() == 64 && align_of::<SegmentHead>() == 64);
    assert!(offset_of!(SegmentHead, number) == 0);
    assert!(offset_of!(SegmentHead, sealed) == 8);
};

#[cfg(test)]
mod tests {
    use super::*;

    const PAYLOAD_AT: usize = 16;
    const KIND_AT: usize = 40;
    const META_AT: usize = 48;
    const HANDLE: u32 = 3;

    fn word<T: Copy>(record: &Record<EightyBytes>, offset: usize) -> T {
        // SAFETY: the offset names an initialised field of `record`, as the test arranged
        unsafe {
            ptr::from_ref(record)
                .cast::<u8>()
                .add(offset)
                .cast::<T>()
                .read_unaligned()
        }
    }

    fn record(payload: Payload, kind: Kind<EightyBytes>) -> Record<EightyBytes> {
        Record {
            horizon: 0x1111,
            position: 0x2222,
            payload,
            kind,
        }
    }

    #[test]
    fn a_large_event_stores_every_field_at_the_documented_byte() {
        let record = record(
            Payload::large(HANDLE, 7, 9, 0x3333),
            Kind::Event(EightyBytes([0x4444; 10])),
        );

        assert_eq!(word::<u64>(&record, 0), 0x1111);
        assert_eq!(word::<u64>(&record, 8), 0x2222);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT), 1);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT + 4), HANDLE);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT + 8), 7);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT + 12), 9);
        assert_eq!(word::<u64>(&record, PAYLOAD_AT + 16), 0x3333);
        assert_eq!(word::<u32>(&record, KIND_AT), 0);
        assert_eq!(word::<u64>(&record, META_AT), 0x4444);
        assert_eq!(word::<u64>(&record, META_AT + 72), 0x4444);
    }

    #[test]
    fn an_inline_gap_stores_every_field_at_the_documented_byte() {
        let record = record(
            Payload::inline(5, 6),
            Kind::Gap {
                cause: Cause::Dropped {
                    lane: 3,
                    events: 0x5555,
                },
                resume: 0x6666,
            },
        );

        assert_eq!(word::<u32>(&record, PAYLOAD_AT), 0);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT + 4), 0);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT + 8), 5);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT + 12), 6);
        assert_eq!(word::<u32>(&record, KIND_AT), 1);
        assert_eq!(word::<u32>(&record, META_AT), 2);
        assert_eq!(word::<u32>(&record, META_AT + 8), 3);
        assert_eq!(word::<u64>(&record, META_AT + 16), 0x5555);
        assert_eq!(word::<u64>(&record, META_AT + 24), 0x6666);
    }

    #[test]
    fn every_cause_has_its_documented_tag_and_matches_its_index() {
        let causes = [
            Cause::Torn { lane: 0 },
            Cause::Reconnected,
            Cause::Dropped { lane: 0, events: 0 },
            Cause::MissedBeforeAttach { lane: 0, events: 0 },
            Cause::PublisherGone,
            Cause::Abandoned,
        ];
        for cause in causes {
            // SAFETY: the tag is the first four bytes of a `repr(C, u32)` enum, and the enum is initialised
            let tag = unsafe { ptr::from_ref(&cause).cast::<u32>().read() };
            assert_eq!(tag as usize, cause.index());
        }
    }
}
