use {
    super::{large::LargeBuf, region::SegmentHead, segment::Segment},
    bytes::Bytes,
    std::{fmt, mem::offset_of, ops::Range, ptr},
};

pub trait Meta: Copy + Send + Sync + 'static {}

impl<M: Copy + Send + Sync + 'static> Meta for M {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(C, u32)]
pub enum Cause {
    Torn { lane: u32 } = 0,
    Reconnected = 1,
    Dropped { lane: u32, events: u64 } = 2,
    MissedBeforeAttach { lane: u32, events: u64 } = 3,
    PublisherGone = 4,
    Abandoned = 5,
}

impl Cause {
    pub(super) const KINDS: usize = 6;
    pub const NAMES: [&'static str; Self::KINDS] = [
        "torn",
        "reconnected",
        "dropped",
        "missed_before_attach",
        "publisher_gone",
        "abandoned",
    ];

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lost {
    AtMost(u64),
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ended {
    SourceExhausted,
    Shutdown,
}

#[repr(C, align(64))]
pub(crate) struct Record<M> {
    pub(super) horizon: u64,
    pub(super) position: u64,
    pub(super) payload: Payload,
    pub(super) kind: Kind<M>,
}

#[repr(C, u32)]
pub(crate) enum Kind<M> {
    Event(M) = 0,
    Gap { cause: Cause, resume: u64 } = 1,
}

pub(super) const INLINE: u32 = 0;
pub(super) const LARGE: u32 = 1;
pub(super) const NO_LARGE: u32 = 0;

#[derive(Clone, Copy)]
#[repr(C)]
pub(crate) union Word {
    pub(super) at: u64,
    pub(super) owner: *const LargeBuf,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(crate) struct Payload {
    pub(super) tag: u32,
    pub(super) prev: u32,
    pub(super) offset: u32,
    pub(super) len: u32,
    pub(super) word: Word,
}

// SAFETY: the word is plain bytes to everyone but the journal that wrote it, which dereferences it only under the pin protocol
unsafe impl Send for Payload {}
// SAFETY: the word is plain bytes to everyone but the journal that wrote it, which dereferences it only under the pin protocol
unsafe impl Sync for Payload {}

impl Payload {
    pub(super) const NONE: Self = Self::inline(0, 0);

    pub(super) const fn inline(offset: u32, len: u32) -> Self {
        Self {
            tag: INLINE,
            prev: NO_LARGE,
            offset,
            len,
            word: Word { at: 0 },
        }
    }

    pub(super) const fn large(prev: u32, start: u32, len: u32, word: Word) -> Self {
        Self {
            tag: LARGE,
            prev,
            offset: start,
            len,
            word,
        }
    }

    #[inline]
    pub(super) fn is_large(&self) -> bool {
        self.tag == LARGE
    }

    #[inline]
    pub(super) fn at(&self) -> u64 {
        // SAFETY: every bit pattern of the word is a valid integer
        unsafe { self.word.at }
    }
}

pub struct RecordRef<'p, M> {
    pub(super) seq: u64,
    pub(super) record: &'p Record<M>,
    pub(super) segment: &'p Segment,
}

pub enum KindRef<'p, M> {
    Event(EventRef<'p, M>),
    Gap { cause: Cause, resume: u64 },
}

pub struct EventRef<'p, M> {
    pub meta: &'p M,
    pub position: u64,
    pub payload: PayloadRef<'p>,
}

#[derive(Clone, Copy)]
pub enum PayloadRef<'p> {
    Inline(&'p [u8]),
    Large(Large<'p>),
}

#[derive(Clone, Copy)]
pub struct Large<'p> {
    master: &'p Bytes,
    start: u32,
    len: u32,
}

impl<'p> Large<'p> {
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

    #[inline]
    pub fn bytes(&self) -> &'p [u8] {
        &self.master[self.range()]
    }

    #[inline]
    pub fn share(&self) -> Bytes {
        self.master.slice(self.range())
    }

    pub fn slice(&self, range: Range<usize>) -> Bytes {
        let start = self.start as usize;
        assert!(range.end <= self.len as usize, "a slice of the update");
        self.master.slice(start + range.start..start + range.end)
    }

    pub fn slice_ref(&self, part: &[u8]) -> Bytes {
        self.master.slice_ref(part)
    }

    pub fn len(&self) -> usize {
        self.len as usize
    }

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
    pub fn bytes(self) -> &'p [u8] {
        match self {
            Self::Inline(bytes) => bytes,
            Self::Large(large) => large.bytes(),
        }
    }

    pub fn len(&self) -> usize {
        self.bytes().len()
    }

    pub fn is_empty(&self) -> bool {
        self.bytes().is_empty()
    }
}

impl<'p, M> RecordRef<'p, M> {
    pub fn seq(&self) -> u64 {
        self.seq
    }

    pub fn horizon(&self) -> u64 {
        self.record.horizon
    }

    pub fn position(&self) -> u64 {
        self.record.position
    }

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
            // SAFETY: the port that produced this reference holds a validated pin on the segment, and the buffer was held before the record that names it was published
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
    assert!(offset_of!(Payload, prev) == 4);
    assert!(offset_of!(Payload, offset) == 8);
    assert!(offset_of!(Payload, len) == 12);
    assert!(offset_of!(Payload, word) == 16);
    assert!(size_of::<Word>() == size_of::<u64>());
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
    const PREVIOUS: u32 = 3;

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
            Payload::large(PREVIOUS, 7, 9, Word { at: 0x3333 }),
            Kind::Event(EightyBytes([0x4444; 10])),
        );

        assert_eq!(word::<u64>(&record, 0), 0x1111);
        assert_eq!(word::<u64>(&record, 8), 0x2222);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT), 1);
        assert_eq!(word::<u32>(&record, PAYLOAD_AT + 4), PREVIOUS);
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
