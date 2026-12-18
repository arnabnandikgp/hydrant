use super::{DRAFT_SLACK, INLINE_RESERVATION_MAX, large::LargeBuf};

pub(super) const LARGEST_ROOM: usize = u32::MAX as usize - DRAFT_SLACK;

/// The bytes a draft reserves: room for a prefix, the data, and room for a suffix, stored contiguously in that order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room {
    /// The most bytes put before the data.
    pub prefix: usize,
    /// The most bytes of data.
    pub data: usize,
    /// The most bytes put after the data.
    pub suffix: usize,
}

impl Room {
    /// It saturates, and `Writer::draft` refuses a total no record can name.
    pub fn total(&self) -> usize {
        self.prefix
            .saturating_add(self.data)
            .saturating_add(self.suffix)
    }

    /// Whether the total is above the inline reservation of 16 KiB. Such a draft takes a buffer of its own, and a smaller one a place in the open segment.
    pub fn is_large(&self) -> bool {
        self.total() > INLINE_RESERVATION_MAX
    }
}

/// Where a draft lies in a segment: the slot of the segment, the offset of the reservation and the epoch of the slot's drafts when it was taken.
#[derive(Clone, Copy)]
pub(super) struct Arena {
    pub(super) slot: u32,
    pub(super) start: u32,
    pub(super) epoch: u64,
}

impl Arena {
    pub(super) const NONE: Self = Self {
        slot: 0,
        start: 0,
        epoch: 0,
    };
}

#[derive(Clone, Copy, Default)]
pub(super) struct Marks {
    pub(super) prefix_len: u32,
    pub(super) suffix_len: u32,
}

/// Journal memory reserved for one update while it is written: made by [`Writer::draft`](super::Writer::draft), filled with [`Writer::write`](super::Writer::write), then committed inside a [`Sealed`] or handed back with [`Writer::discard`](super::Writer::discard).
///
/// It can only go back to the writer that made it. Any other writer panics on it.
#[must_use = "a draft holds journal memory until it is committed or discarded"]
pub struct Draft {
    pub(super) journal: u64,
    /// Where the draft lies in a segment, and unused by a draft that has a buffer of its own.
    pub(super) arena: Arena,
    /// The buffer of a draft above the inline reservation. It is boxed so that a draft is a few plain words, which the compiler keeps in registers from the reservation to the commit:
    /// with the buffer inline a draft is copied through memory at every move, and the fields read back out of each copy wait for the stores of the payload before them, which was measured at 9 ns of what a spinning reader waits for a 1,100-byte message.
    /// The writer takes the box back when the draft is committed or discarded and gives it to the next such draft.
    pub(super) large: Option<Box<LargeBuf>>,
    pub(super) prefix_room: u32,
    pub(super) bound: u32,
    pub(super) filled: u32,
    pub(super) marks: Marks,
}

impl Draft {
    pub(super) fn wire_start(&self) -> usize {
        (self.prefix_room - self.marks.prefix_len) as usize
    }

    pub(super) fn wire_len(&self) -> usize {
        (self.marks.prefix_len + self.filled + self.marks.suffix_len) as usize
    }
}

/// The data of a draft and the room around it, lent by [`Writer::frame`](super::Writer::frame) to put a prefix and a suffix against the data.
pub struct FrameMut<'w> {
    region: &'w mut [u8],
    marks: &'w mut Marks,
    prefix_room: usize,
    data_len: usize,
}

impl<'w> FrameMut<'w> {
    pub(super) fn new(
        region: &'w mut [u8],
        marks: &'w mut Marks,
        prefix_room: usize,
        data_len: usize,
    ) -> Self {
        Self {
            region,
            marks,
            prefix_room,
            data_len,
        }
    }

    /// The data written to the draft so far.
    #[inline]
    pub fn data(&self) -> &[u8] {
        &self.region[self.prefix_room..self.prefix_room + self.data_len]
    }

    /// Writes `prefix` so that it ends where the data starts, in place of any prefix put before.
    ///
    /// # Panics
    ///
    /// When `prefix` is longer than the prefix room of the draft.
    #[inline]
    pub fn put_prefix(&mut self, prefix: &[u8]) {
        let start = self.prefix_room - prefix.len();
        self.region[start..self.prefix_room].copy_from_slice(prefix);
        self.marks.prefix_len = prefix.len() as u32;
    }

    /// Writes `suffix` where the data ends, in place of any suffix put before.
    ///
    /// # Panics
    ///
    /// When `suffix` is longer than what the draft has left after its data.
    #[inline]
    pub fn put_suffix(&mut self, suffix: &[u8]) {
        let start = self.prefix_room + self.data_len;
        self.region[start..start + suffix.len()].copy_from_slice(suffix);
        self.marks.suffix_len = suffix.len() as u32;
    }
}

/// A complete draft with the metadata and the position of its event, ready for [`Writer::commit`](super::Writer::commit).
#[must_use = "a sealed update holds journal memory until it is committed"]
pub struct Sealed<M> {
    pub(super) draft: Draft,
    pub(super) meta: M,
    pub(super) position: u64,
}

impl<M> Sealed<M> {
    /// Seals `draft` as the event with this metadata at this position.
    pub fn new(draft: Draft, meta: M, position: u64) -> Self {
        Self {
            draft,
            meta,
            position,
        }
    }

    /// The metadata the event is committed with.
    pub fn meta(&self) -> &M {
        &self.meta
    }

    /// The draft, taken back to discard it.
    pub fn into_draft(self) -> Draft {
        self.draft
    }

    /// The position the event is committed at.
    pub fn position(&self) -> u64 {
        self.position
    }
}
