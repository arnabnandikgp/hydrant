use super::{DRAFT_SLACK, INLINE_RESERVATION_MAX, large::LargeBuf};

pub(super) const LARGEST_ROOM: usize = u32::MAX as usize - DRAFT_SLACK;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Room {
    pub prefix: usize,
    pub data: usize,
    pub suffix: usize,
}

impl Room {
    /// It saturates, and `Writer::draft` refuses a total no record can name.
    pub fn total(&self) -> usize {
        self.prefix
            .saturating_add(self.data)
            .saturating_add(self.suffix)
    }

    pub fn is_large(&self) -> bool {
        self.total() > INLINE_RESERVATION_MAX
    }
}

pub(super) enum Home {
    Arena { slot: u32, start: u32, epoch: u64 },
    Large(LargeBuf),
}

#[derive(Clone, Copy, Default)]
pub(super) struct Marks {
    pub(super) prefix_len: u32,
    pub(super) suffix_len: u32,
}

#[must_use = "a draft holds journal memory until it is committed or discarded"]
pub struct Draft {
    pub(super) journal: u64,
    pub(super) home: Home,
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

    #[inline]
    pub fn data(&self) -> &[u8] {
        &self.region[self.prefix_room..self.prefix_room + self.data_len]
    }

    #[inline]
    pub fn put_prefix(&mut self, prefix: &[u8]) {
        let start = self.prefix_room - prefix.len();
        self.region[start..self.prefix_room].copy_from_slice(prefix);
        self.marks.prefix_len = prefix.len() as u32;
    }

    #[inline]
    pub fn put_suffix(&mut self, suffix: &[u8]) {
        let start = self.prefix_room + self.data_len;
        self.region[start..start + suffix.len()].copy_from_slice(suffix);
        self.marks.suffix_len = suffix.len() as u32;
    }
}

#[must_use = "a sealed update holds journal memory until it is committed"]
pub struct Sealed<M> {
    pub(super) draft: Draft,
    pub(super) meta: M,
    pub(super) position: u64,
}

impl<M> Sealed<M> {
    pub fn new(draft: Draft, meta: M, position: u64) -> Self {
        Self {
            draft,
            meta,
            position,
        }
    }

    pub fn meta(&self) -> &M {
        &self.meta
    }

    pub fn into_draft(self) -> Draft {
        self.draft
    }

    pub fn position(&self) -> u64 {
        self.position
    }
}
