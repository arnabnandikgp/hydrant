use {
    super::{
        large::Seats,
        record::{Large, Payload, Record},
        region::SegmentHead,
    },
    bytes::Bytes,
    crossbeam_utils::CachePadded,
    std::{
        ops::Range,
        ptr::NonNull,
        slice,
        sync::atomic::{
            AtomicU32,
            Ordering::{Release, SeqCst},
        },
    },
};

const CACHE_LINE: usize = 64;

/// Asks the processor for the cache line at `line`, which is about to be written.
/// It is a hint: nothing is read or written, and no address faults.
///
/// The line is asked for as for a read, which is also what `_mm_prefetch` with the hint for a write is compiled to for a target without `prfchw`. Asking for it as for a write, with `prefetchw`, was measured and is slower:
/// on a Ryzen 9 9950X, with 1,100-byte payloads at 8,300 a second, it added 16 ns to what one spinning reader waits for a message and 64 ns to what eight wait, and as much to the writer's own time.
#[cfg(all(target_arch = "x86_64", not(miri)))]
#[inline(always)]
fn expect_write(line: *const u8) {
    // SAFETY: a prefetch faults on no address and changes no memory
    unsafe { std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(line.cast()) };
}

/// Only x86_64 has the hint written for it: elsewhere, and under Miri, the lines are fetched when they are written.
#[cfg(not(all(target_arch = "x86_64", not(miri))))]
#[inline(always)]
fn expect_write(_line: *const u8) {}

/// Asks the processor for the cache line at `line`, which is about to be read.
/// It is a hint: nothing is read or written, and no address faults.
#[cfg(all(target_arch = "x86_64", not(miri)))]
#[inline(always)]
fn expect_read(line: *const u8) {
    // SAFETY: a prefetch faults on no address and changes no memory
    unsafe { std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(line.cast()) };
}

/// Only x86_64 has the hint written for it: elsewhere, and under Miri, the lines are fetched when they are read.
#[cfg(not(all(target_arch = "x86_64", not(miri))))]
#[inline(always)]
fn expect_read(_line: *const u8) {}

/// The most of a payload a reader asks for ahead of the record that names it: 64 lines.
pub(super) const GUESS_BYTES: usize = 4096;

/// Asks the processor for the cache lines of `len` bytes from `start`, at most [`GUESS_BYTES`] of them.
/// The addresses are formed without a claim that they lie in any mapping, so any range is harmless.
#[inline(always)]
pub(super) fn expect_reads(start: *const u8, len: usize) {
    let first = start.addr() & !(CACHE_LINE - 1);
    let end = start.addr().wrapping_add(len.min(GUESS_BYTES));
    let mut line = first;
    while line < end {
        expect_read(start.wrapping_add(line.wrapping_sub(start.addr())));
        line += CACHE_LINE;
    }
}

pub(super) const EVICTED: u64 = u64::MAX;
pub(super) const OPEN: u32 = u32::MAX;

#[repr(C)]
pub(crate) struct Segment {
    readers: CachePadded<AtomicU32>,
    base: NonNull<u8>,
    len: usize,
    seats: Seats,
}

// SAFETY: all shared mutation of a segment is atomic or follows the single-writer and pin protocol
unsafe impl Send for Segment {}
// SAFETY: all shared mutation of a segment is atomic or follows the single-writer and pin protocol
unsafe impl Sync for Segment {}

impl Segment {
    pub(crate) fn new(base: NonNull<u8>, len: usize, seats: Seats) -> Self {
        Self {
            readers: CachePadded::new(AtomicU32::new(0)),
            base,
            len,
            seats,
        }
    }

    #[inline]
    pub(super) fn records(&self) -> NonNull<u8> {
        self.base
    }

    #[inline]
    pub(super) fn pin(&self, head: &SegmentHead, number: u64) -> bool {
        self.readers.fetch_add(1, SeqCst);
        if head.holds(number) {
            return true;
        }
        self.unpin();
        false
    }

    #[inline]
    pub(super) fn unpin(&self) {
        self.readers.fetch_sub(1, Release);
    }

    #[inline]
    pub(super) fn is_unpinned(&self) -> bool {
        self.readers.load(SeqCst) == 0
    }

    pub(super) unsafe fn write<M>(&self, index: usize, record: Record<M>) {
        // SAFETY: only the pump writes, and only to slots at or above head, which no reader dereferences
        unsafe { self.slot::<M>(index).write(record) };
    }

    pub(super) unsafe fn record<M>(&self, index: usize) -> &Record<M> {
        // SAFETY: the pin excludes recycling, and the record was fully written before the Release store of head
        unsafe { &*self.slot::<M>(index) }
    }

    #[inline]
    pub(super) unsafe fn inline(&self, offset: usize, len: usize) -> &[u8] {
        // SAFETY: the pin excludes recycling, and the range belongs to a committed record, which is never written again
        unsafe { slice::from_raw_parts(self.at(offset), len) }
    }

    /// Asks the processor for the cache lines of `range`, which the pump is about to write and last wrote a whole journal ago.
    /// The addresses are formed without a claim that they lie in the segment, so any range is harmless.
    #[inline]
    pub(super) fn expect_writes(&self, range: Range<usize>) {
        for line in range.step_by(CACHE_LINE) {
            expect_write(self.base.as_ptr().wrapping_add(line));
        }
    }

    #[expect(
        clippy::mut_from_ref,
        reason = "the unsafe contract makes the open draft the only alias of the range"
    )]
    #[inline]
    pub(super) unsafe fn arena_mut(&self, offset: usize, len: usize) -> &mut [u8] {
        // SAFETY: the range is an open draft of the pump: no committed record or other draft overlaps it and the segment is not recycled while the draft is open
        unsafe { slice::from_raw_parts_mut(self.at(offset), len) }
    }

    pub(super) unsafe fn hold(&self, handle: u32, master: Bytes) {
        // SAFETY: the caller is the pump, and the record that will name `handle` is not written yet, so the seat is empty and unread
        unsafe { self.seats.hold(handle, master) };
    }

    #[inline]
    pub(super) unsafe fn large(&self, payload: &Payload) -> Large<'_> {
        // SAFETY: the caller's pin excludes `release_large`, so a seat of this segment that is held stays held, and the handle is only an index that is checked against the seats
        let master = unsafe { self.seats.master(payload.handle) }
            .expect("a large record names a buffer its segment holds");
        Large::within(master, payload.offset, payload.len)
    }

    #[cfg(test)]
    pub(super) unsafe fn held(&self, handle: u32) -> Option<&Bytes> {
        // SAFETY: the caller reads while nothing releases the seats of this segment
        unsafe { self.seats.master(handle) }
    }

    pub(super) unsafe fn release_large(&self) {
        // SAFETY: no reader can reach the records of a segment that is evicted and unpinned, or of a journal being dropped
        unsafe { self.seats.release() };
    }

    fn at(&self, offset: usize) -> *mut u8 {
        debug_assert!(offset <= self.len);
        // SAFETY: `offset` stays inside the segment's slot of the region
        unsafe { self.base.as_ptr().add(offset) }
    }

    fn slot<M>(&self, index: usize) -> *mut Record<M> {
        self.at(index * size_of::<Record<M>>()).cast()
    }
}
