use {
    super::{
        frame::{CONTROL_BYTES, LINE, WORD},
        sum::WORDS,
    },
    hydrant::{journal::Plain, racy::atomic_copy_relaxed},
    std::{
        alloc::{self, Layout},
        array, io,
        mem::MaybeUninit,
        ptr::NonNull,
        sync::atomic::{
            AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
};

const LARGEST_PAGE: usize = 64 << 10;
const RING_AT: usize = LARGEST_PAGE;

const _: () = assert!(CONTROL_BYTES <= RING_AT);

pub(super) struct Region {
    at: NonNull<u8>,
    layout: Layout,
    capacity: usize,
}

// SAFETY: the region is owned memory that only the owner and the remote writer touch, and the owner reaches it through `&mut self` or atomics
unsafe impl Send for Region {}

impl Region {
    pub(super) fn zeroed(capacity: usize) -> io::Result<Self> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
        let len = RING_AT.checked_add(capacity).ok_or_else(invalid)?;
        let layout = Layout::from_size_align(len, LARGEST_PAGE).map_err(|_| invalid())?;
        // SAFETY: the layout has a non-zero size, the control line
        let at = NonNull::new(unsafe { alloc::alloc_zeroed(layout) })
            .ok_or_else(|| io::Error::from(io::ErrorKind::OutOfMemory))?;
        Ok(Self {
            at,
            layout,
            capacity,
        })
    }

    pub(super) fn control_at(&self) -> NonNull<u8> {
        self.at
    }

    pub(super) fn ring_at(&self) -> NonNull<u8> {
        // SAFETY: the ring starts on the page after the control line, inside the allocation
        unsafe { self.at.add(RING_AT) }
    }

    pub(super) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(super) fn store_consumed(&self, consumed: u64) {
        self.consumed().store(consumed.to_le(), Release);
    }

    pub(super) fn word(&self, at: usize) -> u64 {
        u64::from_le(self.atomic(at).load(Acquire))
    }

    /// Zeroes the two words of the line at `at` that can hold a seal: its first, where a frame starts, and its last, where one ends.
    pub(super) fn clear(&self, at: usize) {
        self.atomic(at).store(0, Relaxed);
        self.atomic(at + LINE - WORD).store(0, Relaxed);
    }

    /// The eight words of the line at `at` as they are now, which the caller trusts only once a sum over them matches.
    pub(super) fn line(&self, at: usize) -> [u64; WORDS] {
        assert!(at.is_multiple_of(LINE) && at + LINE <= self.capacity);
        // SAFETY: the line is inside the ring, which starts on a page, so each of its words is aligned and mapped; an atomic load is defined whatever the remote writer is doing to the word
        let words = unsafe { &*self.ring_at().add(at).as_ptr().cast::<[AtomicU64; WORDS]>() };
        array::from_fn(|word| u64::from_le(words[word].load(Relaxed)))
    }

    pub(super) fn copy(&self, at: usize, out: &mut [u8]) {
        assert!(at + out.len() <= self.capacity);
        // SAFETY: the range is inside the ring, which only the remote writer, outside this program, writes; `out` is an exclusive borrow of `out.len()` bytes outside the ring
        unsafe {
            atomic_copy_relaxed(
                self.ring_at().add(at).as_ptr(),
                out.as_mut_ptr().cast(),
                out.len(),
            )
        };
    }

    /// The bytes of the ring themselves, for a reader whose caller vouched for the exporter.
    ///
    /// The slice is sound only while nothing writes the range: the reader lends bytes of a frame whose sum it checked and has not released, and whoever built the reader with `Payloads::Lent` promised through `trusting` that the exporter leaves such bytes alone.
    pub(super) fn bytes(&self, at: usize, len: usize) -> &[u8] {
        assert!(at + len <= self.capacity);
        // SAFETY: the range is inside the ring; the reader has not counted it consumed, so by the promise made to `trusting` the remote writer does not write it, and the reader's own clearing needs `&mut` on the reader, which ends this borrow first
        unsafe { std::slice::from_raw_parts(self.ring_at().add(at).as_ptr(), len) }
    }

    pub(super) fn copy_into(&self, at: usize, len: usize, out: &mut Vec<u8>) {
        assert!(at + len <= self.capacity);
        out.clear();
        out.reserve(len);
        // SAFETY: as in `copy`, the cleared vector reserved room for `len` bytes, and the copy initialised that many
        unsafe {
            let spare = out.spare_capacity_mut().as_mut_ptr();
            atomic_copy_relaxed(self.ring_at().add(at).as_ptr(), spare, len);
            out.set_len(len);
        }
    }

    pub(super) fn field(&self, at: usize) -> u64 {
        u64::from_le(self.read(at))
    }

    pub(super) fn half(&self, at: usize) -> u32 {
        u32::from_le(self.read(at))
    }

    pub(super) fn read<T: Plain>(&self, at: usize) -> T {
        assert!(at + size_of::<T>() <= self.capacity);
        let mut value = MaybeUninit::<T>::uninit();
        // SAFETY: the range is inside the ring, which only the remote writer, outside this program, writes; `value` is this function's own and holds `size_of::<T>()` bytes, all of which the copy initialises, and `Plain` makes any bytes a valid `T`
        unsafe {
            atomic_copy_relaxed(
                self.ring_at().add(at).as_ptr(),
                value.as_mut_ptr().cast(),
                size_of::<T>(),
            );
            value.assume_init()
        }
    }

    fn atomic(&self, at: usize) -> &AtomicU64 {
        assert!(at.is_multiple_of(WORD) && at + WORD <= self.capacity);
        // SAFETY: the word is aligned and inside the ring, and an atomic may be shared with a writer outside this program
        unsafe { &*self.ring_at().add(at).as_ptr().cast::<AtomicU64>() }
    }

    fn consumed(&self) -> &AtomicU64 {
        // SAFETY: the control line starts the page-aligned allocation and holds the consumed word
        unsafe { &*self.at.as_ptr().cast::<AtomicU64>() }
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: the pointer came from `alloc_zeroed` with this layout
        unsafe { alloc::dealloc(self.at.as_ptr(), self.layout) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CAPACITY: usize = 1 << 20;

    #[test]
    fn the_ring_starts_on_a_page_of_its_own_after_the_control_line() {
        let region = Region::zeroed(CAPACITY).unwrap();
        let control = region.control_at().as_ptr() as usize;
        let ring = region.ring_at().as_ptr() as usize;

        assert!(control.is_multiple_of(LARGEST_PAGE) && ring.is_multiple_of(LARGEST_PAGE));
        assert!(ring >= control + CONTROL_BYTES);
    }
}
