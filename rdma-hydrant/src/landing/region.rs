use {
    super::frame::{CONTROL_BYTES, WORD},
    hydrant::journal::Plain,
    std::{
        alloc::{self, Layout},
        io,
        ptr::{self, NonNull},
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

    pub(super) fn clear(&self, at: usize) {
        self.atomic(at).store(0, Relaxed);
    }

    pub(super) fn copy(&self, at: usize, out: &mut [u8]) {
        assert!(at + out.len() <= self.capacity);
        // SAFETY: the range is inside the ring, both seals of its frame matched, and the writer does not touch it before the consumed count passes it
        unsafe {
            ptr::copy_nonoverlapping(self.ring_at().add(at).as_ptr(), out.as_mut_ptr(), out.len())
        };
    }

    pub(super) fn bytes(&self, at: usize, len: usize) -> &[u8] {
        assert!(at + len <= self.capacity);
        // SAFETY: the range is inside the ring and sealed, and the reader lends it only when its caller asserted the exporter never writes over bytes the reader has not consumed, which `next`, needing `&mut self`, is the first to release
        unsafe { std::slice::from_raw_parts(self.ring_at().add(at).as_ptr(), len) }
    }

    pub(super) fn copy_into(&self, at: usize, len: usize, out: &mut Vec<u8>) {
        assert!(at + len <= self.capacity);
        out.clear();
        out.reserve(len);
        // SAFETY: as in `copy`, and the vector reserved room for `len` bytes
        unsafe {
            ptr::copy_nonoverlapping(self.ring_at().add(at).as_ptr(), out.as_mut_ptr(), len);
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
        // SAFETY: the range is inside the ring and sealed, and `Plain` makes any bytes a valid `T`
        unsafe { ptr::read_unaligned(self.ring_at().add(at).as_ptr().cast::<T>()) }
    }

    fn atomic(&self, at: usize) -> &AtomicU64 {
        assert!(at.is_multiple_of(WORD) && at + WORD <= self.capacity);
        // SAFETY: the word is aligned and inside the ring, and the remote writer only ever writes it whole or not yet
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
