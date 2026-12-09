use {
    super::{
        large::{LargeBuf, Returns, Seats},
        record::{Large, NO_LARGE, Payload, Record, Word},
        region::SegmentHead,
    },
    crossbeam_utils::CachePadded,
    std::{
        ptr::{self, NonNull},
        slice,
        sync::{
            Arc,
            atomic::{
                AtomicPtr, AtomicU32,
                Ordering::{Acquire, Release, SeqCst},
            },
        },
    },
};

pub(super) const EVICTED: u64 = u64::MAX;
pub(super) const OPEN: u32 = u32::MAX;

#[repr(C)]
pub(crate) struct Segment {
    readers: CachePadded<AtomicU32>,
    base: NonNull<u8>,
    len: usize,
    seats: Option<Seats>,
}

// SAFETY: all shared mutation of a segment is atomic or follows the single-writer and pin protocol
unsafe impl Send for Segment {}
// SAFETY: all shared mutation of a segment is atomic or follows the single-writer and pin protocol
unsafe impl Sync for Segment {}

impl Segment {
    pub(crate) fn new(base: NonNull<u8>, len: usize, seats: Option<Seats>) -> Self {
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

    #[expect(
        clippy::mut_from_ref,
        reason = "the unsafe contract makes the open draft the only alias of the range"
    )]
    #[inline]
    pub(super) unsafe fn arena_mut(&self, offset: usize, len: usize) -> &mut [u8] {
        // SAFETY: the range is an open draft of the pump: no committed record or other draft overlaps it and the segment is not recycled while the draft is open
        unsafe { slice::from_raw_parts_mut(self.at(offset), len) }
    }

    pub(super) fn name(&self, owner: NonNull<LargeBuf>, wire_at: Option<u64>, start: u32) -> Word {
        match (&self.seats, wire_at) {
            (Some(seats), Some(at)) => {
                let slot_at = at - u64::from(start);
                seats.of(slot_at as usize).store(owner.as_ptr(), Release);
                Word { at }
            }
            _ => Word {
                owner: owner.as_ptr(),
            },
        }
    }

    fn seat_of(&self, payload: &Payload) -> Option<&AtomicPtr<LargeBuf>> {
        let seats = self.seats.as_ref()?;
        Some(seats.of((payload.at() - u64::from(payload.offset)) as usize))
    }

    #[inline]
    unsafe fn owner_of(&self, payload: &Payload) -> *const LargeBuf {
        match self.seat_of(payload) {
            Some(seat) => seat.load(Acquire),
            // SAFETY: a journal without seats wrote the address of the owner into the word of every large record
            None => unsafe { payload.word.owner },
        }
    }

    #[inline]
    pub(super) unsafe fn large(&self, payload: &Payload) -> Large<'_> {
        // SAFETY: the pin excludes `release`, and the buffer was held before the Release store of head that published the record naming it
        let master = unsafe { LargeBuf::master(self.owner_of(payload)) };
        Large::within(master, payload.offset, payload.len)
    }

    unsafe fn release(&self, payload: &Payload, home: &Arc<Returns>) {
        // SAFETY: the caller owns the record, which names a buffer the journal still holds
        let owner = unsafe { self.owner_of(payload) };
        if let Some(seat) = self.seat_of(payload) {
            seat.store(ptr::null_mut(), Release);
        }
        // SAFETY: no reader can reach the records of a segment that is evicted and unpinned, or of a journal being dropped
        unsafe { LargeBuf::release(owner, home) };
    }

    pub(super) unsafe fn release_chain<M>(&self, last: u32, home: &Arc<Returns>) {
        let mut next = last;
        while next != NO_LARGE {
            // SAFETY: the chain links committed large records of this segment, which the caller owns
            let payload = unsafe { self.record::<M>(next as usize - 1) }.payload;
            // SAFETY: each large record is on the chain once, so its buffer is released once
            unsafe { self.release(&payload, home) };
            next = payload.prev;
        }
    }

    pub(super) unsafe fn release_committed<M>(&self, records: u32, home: &Arc<Returns>) {
        for index in 0..records as usize {
            // SAFETY: every index below the committed count holds a record the caller owns
            let payload = unsafe { self.record::<M>(index) }.payload;
            if payload.is_large() {
                // SAFETY: a committed large record of a segment that was not reaped still has its buffer held
                unsafe { self.release(&payload, home) };
            }
        }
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
