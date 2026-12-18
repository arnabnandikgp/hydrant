use {
    super::{
        area::Octaves,
        region::{Plan, Region},
    },
    bytes::Bytes,
    std::{
        alloc::{self, Layout},
        cell::UnsafeCell,
        mem::{ManuallyDrop, MaybeUninit},
        ptr::{self, NonNull},
        slice,
        sync::{
            Arc, Mutex, MutexGuard, PoisonError,
            atomic::{
                AtomicU32, AtomicUsize,
                Ordering::{Acquire, Relaxed, Release},
            },
        },
    },
};

pub(super) const SMALLEST_CLASS: usize = 32 * 1024;
const STEPS_PER_OCTAVE: usize = 8;
const EMPTY: u32 = 0;
const HELD: u32 = 1;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Flight {
    Drafting,
    Committed,
}

fn class_of(len: usize) -> usize {
    match len {
        len if len <= SMALLEST_CLASS => SMALLEST_CLASS,
        len => len.next_multiple_of((1 << len.ilog2()) / STEPS_PER_OCTAVE),
    }
}

pub(crate) struct Span {
    base: NonNull<u8>,
    len: usize,
}

// SAFETY: a span owns the bytes it names exclusively from `take` to its return, like a box
unsafe impl Send for Span {}

impl Span {
    fn layout(len: usize) -> Layout {
        Layout::from_size_align(len, align_of::<usize>()).expect("a class fits a layout")
    }

    fn heap(len: usize) -> Self {
        let layout = Self::layout(len);
        // SAFETY: the layout has a nonzero size
        let base = unsafe { alloc::alloc_zeroed(layout) };
        let Some(base) = NonNull::new(base) else {
            alloc::handle_alloc_error(layout)
        };
        Self { base, len }
    }

    fn len(&self) -> usize {
        self.len
    }

    fn bytes(&self) -> &[u8] {
        // SAFETY: the span owns `len` initialised bytes at `base`
        unsafe { slice::from_raw_parts(self.base.as_ptr(), self.len) }
    }

    fn bytes_mut(&mut self) -> &mut [u8] {
        // SAFETY: the span owns `len` initialised bytes at `base`, and `&mut self` is the only way to them
        unsafe { slice::from_raw_parts_mut(self.base.as_ptr(), self.len) }
    }

    fn free(self) {
        // SAFETY: a heap span is a block allocated with this layout, which is freed only here
        unsafe { alloc::dealloc(self.base.as_ptr(), Self::layout(self.len)) };
    }
}

#[repr(C)]
pub(super) struct Seat {
    held: AtomicU32,
    master: UnsafeCell<MaybeUninit<Bytes>>,
}

#[derive(Clone, Copy)]
pub(super) struct Seats {
    first: NonNull<Seat>,
    len: u32,
}

// SAFETY: the seats lie in a private mapping that outlives every copy of this view; a handle is written by the one writer while its seat is empty and read by others only while it is held
unsafe impl Send for Seats {}
// SAFETY: the seats lie in a private mapping that outlives every copy of this view; a handle is written by the one writer while its seat is empty and read by others only while it is held
unsafe impl Sync for Seats {}

impl Seats {
    fn seat(&self, handle: u32) -> Option<&Seat> {
        // SAFETY: the mapping holds `len` seats from `first`, and all-zero bytes are an empty seat
        (handle < self.len).then(|| unsafe { self.first.add(handle as usize).as_ref() })
    }

    pub(super) unsafe fn hold(&self, handle: u32, master: Bytes) {
        let seat = self
            .seat(handle)
            .expect("a segment has a seat for every large record that fits it");
        debug_assert_eq!(seat.held.load(Relaxed), EMPTY);
        // SAFETY: the caller is the one writer and the seat is empty, so no reader reads the handle being written
        unsafe { (*seat.master.get()).write(master) };
        seat.held.store(HELD, Release);
    }

    #[inline]
    pub(super) unsafe fn master(&self, handle: u32) -> Option<&Bytes> {
        let seat = self.seat(handle)?;
        // SAFETY: a held seat was written before `held` was stored, and the caller's pin keeps every held seat of its segment from being released
        (seat.held.load(Acquire) == HELD).then(|| unsafe { (*seat.master.get()).assume_init_ref() })
    }

    pub(super) unsafe fn release(&self) {
        let held = (0..self.len)
            .map_while(|handle| self.seat(handle))
            .take_while(|seat| seat.held.load(Relaxed) == HELD);
        for seat in held {
            seat.held.store(EMPTY, Release);
            // SAFETY: the seat was held, so its handle is initialised, and the caller is the one writer with no reader left to read it
            drop(unsafe { (*seat.master.get()).assume_init_read() });
        }
    }
}

pub(super) struct Seating {
    mapping: Region,
    per_segment: usize,
}

impl Seating {
    pub(super) fn over(pool: usize, segment_bytes: usize) -> Self {
        let per_segment = segment_bytes.div_ceil(SMALLEST_CLASS);
        Self {
            mapping: Region::private(pool * per_segment * size_of::<Seat>()),
            per_segment,
        }
    }

    pub(super) fn of(&self, slot: usize) -> Seats {
        Seats {
            first: self
                .mapping
                .at(slot * self.per_segment * size_of::<Seat>())
                .cast(),
            len: self.per_segment as u32,
        }
    }
}

#[derive(Clone)]
pub(super) struct Area {
    pub(super) region: Arc<Region>,
    pub(super) plan: Plan,
    pub(super) octaves: Octaves,
}

impl Area {
    pub(super) fn new(region: &Arc<Region>, plan: Plan, octaves: Octaves) -> Self {
        Self {
            region: Arc::clone(region),
            plan,
            octaves,
        }
    }

    pub(super) fn octave_at(&self, octave: usize) -> usize {
        self.plan.large_at + octave * self.octaves.bytes
    }
}

struct Octave {
    at: usize,
    bound: usize,
    slots: u32,
    next_fresh: u32,
    free: Vec<u32>,
}

impl Octave {
    fn take(&mut self) -> usize {
        let index = self.free.pop().unwrap_or_else(|| self.fresh());
        self.at + index as usize * self.bound
    }

    fn fresh(&mut self) -> u32 {
        assert!(self.next_fresh < self.slots, "a free slot");
        self.next_fresh += 1;
        self.next_fresh - 1
    }

    fn has_free(&self) -> bool {
        !self.free.is_empty() || self.next_fresh < self.slots
    }

    fn give_back(&mut self, at: usize) {
        self.free.push(((at - self.at) / self.bound) as u32);
    }

    fn holds(&self, at: usize) -> bool {
        (self.at..self.at + self.slots as usize * self.bound).contains(&at)
    }
}

struct Slots {
    region: Arc<Region>,
    octaves: Vec<Octave>,
}

impl Slots {
    fn new(area: Area) -> Self {
        let octaves = (0..area.octaves.count)
            .map(|octave| Octave {
                at: area.octave_at(octave),
                bound: Octaves::bound(octave),
                slots: area.octaves.slots(octave) as u32,
                next_fresh: 0,
                free: Vec::new(),
            })
            .collect();
        Self {
            region: area.region,
            octaves,
        }
    }

    fn largest(&self) -> usize {
        self.octaves.last().map_or(0, |octave| octave.bound)
    }

    // a class above the last octave is not answered here: `acquire` refuses it
    fn has_free(&self, class: usize) -> bool {
        let octave = self.octaves.get(Octaves::octave_of(class));
        octave.is_none_or(Octave::has_free)
    }

    fn acquire(&mut self, class: usize) -> Span {
        let octave = self
            .octaves
            .get_mut(Octaves::octave_of(class))
            .expect("a draft is no larger than the largest update the journal was opened for");
        let at = octave.take();
        Span {
            base: self.region.at(at),
            len: class,
        }
    }

    fn release(&mut self, span: Span) {
        let at = self.region.offset_of(span.base.addr().get());
        self.region.punch(at, span.len);
        if let Some(octave) = self.octaves.iter_mut().find(|octave| octave.holds(at)) {
            octave.give_back(at);
        }
    }

    #[cfg(test)]
    fn free_indices(&self, octave: usize) -> &[u32] {
        &self.octaves[octave].free
    }
}

enum Store {
    Heap,
    Slots(Slots),
}

impl Store {
    fn release_at_exit(&self, span: Span) {
        if matches!(self, Self::Heap) {
            span.free();
        }
    }

    fn largest(&self) -> usize {
        match self {
            Self::Heap => usize::MAX,
            Self::Slots(slots) => slots.largest(),
        }
    }

    fn has_fresh(&self, class: usize) -> bool {
        match self {
            Self::Heap => true,
            Self::Slots(slots) => slots.has_free(class),
        }
    }

    fn fresh(&mut self, class: usize) -> Span {
        match self {
            Self::Heap => Span::heap(class),
            Self::Slots(slots) => slots.acquire(class),
        }
    }

    fn release(&mut self, span: Span) {
        match self {
            Self::Heap => span.free(),
            Self::Slots(slots) => slots.release(span),
        }
    }
}

type Returned = Vec<(Span, Flight)>;

pub(crate) struct Returns {
    returned: Mutex<Returned>,
    pending: AtomicUsize,
    mapping: Option<Arc<Region>>,
    #[cfg(test)]
    asked: AtomicUsize,
}

impl Returns {
    pub(super) fn keeping(area: Option<&Area>) -> Self {
        Self {
            returned: Mutex::default(),
            pending: AtomicUsize::new(0),
            mapping: area.map(|area| Arc::clone(&area.region)),
            #[cfg(test)]
            asked: AtomicUsize::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Returned> {
        self.returned.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn push(&self, span: Span, flight: Flight) {
        let mut returns = self.lock();
        returns.push((span, flight));
        self.pending.fetch_add(1, Release);
    }

    fn reserve_for(&self, outstanding: usize) {
        let mut returns = self.lock();
        reserve_outstanding(&mut returns, outstanding);
    }

    fn exchange(&self, spare: &mut Returned) {
        if self.pending.load(Acquire) == 0 {
            return;
        }
        let mut returns = self.lock();
        std::mem::swap(&mut *returns, spare);
        self.pending.store(0, Release);
    }

    fn file_offset(&self, span: &Span) -> Option<u64> {
        let region = self.mapping.as_ref()?;
        Some(region.offset_of(span.base.addr().get()) as u64)
    }
}

#[cfg(test)]
impl Returns {
    pub(super) fn asked(&self) -> usize {
        self.asked.load(Acquire)
    }

    pub(super) fn waiting(&self) -> usize {
        self.lock().len()
    }
}

impl Drop for Returns {
    fn drop(&mut self) {
        if self.mapping.is_some() {
            return;
        }
        let returned = self
            .returned
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        returned.drain(..).for_each(|(span, _)| span.free());
    }
}

fn reserve_outstanding(returns: &mut Returned, outstanding: usize) {
    returns.reserve(outstanding.saturating_sub(returns.len()));
}

pub(crate) struct LargeBuf {
    span: Span,
    home: Arc<Returns>,
    flight: Flight,
}

impl LargeBuf {
    fn drafting(span: Span, home: Arc<Returns>) -> Self {
        Self {
            span,
            home,
            flight: Flight::Drafting,
        }
    }

    fn into_span(self) -> Span {
        let buf = ManuallyDrop::new(self);
        // SAFETY: `buf` is never dropped, so each of the two fields read here is moved out exactly once
        unsafe {
            drop(ptr::read(&buf.home));
            ptr::read(&buf.span)
        }
    }

    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.span.len()
    }

    #[inline]
    pub(super) fn wire_offset(&self, start: usize) -> Option<u64> {
        let at = self.home.file_offset(&self.span)?;
        Some(at + start as u64)
    }

    pub(super) fn commit(&mut self) {
        self.flight = Flight::Committed;
    }

    #[inline]
    pub(super) fn bytes_mut(&mut self) -> &mut [u8] {
        self.span.bytes_mut()
    }

    #[inline]
    pub(super) fn bytes(&self) -> &[u8] {
        self.span.bytes()
    }
}

impl AsRef<[u8]> for LargeBuf {
    fn as_ref(&self) -> &[u8] {
        #[cfg(test)]
        self.home.asked.fetch_add(1, Release);
        self.span.bytes()
    }
}

impl Drop for LargeBuf {
    fn drop(&mut self) {
        // SAFETY: the buffer is being dropped and nothing reads its span after this move
        let span = unsafe { ptr::read(&self.span) };
        self.home.push(span, self.flight);
    }
}

pub(crate) struct LargePool {
    free: Vec<(usize, Vec<Span>)>,
    store: Store,
    returns: Arc<Returns>,
    spare: Returned,
    outstanding: usize,
    spare_bytes: usize,
    drafting_bytes: usize,
}

impl LargePool {
    pub(super) fn new(returns: Arc<Returns>, area: Option<Area>) -> Self {
        Self {
            free: Vec::new(),
            returns,
            store: area.map_or(Store::Heap, |area| Store::Slots(Slots::new(area))),
            spare: Vec::new(),
            outstanding: 0,
            spare_bytes: 0,
            drafting_bytes: 0,
        }
    }

    #[inline]
    pub(super) fn class_of(len: usize) -> usize {
        class_of(len)
    }

    /// The largest class a fresh buffer can be taken in.
    pub(super) fn largest(&self) -> usize {
        self.store.largest()
    }

    #[cfg(test)]
    pub(super) fn free_slots(&self, octave: usize) -> &[u32] {
        match &self.store {
            Store::Heap => &[],
            Store::Slots(slots) => slots.free_indices(octave),
        }
    }

    #[cfg(test)]
    pub(super) fn outstanding(&self) -> usize {
        self.outstanding
    }

    pub(super) fn held_bytes(&self) -> usize {
        self.spare_bytes + self.drafting_bytes
    }

    #[inline]
    pub(super) fn has_spare(&self, len: usize) -> bool {
        let class = class_of(len);
        self.free
            .iter()
            .any(|(held, bufs)| *held == class && !bufs.is_empty())
    }

    /// Whether `take` has a buffer to give for `len` bytes: a spare of its class, or a slot of its octave that no buffer lies in.
    pub(super) fn has_place(&self, len: usize) -> bool {
        self.has_spare(len) || self.store.has_fresh(class_of(len))
    }

    pub(super) fn take(&mut self, len: usize) -> LargeBuf {
        let class = class_of(len);
        let buf = self.pop(class).unwrap_or_else(|| {
            self.collect();
            self.pop(class).unwrap_or_else(|| self.store.fresh(class))
        });
        self.outstanding += 1;
        self.drafting_bytes += class;
        self.returns.reserve_for(self.outstanding);
        reserve_outstanding(&mut self.spare, self.outstanding);
        LargeBuf::drafting(buf, Arc::clone(&self.returns))
    }

    pub(super) fn hold(buf: LargeBuf) -> Bytes {
        Bytes::from_owner(buf)
    }

    pub(super) fn landed(&mut self, bytes: usize) {
        self.drafting_bytes -= bytes;
    }

    pub(super) fn give_back(&mut self, buf: LargeBuf) {
        let span = buf.into_span();
        self.drafting_bytes -= span.len();
        self.outstanding -= 1;
        self.keep(span);
    }

    /// Takes back the buffers their readers returned since the last call. With none returned it is one load.
    #[inline]
    pub(super) fn collect(&mut self) {
        if self.returns.pending.load(Acquire) != 0 {
            self.collect_returned();
        }
    }

    fn collect_returned(&mut self) {
        self.returns.exchange(&mut self.spare);
        let mut returned = std::mem::take(&mut self.spare);
        for (buf, flight) in returned.drain(..) {
            self.outstanding -= 1;
            if flight == Flight::Drafting {
                self.drafting_bytes -= buf.len();
            }
            self.keep(buf);
        }
        self.spare = returned;
    }

    pub(super) fn release_largest(&mut self) -> bool {
        let largest = self
            .free
            .iter_mut()
            .filter(|(_, bufs)| !bufs.is_empty())
            .max_by_key(|(class, _)| *class);
        let Some((class, bufs)) = largest else {
            return false;
        };
        let span = bufs.pop().expect("a non-empty list");
        self.spare_bytes -= *class;
        self.store.release(span);
        true
    }

    fn pop(&mut self, class: usize) -> Option<Span> {
        let buf = self
            .free
            .iter_mut()
            .find(|(held, _)| *held == class)
            .and_then(|(_, bufs)| bufs.pop())?;
        self.spare_bytes -= class;
        Some(buf)
    }

    fn keep(&mut self, buf: Span) {
        let class = buf.len();
        let index = match self.free.iter().position(|(held, _)| *held == class) {
            Some(index) => index,
            None => {
                self.free.push((class, Vec::new()));
                self.free.len() - 1
            }
        };
        self.free[index].1.push(buf);
        self.spare_bytes += class;
    }
}

impl Drop for LargePool {
    fn drop(&mut self) {
        let lists = self.free.drain(..).flat_map(|(_, spans)| spans);
        lists.for_each(|span| self.store.release_at_exit(span));
    }
}

#[cfg(test)]
mod tests;
