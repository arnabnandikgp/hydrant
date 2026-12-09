use {
    super::{
        area::Octaves,
        region::{Plan, Region},
    },
    bytes::Bytes,
    std::{
        alloc::{self, Layout},
        cell::UnsafeCell,
        mem::ManuallyDrop,
        ptr::{self, NonNull},
        slice,
        sync::{
            Arc, Mutex, MutexGuard, PoisonError,
            atomic::{
                AtomicPtr, AtomicUsize,
                Ordering::{AcqRel, Acquire, Release},
            },
        },
    },
};

pub(super) const SMALLEST_CLASS: usize = 32 * 1024;
const STEPS_PER_OCTAVE: usize = 8;
const SLOTS_OF_ALL_OCTAVES_PER_SMALLEST: usize = 2;
const OWN_ADDRESS_BYTES: usize = size_of::<*mut u8>();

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
    fn block_layout(len: usize) -> Layout {
        Layout::from_size_align(len + OWN_ADDRESS_BYTES, align_of::<*mut u8>())
            .expect("a class and the word before it fit a layout")
    }

    fn heap(len: usize) -> Self {
        let layout = Self::block_layout(len);
        // SAFETY: the layout has a nonzero size
        let block = unsafe { alloc::alloc_zeroed(layout) };
        let Some(block) = NonNull::new(block) else {
            alloc::handle_alloc_error(layout)
        };
        // SAFETY: the block starts with an aligned word that no one else can reach yet
        unsafe { block.cast::<*mut u8>().write(block.as_ptr()) };
        // SAFETY: the block is longer than the word it starts with
        let base = unsafe { block.add(OWN_ADDRESS_BYTES) };
        Self { base, len }
    }

    unsafe fn after_own_address(block: *const u8, block_len: usize) -> Self {
        // SAFETY: the caller reads a live heap block, whose first word is its own address, written at pointer type when it was allocated
        let own = unsafe { block.cast::<*mut u8>().read() };
        let own = NonNull::new(own).expect("a heap block starts with its own address");
        Self {
            // SAFETY: the block is longer than the word it starts with
            base: unsafe { own.add(OWN_ADDRESS_BYTES) },
            len: block_len - OWN_ADDRESS_BYTES,
        }
    }

    fn block(&self) -> &[u8] {
        // SAFETY: a heap span lies `OWN_ADDRESS_BYTES` into a block it owns whole, and every byte of the block is initialised
        unsafe {
            let block = self.base.sub(OWN_ADDRESS_BYTES);
            slice::from_raw_parts(block.as_ptr(), self.len + OWN_ADDRESS_BYTES)
        }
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
        // SAFETY: a heap span lies `OWN_ADDRESS_BYTES` into a block allocated with this layout, which is freed only here
        unsafe {
            let block = self.base.sub(OWN_ADDRESS_BYTES);
            alloc::dealloc(block.as_ptr(), Self::block_layout(self.len));
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Seats {
    first: NonNull<AtomicPtr<LargeBuf>>,
    large_at: usize,
    octave_bytes: usize,
    smallest_slots: usize,
}

// SAFETY: the seats are atomics in a mapping that outlives every copy of this view
unsafe impl Send for Seats {}
// SAFETY: the seats are atomics in a mapping that outlives every copy of this view
unsafe impl Sync for Seats {}

impl Seats {
    fn before(&self, octave: usize) -> usize {
        SLOTS_OF_ALL_OCTAVES_PER_SMALLEST * (self.smallest_slots - (self.smallest_slots >> octave))
    }

    pub(super) fn of(&self, slot_at: usize) -> &AtomicPtr<LargeBuf> {
        let within = slot_at - self.large_at;
        let octave = within / self.octave_bytes;
        let slot = (within % self.octave_bytes) / Octaves::bound(octave);
        // SAFETY: `slot_at` names a slot of the large area, and the mapping holds one seat for each of them
        unsafe { self.first.add(self.before(octave) + slot).as_ref() }
    }
}

pub(super) struct Owners {
    seats: Seats,
    _mapping: Region,
}

impl Owners {
    fn over(plan: &Plan, octaves: Octaves) -> Self {
        let slots: usize = (0..octaves.count).map(|octave| octaves.slots(octave)).sum();
        let mapping = Region::private(slots * size_of::<AtomicPtr<LargeBuf>>());
        Self {
            seats: Seats {
                first: mapping.at(0).cast(),
                large_at: plan.large_at,
                octave_bytes: octaves.bytes,
                smallest_slots: octaves.slots(0),
            },
            _mapping: mapping,
        }
    }

    pub(super) fn seats(&self) -> Seats {
        self.seats
    }
}

#[derive(Clone)]
pub(super) struct Area {
    pub(super) region: Arc<Region>,
    pub(super) plan: Plan,
    pub(super) octaves: Octaves,
    pub(super) owners: Arc<Owners>,
}

impl Area {
    pub(super) fn new(region: &Arc<Region>, plan: Plan, octaves: Octaves) -> Self {
        Self {
            region: Arc::clone(region),
            plan,
            octaves,
            owners: Arc::new(Owners::over(&plan, octaves)),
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
    boxed: AtomicPtr<LargeBuf>,
    mapping: Option<Arc<Region>>,
    #[cfg(test)]
    asked: AtomicUsize,
}

impl Returns {
    pub(super) fn keeping(area: Option<&Area>) -> Self {
        Self {
            returned: Mutex::default(),
            pending: AtomicUsize::new(0),
            boxed: AtomicPtr::new(ptr::null_mut()),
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

    fn note_boxed(&self, owner: &LargeBuf) {
        self.boxed.store(ptr::from_ref(owner).cast_mut(), Release);
        #[cfg(test)]
        self.asked.fetch_add(1, Release);
    }

    fn take_boxed(&self) -> NonNull<LargeBuf> {
        NonNull::new(self.boxed.swap(ptr::null_mut(), AcqRel))
            .expect("the owner was asked for its bytes where it was boxed")
    }

    fn file_offset(&self, span: &Span) -> Option<u64> {
        let region = self.mapping.as_ref()?;
        Some(region.offset_of(span.base.addr().get()) as u64)
    }

    fn lead(&self) -> usize {
        match self.mapping {
            Some(_) => 0,
            None => OWN_ADDRESS_BYTES,
        }
    }

    fn whole<'a>(&self, span: &'a Span) -> &'a [u8] {
        match self.mapping {
            Some(_) => span.bytes(),
            None => span.block(),
        }
    }

    fn span_under(&self, master: &Bytes) -> Span {
        match &self.mapping {
            Some(region) => Span {
                base: region.at(region.offset_of(master.as_ptr().addr())),
                len: master.len(),
            },
            // SAFETY: without a mapping every buffer is a heap block, and the journal's handle reads the whole of it
            None => unsafe { Span::after_own_address(master.as_ptr(), master.len()) },
        }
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

struct Loose {
    span: Span,
    home: Arc<Returns>,
    flight: Flight,
}

#[repr(C)]
union Body {
    loose: ManuallyDrop<Loose>,
    held: ManuallyDrop<Bytes>,
}

pub(crate) struct LargeBuf(UnsafeCell<Body>);

const _: () = assert!(size_of::<LargeBuf>() == size_of::<Bytes>());

impl LargeBuf {
    fn loose(span: Span, home: Arc<Returns>) -> Self {
        Self(UnsafeCell::new(Body {
            loose: ManuallyDrop::new(Loose {
                span,
                home,
                flight: Flight::Drafting,
            }),
        }))
    }

    #[inline]
    fn drafted(&self) -> &Loose {
        // SAFETY: only the buffer the journal holds inside its own box is `held`, and that one is reached through `master` and `release` alone
        unsafe { &(*self.0.get()).loose }
    }

    #[inline]
    fn drafted_mut(&mut self) -> &mut Loose {
        // SAFETY: only the buffer the journal holds inside its own box is `held`, and no `&mut` to that one exists
        unsafe { &mut self.0.get_mut().loose }
    }

    fn into_loose(self) -> Loose {
        let mut buf = ManuallyDrop::new(self);
        // SAFETY: a buffer owned by value is loose, and wrapping it in `ManuallyDrop` keeps its `Drop` from reading the moved parts
        unsafe { ManuallyDrop::take(&mut buf.0.get_mut().loose) }
    }

    #[inline]
    pub(super) fn capacity(&self) -> usize {
        self.drafted().span.len()
    }

    #[inline]
    pub(super) fn wire_offset(&self, start: usize) -> Option<u64> {
        let loose = self.drafted();
        let at = loose.home.file_offset(&loose.span)?;
        Some(at + start as u64)
    }

    #[inline]
    pub(super) fn lead(&self) -> usize {
        self.drafted().home.lead()
    }

    pub(super) fn commit(&mut self) {
        self.drafted_mut().flight = Flight::Committed;
    }

    #[inline]
    pub(super) fn bytes_mut(&mut self) -> &mut [u8] {
        self.drafted_mut().span.bytes_mut()
    }

    #[inline]
    pub(super) fn bytes(&self) -> &[u8] {
        self.drafted().span.bytes()
    }

    unsafe fn hold(&self, master: Bytes) {
        let loose = self.drafted();
        assert!(
            ptr::eq(loose.home.whole(&loose.span), &master[..]),
            "the boxed owner is the buffer its handle reads"
        );
        let body = self.0.get();
        // SAFETY: the caller holds the only handle and no reader knows this address yet, so the buffer is loose and unaliased
        let Loose { home, .. } = unsafe { ManuallyDrop::take(&mut (*body).loose) };
        drop(home);
        // SAFETY: the loose parts were moved out above, so the storage is free for the handle
        unsafe { (*body).held = ManuallyDrop::new(master) };
    }

    #[inline]
    pub(super) unsafe fn master<'a>(owner: *const Self) -> &'a Bytes {
        // SAFETY: the caller names a buffer the journal holds, which stays `held` and alive until `release`
        unsafe { &(*(*owner).0.get()).held }
    }

    pub(super) unsafe fn release(owner: *const Self, home: &Arc<Returns>) {
        // SAFETY: the caller names a buffer the journal holds and no reader can reach it any more
        let body = unsafe { (*owner).0.get() };
        // SAFETY: the buffer is `held`, and the handle taken here is replaced below before anything else reads the storage
        let master = unsafe { ManuallyDrop::take(&mut (*body).held) };
        let loose = Loose {
            span: home.span_under(&master),
            home: Arc::clone(home),
            flight: Flight::Committed,
        };
        // SAFETY: the handle was moved out above, so the storage is free for the loose parts its `Drop` reads
        unsafe { (*body).loose = ManuallyDrop::new(loose) };
        drop(master);
    }
}

impl AsRef<[u8]> for LargeBuf {
    fn as_ref(&self) -> &[u8] {
        let loose = self.drafted();
        loose.home.note_boxed(self);
        loose.home.whole(&loose.span)
    }
}

impl Drop for LargeBuf {
    fn drop(&mut self) {
        // SAFETY: a held buffer keeps its own box alive through the handle inside it, so a buffer being dropped is loose
        let Loose { span, home, flight } =
            unsafe { ManuallyDrop::take(&mut self.0.get_mut().loose) };
        home.push(span, flight);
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
        LargeBuf::loose(buf, Arc::clone(&self.returns))
    }

    pub(super) fn hold(&mut self, buf: LargeBuf) -> NonNull<LargeBuf> {
        let master = Bytes::from_owner(buf);
        let owner = self.returns.take_boxed();
        // SAFETY: the handle was just made on this thread, so the boxed buffer is loose and nothing else can reach it
        unsafe { owner.as_ref().hold(master) };
        owner
    }

    pub(super) fn landed(&mut self, bytes: usize) {
        self.drafting_bytes -= bytes;
    }

    pub(super) fn give_back(&mut self, buf: LargeBuf) {
        let Loose { span, .. } = buf.into_loose();
        self.drafting_bytes -= span.len();
        self.outstanding -= 1;
        self.keep(span);
    }

    pub(super) fn collect(&mut self) {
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
