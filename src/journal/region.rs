use {
    super::{
        area::Octaves,
        segment::{EVICTED, OPEN},
    },
    std::{
        alloc::{self, Layout},
        io,
        mem::{align_of, size_of},
        ops::Deref,
        os::fd::{AsRawFd, OwnedFd, RawFd},
        ptr::NonNull,
        slice,
        sync::atomic::{
            AtomicU32, AtomicU64,
            Ordering::{Acquire, Relaxed, Release, SeqCst},
        },
    },
};

pub(super) const CONTROL_BYTES: usize = 2 << 20;
pub(super) const HEADER_BYTES: usize = 4096;
pub(super) const LINE_BYTES: usize = 64;
const ALIGNMENT: usize = 4096;
const TABLE_ENTRY_BYTES: usize = size_of::<AtomicU32>();
const HORIZON_ENTRY_BYTES: usize = size_of::<AtomicU64>();
const HEAD_ENTRY_BYTES: usize = size_of::<SegmentHead>();

#[repr(C, align(64))]
pub(crate) struct SegmentHead {
    pub(super) number: AtomicU64,
    pub(super) sealed: AtomicU32,
    _padding: [u8; 52],
}

pub(crate) struct Array<T> {
    base: NonNull<T>,
    len: usize,
}

// SAFETY: an array is a view of shared memory whose elements are `Sync`, so it moves between threads like a slice reference
unsafe impl<T: Sync> Send for Array<T> {}
// SAFETY: an array is a view of shared memory whose elements are `Sync`, so it is shared between threads like a slice reference
unsafe impl<T: Sync> Sync for Array<T> {}

impl<T> Deref for Array<T> {
    type Target = [T];

    fn deref(&self) -> &[T] {
        // SAFETY: `Region::array` checked that `len` elements lie inside the region, and the region outlives the journal that owns this view
        unsafe { slice::from_raw_parts(self.base.as_ptr(), self.len) }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Backing {
    Private,
    Shared,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Followers {
    Read,
    Write,
}

#[cfg(target_os = "linux")]
impl Followers {
    fn mode(self) -> libc::mode_t {
        match self {
            Self::Read => 0o400,
            Self::Write => 0o600,
        }
    }
}

pub(crate) struct Region {
    base: NonNull<u8>,
    len: usize,
    file: Option<OwnedFd>,
}

// SAFETY: the region is plain memory; every access through it is atomic or follows the single-writer and pin protocol of the journal
unsafe impl Send for Region {}
// SAFETY: the region is plain memory; every access through it is atomic or follows the single-writer and pin protocol of the journal
unsafe impl Sync for Region {}

#[derive(Clone, Copy, Debug)]
pub(super) struct Plan {
    pub(super) table_len: usize,
    pub(super) pool: usize,
    pub(super) segment_bytes: usize,
    pub(super) table_at: usize,
    pub(super) horizons_at: usize,
    pub(super) heads_at: usize,
    pub(super) segments_at: usize,
    pub(super) large_at: usize,
    pub(super) octaves: Option<Octaves>,
    pub(super) file_len: usize,
}

impl Plan {
    pub(super) fn new(
        table_len: usize,
        pool: usize,
        segment_bytes: usize,
        octaves: Option<Octaves>,
    ) -> Self {
        assert!(
            segment_bytes.is_multiple_of(ALIGNMENT),
            "segments are whole pages"
        );
        let table_at = HEADER_BYTES;
        let horizons_at = (table_at + table_len * TABLE_ENTRY_BYTES).next_multiple_of(LINE_BYTES);
        let heads_at = (horizons_at + table_len * HORIZON_ENTRY_BYTES).next_multiple_of(LINE_BYTES);
        assert!(
            heads_at + pool * HEAD_ENTRY_BYTES <= CONTROL_BYTES,
            "the control words fit their region"
        );
        let large_at = CONTROL_BYTES + pool * segment_bytes;
        Self {
            table_len,
            pool,
            segment_bytes,
            table_at,
            horizons_at,
            heads_at,
            segments_at: CONTROL_BYTES,
            large_at,
            octaves,
            file_len: large_at + octaves.map_or(0, |octaves| octaves.total_bytes()),
        }
    }

    pub(super) fn segment_at(&self, slot: usize) -> usize {
        self.segments_at + slot * self.segment_bytes
    }
}

impl Region {
    pub(super) fn new(backing: Backing, len: usize, followers: Followers) -> io::Result<Self> {
        match backing {
            Backing::Private => Ok(Self::private(len)),
            Backing::Shared => Self::shared(len, followers),
        }
    }

    #[cfg(all(unix, not(miri)))]
    pub(super) fn private(len: usize) -> Self {
        // SAFETY: an anonymous private mapping has no preconditions beyond a nonzero length
        let mapped = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANON,
                -1,
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            alloc::handle_alloc_error(Self::layout(len));
        }
        Self {
            base: NonNull::new(mapped.cast()).expect("mmap returned null"),
            len,
            file: None,
        }
    }

    #[cfg(not(all(unix, not(miri))))]
    pub(super) fn private(len: usize) -> Self {
        let layout = Self::layout(len);
        // SAFETY: the layout has a nonzero size
        let base = unsafe { alloc::alloc_zeroed(layout) };
        Self {
            base: NonNull::new(base).unwrap_or_else(|| alloc::handle_alloc_error(layout)),
            len,
            file: None,
        }
    }

    #[cfg(target_os = "linux")]
    fn shared(len: usize, followers: Followers) -> io::Result<Self> {
        let file = sealed_memfd(len, followers)?;
        // SAFETY: a shared mapping of a descriptor that was just sized to `len` has no other preconditions
        let mapped = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if mapped == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            base: NonNull::new(mapped.cast()).expect("mmap returned null"),
            len,
            file: Some(file),
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn shared(_: usize, _: Followers) -> io::Result<Self> {
        Err(io::Error::from(io::ErrorKind::Unsupported))
    }

    #[cfg(test)]
    pub(super) fn bytes(&self, at: usize, len: usize) -> &[u8] {
        assert!(at + len <= self.len);
        // SAFETY: the range lies inside the mapping; the tests that read it have no concurrent writer
        unsafe { slice::from_raw_parts(self.at(at).as_ptr(), len) }
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn len(&self) -> usize {
        self.len
    }

    pub(super) fn punch(&self, at: usize, len: usize) {
        debug_assert!(at + len <= self.len);
        if !self.punch_file(at, len) {
            // SAFETY: the range lies inside the mapping and belongs to a free slot that no record, draft or reader refers to
            unsafe { std::ptr::write_bytes(self.at(at).as_ptr(), 0, len) };
        }
    }

    #[cfg(target_os = "linux")]
    fn punch_file(&self, at: usize, len: usize) -> bool {
        let mode = libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE;
        // SAFETY: the descriptor is a live memfd and the range lies inside its sealed size
        self.descriptor().is_some_and(|fd| unsafe {
            libc::fallocate(fd, mode, at as libc::off_t, len as libc::off_t) == 0
        })
    }

    #[cfg(not(target_os = "linux"))]
    fn punch_file(&self, _: usize, _: usize) -> bool {
        false
    }

    pub(super) fn descriptor(&self) -> Option<RawFd> {
        self.file.as_ref().map(AsRawFd::as_raw_fd)
    }

    #[cfg(all(target_os = "linux", not(miri)))]
    pub(super) fn advise_hugepages(&self, from: usize) {
        debug_assert!(from <= self.len && from.is_multiple_of(ALIGNMENT));
        // SAFETY: the range lies inside the live mapping and starts on a page boundary
        unsafe {
            libc::madvise(
                self.at(from).as_ptr().cast(),
                self.len - from,
                libc::MADV_HUGEPAGE,
            )
        };
    }

    #[cfg(not(all(target_os = "linux", not(miri))))]
    pub(super) fn advise_hugepages(&self, _from: usize) {}

    pub(super) fn heads(&self, plan: &Plan) -> Array<SegmentHead> {
        // SAFETY: the plan places the heads inside the control region, aligned to their line, and all-zero bytes are valid heads
        let heads = unsafe { self.array(plan.heads_at, plan.pool) };
        heads.iter().for_each(SegmentHead::evict);
        heads.iter().for_each(SegmentHead::reset);
        heads
    }

    pub(super) fn table(&self, plan: &Plan) -> Array<AtomicU32> {
        // SAFETY: the plan places the table inside the control region, aligned to its element, and all-zero bytes are valid atomics
        unsafe { self.array(plan.table_at, plan.table_len) }
    }

    pub(super) fn horizons(&self, plan: &Plan) -> Array<AtomicU64> {
        // SAFETY: the plan places the horizons inside the control region, aligned to their element, and all-zero bytes are valid atomics
        unsafe { self.array(plan.horizons_at, plan.table_len) }
    }

    unsafe fn array<T>(&self, at: usize, len: usize) -> Array<T> {
        assert!(at.is_multiple_of(align_of::<T>()) && at + len * size_of::<T>() <= CONTROL_BYTES);
        Array {
            base: self.at(at).cast(),
            len,
        }
    }

    pub(super) fn offset_of(&self, address: usize) -> usize {
        debug_assert!(
            (self.base.addr().get()..self.base.addr().get() + self.len).contains(&address)
        );
        address - self.base.addr().get()
    }

    pub(super) fn at(&self, offset: usize) -> NonNull<u8> {
        debug_assert!(offset <= self.len);
        // SAFETY: `offset` stays inside the mapping
        unsafe { self.base.add(offset) }
    }

    fn layout(len: usize) -> Layout {
        Layout::from_size_align(len, ALIGNMENT).expect("region layout")
    }
}

#[cfg(target_os = "linux")]
fn sealed_memfd(len: usize, followers: Followers) -> io::Result<OwnedFd> {
    use std::os::fd::FromRawFd;
    // SAFETY: the name is a NUL-terminated string and the flags are valid
    let fd = unsafe {
        libc::memfd_create(
            c"hydrant-journal".as_ptr(),
            libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fd` was just returned by `memfd_create` and nothing else owns it
    let file = unsafe { OwnedFd::from_raw_fd(fd) };
    let size = libc::off_t::try_from(len).map_err(io::Error::other)?;
    // SAFETY: the descriptor is a live memfd
    check(unsafe { libc::ftruncate(file.as_raw_fd(), size) })?;
    let seals = libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
    // SAFETY: the descriptor is a live memfd created with `MFD_ALLOW_SEALING`
    check(unsafe { libc::fcntl(file.as_raw_fd(), libc::F_ADD_SEALS, seals) })?;
    // SAFETY: the descriptor is a live memfd; the mode governs only later opens through `/proc`, so this descriptor keeps the write access it was created with
    check(unsafe { libc::fchmod(file.as_raw_fd(), followers.mode()) })?;
    Ok(file)
}

#[cfg(target_os = "linux")]
fn check(result: libc::c_int) -> io::Result<()> {
    if result < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl Drop for Region {
    #[cfg(all(unix, not(miri)))]
    fn drop(&mut self) {
        // SAFETY: `base` and `len` describe the mapping made in `private`; every view into it belongs to the journal that owns this region and is gone first
        unsafe { libc::munmap(self.base.as_ptr().cast(), self.len) };
    }

    #[cfg(not(all(unix, not(miri))))]
    fn drop(&mut self) {
        // SAFETY: `base` came from `alloc_zeroed` with this layout; every view into it belongs to the journal that owns this region and is gone first
        unsafe { alloc::dealloc(self.base.as_ptr(), Self::layout(self.len)) };
    }
}

impl SegmentHead {
    #[inline]
    pub(super) fn holds(&self, number: u64) -> bool {
        self.number.load(SeqCst) == number
    }

    #[inline]
    pub(super) fn evict(&self) {
        self.number.store(EVICTED, SeqCst);
    }

    #[inline]
    pub(super) fn open(&self, number: u64) {
        self.sealed.store(OPEN, Relaxed);
        self.number.store(number, Release);
    }

    #[inline]
    pub(super) fn seal(&self, records: u32) {
        self.sealed.store(records, Release);
    }

    #[inline]
    pub(super) fn sealed(&self) -> u32 {
        self.sealed.load(Acquire)
    }

    #[inline]
    pub(super) fn reset(&self) {
        self.sealed.store(0, Relaxed);
    }

    pub(super) fn committed(&self) -> u32 {
        match self.sealed.load(Relaxed) {
            OPEN => 0,
            sealed => sealed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEGMENT: usize = 4096;

    #[test]
    fn the_index_arrays_follow_the_header_in_line_aligned_order_and_the_segments_start_after_the_control_region()
     {
        let plan = Plan::new(8, 10, SEGMENT, None);

        assert_eq!(plan.table_at, HEADER_BYTES);
        assert_eq!(plan.horizons_at, HEADER_BYTES + LINE_BYTES);
        assert_eq!(plan.heads_at, plan.horizons_at + LINE_BYTES);
        assert_eq!(plan.segments_at, CONTROL_BYTES);
        assert_eq!(plan.segment_at(3), CONTROL_BYTES + 3 * SEGMENT);
        assert_eq!(plan.file_len, CONTROL_BYTES + 10 * SEGMENT);
        assert!(plan.heads_at.is_multiple_of(align_of::<SegmentHead>()));
    }

    #[test]
    fn a_region_is_zero_filled_and_its_heads_start_evicted_and_unsealed() {
        let plan = Plan::new(8, 4, SEGMENT, None);
        let region = Region::private(plan.file_len);

        let heads = region.heads(&plan);

        assert!(
            heads
                .iter()
                .all(|head| head.number.load(Relaxed) == EVICTED && head.sealed.load(Relaxed) == 0)
        );
        assert!(
            region
                .table(&plan)
                .iter()
                .all(|slot| slot.load(Relaxed) == 0)
        );
        assert!(
            region
                .horizons(&plan)
                .iter()
                .all(|at| at.load(Relaxed) == 0)
        );
    }

    #[test]
    fn the_large_area_follows_the_segments_in_equal_octave_regions_and_ends_the_file() {
        let octaves = Octaves {
            count: 3,
            bytes: 4 << 20,
        };
        let plan = Plan::new(8, 10, SEGMENT, Some(octaves));

        assert_eq!(plan.large_at, CONTROL_BYTES + 10 * SEGMENT);
        assert_eq!(plan.file_len, plan.large_at + 3 * (4 << 20));
        assert!(plan.large_at.is_multiple_of(ALIGNMENT));
        assert_eq!(Plan::new(8, 10, SEGMENT, None).file_len, plan.large_at);
    }
}
