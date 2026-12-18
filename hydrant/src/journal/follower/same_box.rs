#[cfg(target_os = "linux")]
pub use linux::SameBox;
#[cfg(not(target_os = "linux"))]
pub use stub::SameBox;

#[cfg(target_os = "linux")]
mod linux {
    use {
        super::super::{
            AttachError, Parked, Why,
            geometry::{GENERATION_AT, HEAD_AT, LARGE_AT_AT, OCTAVES_AT},
            transport::{Spare, Transport, Width, load_mapped},
        },
        crate::{
            journal::{
                arm::arm,
                bell::{
                    ARMED_AT, ASKED_AT, Asked, BELL_BYTES, BELL_LINK, BELL_MAGIC, BELL_VERSION,
                    BELL_VERSION_FENCED, GENERATION_AT as BELL_GENERATION_AT, Head, MAGIC_AT,
                    SERVED_AT, VERSION_AT, WAITING_AT, sleep_on,
                },
                futex::{Kernel, Waited},
                region::CONTROL_BYTES,
                segment::expect_reads,
                share::LINK,
            },
            racy::atomic_copy_relaxed,
            ring::watcher::pidfd,
        },
        std::{
            fs::{self, File, Metadata, OpenOptions},
            io,
            mem::{align_of, size_of},
            os::{
                fd::{AsRawFd, OwnedFd},
                unix::fs::MetadataExt,
            },
            path::Path,
            ptr::{self, NonNull},
            sync::atomic::{AtomicU32, AtomicU64, Ordering::SeqCst},
        },
    };

    const ATTACH_ATTEMPTS: usize = 3;

    #[derive(Clone, Copy)]
    enum Access {
        Read,
        ReadWrite,
    }

    struct Mapping {
        base: NonNull<u8>,
        len: usize,
        writable: bool,
    }

    /// The head of the journal in a mapping that may only be read.
    struct MappedHead<'m>(&'m Mapping);

    // SAFETY: `low_half` is the address of the word `load` reads, eight-aligned inside the mapping, which is borrowed, and on a little-endian target, which `futex.rs` requires, its first four bytes are its low half; the word's only writer is the daemon, another process
    unsafe impl Head for MappedHead<'_> {
        fn load(&self) -> u64 {
            self.0.load(HEAD_AT, Width::Whole)
        }

        fn low_half(&self) -> *const u32 {
            assert!(self.0.holds(HEAD_AT, Width::Whole));
            // SAFETY: the word lies inside the mapping, as just asserted
            unsafe { self.0.base.as_ptr().add(HEAD_AT).cast() }
        }
    }

    // SAFETY: a mapping is memory of this process that is only read, with loads that are no atomics, or, where it was mapped for writing, written through atomics, and `munmap` is called once by its owner
    unsafe impl Send for Mapping {}

    impl Mapping {
        fn of(file: &File, len: usize, access: Access) -> io::Result<Self> {
            let protection = match access {
                Access::Read => libc::PROT_READ,
                Access::ReadWrite => libc::PROT_READ | libc::PROT_WRITE,
            };
            // SAFETY: a shared mapping of an open descriptor whose length the caller checked to cover `len`
            let mapped = unsafe {
                libc::mmap(
                    ptr::null_mut(),
                    len,
                    protection,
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
                writable: matches!(access, Access::ReadWrite),
            })
        }

        fn covers(&self, at: u64, len: usize) -> bool {
            at.checked_add(len as u64)
                .is_some_and(|end| end <= self.len as u64)
        }

        fn copy(&self, at: u64, out: &mut Spare<'_>) {
            let len = out.remaining();
            assert!(self.covers(at, len));
            // SAFETY: the range lies inside the mapping, which stays mapped as long as `self`; its only writer is the daemon, another process; the destination holds `len` writable bytes of the caller's buffer, which is no part of the mapping; the caller validates what a concurrent write may have torn
            unsafe {
                let from = self.base.as_ptr().add(at as usize);
                atomic_copy_relaxed(from, out.next_write().cast(), len)
            };
            // SAFETY: the copy initialised the `len` bytes that remained
            unsafe { out.advance(len) };
        }

        fn holds(&self, at: usize, width: Width) -> bool {
            let size = match width {
                Width::Half => size_of::<u32>(),
                Width::Whole => size_of::<u64>(),
            };
            at.is_multiple_of(size) && at + size <= self.len
        }

        /// Loads a word in sequentially consistent order without making an atomic over it, so of a mapping that may only be read too.
        #[inline(always)]
        fn load(&self, at: usize, width: Width) -> u64 {
            assert!(self.holds(at, width));
            // SAFETY: the word lies inside the mapping, aligned for its width, as just asserted of a mapping that starts on a page, and stays mapped as long as `self`; its only writer is the daemon, another process
            unsafe { load_mapped(self.base.as_ptr(), at, width) }
        }

        /// An atomic over a word of a mapping made for writing: the bell.
        fn atomic<A>(&self, at: usize) -> &A {
            assert!(
                self.writable,
                "an atomic is made over memory that may be written"
            );
            assert!(at.is_multiple_of(align_of::<A>()) && at + size_of::<A>() <= self.len);
            // SAFETY: the word lies inside the mapping, which is mapped for reading and writing, is aligned for `A`, and stays mapped as long as `self`; the callers use atomic types only
            unsafe { &*self.base.as_ptr().add(at).cast::<A>() }
        }
    }

    impl Drop for Mapping {
        fn drop(&mut self) {
            // SAFETY: `base` and `len` describe the mapping made in `of`, and no reference into it outlives `self`
            unsafe { libc::munmap(self.base.as_ptr().cast(), self.len) };
        }
    }

    pub struct SameBox {
        journal: File,
        mapped: Mapping,
        bell: Mapping,
        /// Whether the daemon runs its barrier only while the bell is armed, so that this follower arms it before it sleeps. A daemon of the version before runs it with every publish.
        arms: bool,
        daemon: OwnedFd,
    }

    fn absent(error: io::Error) -> AttachError {
        match error.raw_os_error() {
            Some(libc::ENOENT | libc::ESRCH) => AttachError::NotServing,
            _ => AttachError::Io(error),
        }
    }

    fn pid_of(target: &Path) -> Result<u32, AttachError> {
        pidfd::owner_of(target).ok_or(AttachError::Mismatch(Why::Link))
    }

    fn same_file(left: &Metadata, right: &Metadata) -> bool {
        left.dev() == right.dev() && left.ino() == right.ino()
    }

    // a file is measured only once it is known never to shrink: a length taken before the seal was seen could be of a file that shrank and was sealed after
    fn sealed_len(file: &File) -> Result<u64, AttachError> {
        if !SameBox::never_shrinks(file) {
            return Err(AttachError::Mismatch(Why::Unsealed));
        }
        Ok(file.metadata()?.len())
    }

    impl SameBox {
        pub(in crate::journal) fn open(dir: &Path) -> Result<Self, AttachError> {
            for _ in 0..ATTACH_ATTEMPTS {
                if let Some(attached) = Self::try_open(dir)? {
                    return Ok(attached);
                }
            }
            Err(AttachError::NotServing)
        }

        fn try_open(dir: &Path) -> Result<Option<Self>, AttachError> {
            let link = dir.join(LINK);
            let journal = File::open(&link).map_err(absent)?;
            let target = fs::read_link(&link).map_err(absent)?;
            let pid = pid_of(&target)?;
            let daemon = pidfd::open(pid).map_err(absent)?;
            let reopened = File::open(&target).map_err(absent)?;
            if !same_file(&journal.metadata()?, &reopened.metadata()?) {
                return Ok(None);
            }
            let len = usize::try_from(sealed_len(&journal)?).unwrap_or(0);
            if len < CONTROL_BYTES {
                return Err(AttachError::Mismatch(Why::Layout));
            }
            let Some(bell) = Self::bell_of(dir, pid)? else {
                return Ok(None);
            };
            let punched_from = Self::punched_from(&journal, len)?;
            let mapped = Mapping::of(&journal, punched_from, Access::Read)?;
            if !Self::rings_for(&bell, &mapped) {
                return Ok(None);
            }
            Ok(Some(Self {
                mapped,
                arms: Self::version_of(&bell) == BELL_VERSION,
                bell,
                journal,
                daemon,
            }))
        }

        // a daemon that serves again in one process publishes the bell of its next journal under the same pid, between this follower's open of the journal and its read of the bell link: both are asked for the generation only once they are mapped, so a bell made for another journal is never waited on, and the attach looks again
        fn rings_for(bell: &Mapping, journal: &Mapping) -> bool {
            let rung = bell.atomic::<AtomicU64>(BELL_GENERATION_AT).load(SeqCst);
            rung == journal.load(GENERATION_AT, Width::Whole)
        }

        fn bell_of(dir: &Path, pid: u32) -> Result<Option<Mapping>, AttachError> {
            let link = dir.join(BELL_LINK);
            let target = fs::read_link(&link).map_err(absent)?;
            Self::bell_at(&link, &target, pid)
        }

        // the bell is opened for writing, so only by a path that was first seen to be a descriptor of the daemon; the link is then asked what it names, without an open, and a bell it no longer names was replaced while this follower attached
        fn bell_at(link: &Path, target: &Path, pid: u32) -> Result<Option<Mapping>, AttachError> {
            if pid_of(target)? != pid {
                return Ok(None);
            }
            let bell = OpenOptions::new()
                .read(true)
                .write(true)
                .open(target)
                .map_err(absent)?;
            if !same_file(&bell.metadata()?, &fs::metadata(link).map_err(absent)?) {
                return Ok(None);
            }
            if sealed_len(&bell)? < BELL_BYTES as u64 {
                return Err(AttachError::Mismatch(Why::Bell));
            }
            let bell = Mapping::of(&bell, BELL_BYTES, Access::ReadWrite)?;
            if !Self::rings_as_this_follower_parks(&bell) {
                return Err(AttachError::Mismatch(Why::Bell));
            }
            Ok(Some(bell))
        }

        fn never_shrinks(file: &File) -> bool {
            // SAFETY: the descriptor is open, and the call only reads its seals
            let seals = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GET_SEALS) };
            seals >= 0 && seals & libc::F_SEAL_SHRINK != 0
        }

        // the large area is punched as its slots are released, so it is read with `pread` and only what lies before it is mapped
        fn punched_from(journal: &File, len: usize) -> io::Result<usize> {
            let control = Mapping::of(journal, CONTROL_BYTES, Access::Read)?;
            let large_at = control.load(LARGE_AT_AT, Width::Whole);
            Ok(match control.load(OCTAVES_AT, Width::Half) {
                0 => len,
                _ => large_at.clamp(CONTROL_BYTES as u64, len as u64) as usize,
            })
        }

        fn version_of(bell: &Mapping) -> u32 {
            bell.atomic::<AtomicU32>(VERSION_AT).load(SeqCst)
        }

        fn rings_as_this_follower_parks(bell: &Mapping) -> bool {
            bell.atomic::<AtomicU64>(MAGIC_AT).load(SeqCst) == BELL_MAGIC
                && matches!(Self::version_of(bell), BELL_VERSION_FENCED | BELL_VERSION)
        }

        #[cfg(test)]
        pub(in crate::journal) fn pairs_the_bell_at(
            link: &Path,
            target: &Path,
            pid: u32,
        ) -> Result<bool, AttachError> {
            Self::bell_at(link, target, pid).map(|bell| bell.is_some())
        }

        #[cfg(test)]
        pub(in crate::journal) fn control_base(&self) -> (*mut libc::c_void, usize) {
            (self.mapped.base.as_ptr().cast(), CONTROL_BYTES)
        }

        #[cfg(test)]
        pub(in crate::journal) fn mapped_bytes(&self) -> usize {
            self.mapped.len
        }
    }

    impl SameBox {
        fn pread(&self, out: &mut Spare<'_>, at: u64) -> io::Result<usize> {
            let offset = libc::off_t::try_from(at).map_err(io::Error::other)?;
            let (to, room) = (out.next_write().cast(), out.remaining());
            // SAFETY: `to` addresses `room` writable bytes of the caller's buffer, and the descriptor is open for the life of `self`
            let read = unsafe { libc::pread(self.journal.as_raw_fd(), to, room, offset) };
            usize::try_from(read).map_err(|_| io::Error::last_os_error())
        }

        fn never_punched(&self, at: u64, len: usize) -> bool {
            self.mapped.covers(at, len)
        }

        fn read(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
            while out.remaining() > 0 {
                let from = at + out.filled() as u64;
                match self.pread(out, from) {
                    Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                    Ok(read) => {
                        // SAFETY: `pread` initialised the first `read` bytes at the next write position
                        unsafe { out.advance(read) }
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(error) => return Err(error),
                }
            }
            Ok(())
        }
    }

    impl Transport for SameBox {
        #[inline]
        fn load(&self, at: usize, width: Width) -> u64 {
            self.mapped.load(at, width)
        }

        #[inline]
        fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
            match self.never_punched(at, out.remaining()) {
                true => self.mapped.copy(at, out),
                false => self.read(at, out)?,
            }
            Ok(())
        }

        fn gone(&self) -> bool {
            pidfd::exited(&self.daemon)
        }

        #[inline]
        fn prefetch(&self, at: u64, len: usize) {
            if self.mapped.covers(at, len) {
                expect_reads(self.mapped.base.as_ptr().wrapping_add(at as usize), len);
            }
        }

        fn park(&self, seen: u64) -> Parked {
            let word = |at| self.bell.atomic::<AtomicU32>(at);
            let asked = Asked {
                futex: &Kernel,
                asked: word(ASKED_AT),
                served: word(SERVED_AT),
            };
            let armed = self.bell.atomic::<AtomicU64>(ARMED_AT);
            let arm = || !self.arms || arm(armed, &asked);
            match sleep_on(
                &Kernel,
                word(WAITING_AT),
                arm,
                &MappedHead(&self.mapped),
                seen,
            ) {
                Waited::TimedOut if pidfd::exited(&self.daemon) => Parked::Gone,
                Waited::TimedOut => Parked::TimedOut,
                Waited::Woken | Waited::Changed | Waited::Interrupted => Parked::Woken,
            }
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod stub {
    use {
        super::super::{
            AttachError, Parked,
            transport::{Spare, Transport, Width},
        },
        std::{io, path::Path},
    };

    enum Absent {}

    pub struct SameBox(Absent);

    impl SameBox {
        pub(in crate::journal) fn open(_dir: &Path) -> Result<Self, AttachError> {
            Err(AttachError::Io(io::Error::new(
                io::ErrorKind::Unsupported,
                "the same-box ring is Linux only",
            )))
        }
    }

    impl Transport for SameBox {
        fn load(&self, _at: usize, _width: Width) -> u64 {
            match self.0 {}
        }

        fn copy(&self, _at: u64, _out: &mut Spare<'_>) -> io::Result<()> {
            match self.0 {}
        }

        fn park(&self, _seen: u64) -> Parked {
            match self.0 {}
        }
    }
}
