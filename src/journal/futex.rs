#[cfg(target_os = "linux")]
use std::io;
use std::{
    ptr,
    sync::atomic::{AtomicU32, AtomicU64},
    time::Duration,
};

pub(super) const ALL: u32 = i32::MAX as u32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) enum Waited {
    Woken,
    Changed,
    TimedOut,
    Interrupted,
}

pub(crate) trait Futex {
    fn wake(&self, word: &AtomicU32, count: u32) -> u32;

    /// Sleeps while the word at `word` equals `expected`. It takes an address and no reference to an atomic, because a follower waits on a word of memory it may only read.
    ///
    /// # Safety
    ///
    /// `word` is aligned and mapped for reading for the call, and whatever writes it concurrently does so atomically or from outside the Rust program.
    unsafe fn wait(&self, word: *const u32, expected: u32, timeout: Option<Duration>) -> Waited;
}

pub(crate) struct Kernel;

#[cfg(target_endian = "big")]
compile_error!(
    "the futex word of the journal is the low half of the head, which is its first four bytes only on little-endian targets"
);

pub(crate) fn low_half(head: &AtomicU64) -> &AtomicU32 {
    // SAFETY: an `AtomicU64` is eight-aligned, so its first four bytes are an aligned `u32`, which on a little-endian target is its low half
    unsafe { &*ptr::from_ref(head).cast::<AtomicU32>() }
}

#[cfg(target_os = "linux")]
impl Futex for Kernel {
    fn wake(&self, word: &AtomicU32, count: u32) -> u32 {
        // SAFETY: the address is a live, aligned `u32` borrowed for the call, and FUTEX_WAKE only reads it to find the queue
        let woken = unsafe {
            libc::syscall(
                libc::SYS_futex,
                word.as_ptr(),
                libc::FUTEX_WAKE,
                libc::c_long::from(count.min(ALL)),
                0,
                0,
                0,
            )
        };
        woken.max(0) as u32
    }

    unsafe fn wait(&self, word: *const u32, expected: u32, timeout: Option<Duration>) -> Waited {
        let limit = timeout.map(|timeout| libc::timespec {
            tv_sec: timeout.as_secs() as libc::time_t,
            tv_nsec: libc::c_long::from(timeout.subsec_nanos() as i32),
        });
        let limit = limit.as_ref().map_or(ptr::null(), ptr::from_ref);
        // SAFETY: the caller keeps the address an aligned `u32` mapped for reading for the call, which is all FUTEX_WAIT asks: the kernel only reads the word, and `limit` is null or a timespec that outlives the call
        let result = unsafe {
            libc::syscall(
                libc::SYS_futex,
                word,
                libc::FUTEX_WAIT,
                libc::c_long::from(expected),
                limit,
                0,
                0,
            )
        };
        match result {
            0 => Waited::Woken,
            _ => match io::Error::last_os_error().raw_os_error() {
                Some(libc::EAGAIN) => Waited::Changed,
                Some(libc::ETIMEDOUT) => Waited::TimedOut,
                _ => Waited::Interrupted,
            },
        }
    }
}

#[cfg(not(target_os = "linux"))]
impl Futex for Kernel {
    fn wake(&self, _word: &AtomicU32, _count: u32) -> u32 {
        0
    }

    unsafe fn wait(&self, _word: *const u32, _expected: u32, timeout: Option<Duration>) -> Waited {
        std::thread::sleep(timeout.unwrap_or(crate::ring::reader::PARK));
        Waited::TimedOut
    }
}

#[cfg(all(test, target_os = "linux", not(miri)))]
mod tests {
    use {
        super::*,
        std::{ptr, sync::atomic::Ordering::Relaxed, thread},
    };

    const LEN: usize = 4096;
    const VALUE: u32 = 7;
    const SHORT: Duration = Duration::from_millis(2);

    /// One page of a file mapped twice: for writing, as its writer has it, and for reading only, as a follower has the journal.
    struct Twice {
        written: *mut u32,
        read_only: *const u32,
    }

    // SAFETY: the mappings are shared memory that outlives the test's threads, written only through an atomic
    unsafe impl Sync for Twice {}

    impl Twice {
        fn mapped() -> Self {
            // SAFETY: the name is a C string and the flags are valid
            let file = unsafe { libc::memfd_create(c"futex".as_ptr(), libc::MFD_CLOEXEC) };
            assert!(file >= 0);
            // SAFETY: the descriptor was just made
            assert_eq!(unsafe { libc::ftruncate(file, LEN as libc::off_t) }, 0);
            let mapping = |protection| {
                // SAFETY: a fresh shared mapping of one page of the descriptor that aliases no Rust memory
                let mapped = unsafe {
                    libc::mmap(ptr::null_mut(), LEN, protection, libc::MAP_SHARED, file, 0)
                };
                assert_ne!(mapped, libc::MAP_FAILED);
                mapped.cast::<u32>()
            };
            let twice = Self {
                written: mapping(libc::PROT_READ | libc::PROT_WRITE),
                read_only: mapping(libc::PROT_READ),
            };
            // SAFETY: the mappings keep the file, and the descriptor is not used again
            unsafe { libc::close(file) };
            twice.word().store(VALUE, Relaxed);
            twice
        }

        fn read_only(&self) -> *const u32 {
            self.read_only
        }

        fn word(&self) -> &AtomicU32 {
            // SAFETY: the page is mapped for reading and writing until the test ends, and a page is aligned for the word
            unsafe { AtomicU32::from_ptr(self.written) }
        }
    }

    #[test]
    fn a_wait_on_a_word_that_may_only_be_read_sees_its_value_times_out_and_is_woken_by_its_writer()
    {
        let twice = Twice::mapped();

        // SAFETY: the word is the first of a page mapped for reading until the test ends, and its writer stores atomically
        let (changed, timed_out) = unsafe {
            (
                Kernel.wait(twice.read_only(), VALUE + 1, Some(SHORT)),
                Kernel.wait(twice.read_only(), VALUE, Some(SHORT)),
            )
        };
        assert_eq!(changed, Waited::Changed);
        assert_eq!(timed_out, Waited::TimedOut);

        thread::scope(|scope| {
            // SAFETY: as above
            let sleeper = scope.spawn(|| unsafe { Kernel.wait(twice.read_only(), VALUE, None) });
            while Kernel.wake(twice.word(), 1) == 0 {
                thread::yield_now();
            }
            assert_eq!(sleeper.join().unwrap(), Waited::Woken);
        });
    }
}
