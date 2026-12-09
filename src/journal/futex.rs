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
    fn wait(&self, word: &AtomicU32, expected: u32, timeout: Option<Duration>) -> Waited;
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

    fn wait(&self, word: &AtomicU32, expected: u32, timeout: Option<Duration>) -> Waited {
        let limit = timeout.map(|timeout| libc::timespec {
            tv_sec: timeout.as_secs() as libc::time_t,
            tv_nsec: libc::c_long::from(timeout.subsec_nanos() as i32),
        });
        let limit = limit.as_ref().map_or(ptr::null(), ptr::from_ref);
        // SAFETY: the address is a live, aligned `u32` borrowed for the call, and `limit` is null or a timespec that outlives it
        let result = unsafe {
            libc::syscall(
                libc::SYS_futex,
                word.as_ptr(),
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

    fn wait(&self, _word: &AtomicU32, _expected: u32, timeout: Option<Duration>) -> Waited {
        std::thread::sleep(timeout.unwrap_or(crate::ring::reader::PARK));
        Waited::TimedOut
    }
}
