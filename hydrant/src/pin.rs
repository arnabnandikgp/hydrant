//! Pins a thread to a CPU.

use std::io;

/// Pins the calling thread to `cpu`, and does nothing for `None`.
///
/// A failure is not returned: a warning is written to standard error and the thread runs unpinned. That is the outcome for an index at or above `CPU_SETSIZE`, for a CPU outside the process's allowed set, and always off Linux.
pub fn current_thread(cpu: Option<usize>) {
    if let Some(cpu) = cpu
        && let Err(error) = pin_to(cpu)
    {
        eprintln!("warning: cannot pin thread to cpu {cpu}: {error}");
    }
}

#[cfg(target_os = "linux")]
fn pin_to(cpu: usize) -> io::Result<()> {
    if cpu >= libc::CPU_SETSIZE as usize {
        return Err(io::Error::other("cpu index out of range"));
    }
    // SAFETY: an all-zero cpu_set_t is the empty set
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    // SAFETY: `cpu` was checked to be below CPU_SETSIZE
    unsafe { libc::CPU_SET(cpu, &mut set) };
    // SAFETY: `set` is a live cpu_set_t of the size passed, and pid 0 names the calling thread
    match unsafe { libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_to(_cpu: usize) -> io::Result<()> {
    Err(io::Error::other(
        "thread pinning is only supported on linux",
    ))
}
