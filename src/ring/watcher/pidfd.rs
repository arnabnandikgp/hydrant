use std::{io, os::fd::OwnedFd};

#[cfg(target_os = "linux")]
pub(crate) fn open(pid: u32) -> io::Result<OwnedFd> {
    use std::os::fd::FromRawFd;
    // SAFETY: pidfd_open takes two integers and returns a new descriptor or -1
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0) };
    if raw < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the kernel returned a new descriptor that nothing else owns
    Ok(unsafe { OwnedFd::from_raw_fd(raw as i32) })
}

#[cfg(target_os = "linux")]
pub(crate) fn exited(fd: &OwnedFd) -> bool {
    use std::os::fd::AsRawFd;
    let mut poll = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `poll` is one valid pollfd for the duration of the call
    unsafe { libc::poll(&mut poll, 1, 0) > 0 }
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn open(_pid: u32) -> io::Result<OwnedFd> {
    Err(io::ErrorKind::Unsupported.into())
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn exited(_fd: &OwnedFd) -> bool {
    false
}
