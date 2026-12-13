use std::{io, os::fd::OwnedFd, path::Path};

const PROC_PREFIX: &str = "/proc/";
const DESCRIPTORS: &str = "fd";

/// The process whose descriptor a path names, when the path is `/proc/<pid>/fd/<fd>` and nothing else.
/// Both numbers are written in decimal digits only and fit a `u32`; a path with any other component, a `.` or a `..` among them, or with anything after the descriptor is refused, so the path a caller opens is in the descriptors of the process it watches.
pub(crate) fn owner_of(target: &Path) -> Option<u32> {
    let mut parts = target.to_str()?.strip_prefix(PROC_PREFIX)?.split('/');
    let pid = number(parts.next()?)?;
    (parts.next()? == DESCRIPTORS).then_some(())?;
    number(parts.next()?)?;
    parts.next().is_none().then_some(pid)
}

fn number(part: &str) -> Option<u32> {
    part.bytes()
        .all(|digit| digit.is_ascii_digit())
        .then_some(())?;
    part.parse().ok()
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_descriptor_path_names_its_process() {
        assert_eq!(owner_of(Path::new("/proc/4242/fd/9")), Some(4242));
        assert_eq!(owner_of(Path::new("/proc/4294967295/fd/0")), Some(u32::MAX));
    }

    #[test]
    fn a_path_that_is_more_or_less_than_a_descriptor_of_a_process_names_none() {
        for target in [
            "/proc/4242",
            "/proc/4242/",
            "/proc/4242/fd",
            "/proc/4242/fd/",
            "/proc/4242/fd/9/",
            "/proc/4242/fd/9/..",
            "/proc/4242/fd/9/../../../1/fd/0",
            "/proc/4242/fd/../root/etc/passwd",
            "/proc/4242/fd/../fd/9",
            "/proc/4242/./fd/9",
            "/proc/4242/../1/fd/9",
            "/proc//4242/fd/9",
            "/proc/4242//fd/9",
            "/proc/4242/task/4242/fd/9",
            "/proc/4242/fdinfo/9",
            "/proc/self/fd/9",
            "/proc/+4242/fd/9",
            "/proc/4242/fd/+9",
            "/proc/-1/fd/9",
            "/proc/4294967296/fd/9",
            "/proc/4242/fd/4294967296",
            "/proc/4242/fd/9x",
            "/proc/ 4242/fd/9",
            "proc/4242/fd/9",
            "/tmp/proc/4242/fd/9",
            "",
        ] {
            assert_eq!(owner_of(Path::new(target)), None, "{target:?}");
        }
    }
}
