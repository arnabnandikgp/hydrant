use std::{
    ffi::c_int,
    io,
    net::{TcpStream, ToSocketAddrs},
    os::fd::{AsRawFd, RawFd},
    time::Duration,
};

const ON: c_int = 1;
const IDLE_SECS: c_int = 1;
const INTERVAL_SECS: c_int = 1;
const PROBES: c_int = 3;
const MILLIS_PER_SEC: c_int = 1000;
const UNANSWERED_MILLIS: c_int = (IDLE_SECS + INTERVAL_SECS * PROBES) * MILLIS_PER_SEC;

pub(super) trait Watched {
    fn watch(&self) -> io::Result<()>;
}

impl Watched for TcpStream {
    fn watch(&self) -> io::Result<()> {
        let fd = self.as_raw_fd();
        set(fd, libc::SOL_SOCKET, libc::SO_KEEPALIVE, ON)?;
        set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPIDLE, IDLE_SECS)?;
        set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPINTVL, INTERVAL_SECS)?;
        set(fd, libc::IPPROTO_TCP, libc::TCP_KEEPCNT, PROBES)?;
        set(
            fd,
            libc::IPPROTO_TCP,
            libc::TCP_USER_TIMEOUT,
            UNANSWERED_MILLIS,
        )
    }
}

pub(super) fn dial(addr: impl ToSocketAddrs, within: Duration) -> io::Result<TcpStream> {
    let mut failed = io::Error::new(io::ErrorKind::InvalidInput, "no address to dial");
    for addr in addr.to_socket_addrs()? {
        match TcpStream::connect_timeout(&addr, within) {
            Ok(stream) => return guarded(stream, within),
            Err(error) => failed = error,
        }
    }
    Err(failed)
}

fn guarded(stream: TcpStream, within: Duration) -> io::Result<TcpStream> {
    stream.set_nodelay(true)?;
    stream.watch()?;
    stream.set_read_timeout(Some(within))?;
    stream.set_write_timeout(Some(within))?;
    Ok(stream)
}

fn set(fd: RawFd, level: c_int, option: c_int, value: c_int) -> io::Result<()> {
    // SAFETY: the option value is a live local of the length passed, on a descriptor the caller keeps open
    let set = unsafe {
        libc::setsockopt(
            fd,
            level,
            option,
            (&raw const value).cast(),
            size_of::<c_int>() as libc::socklen_t,
        )
    };
    match set {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}
