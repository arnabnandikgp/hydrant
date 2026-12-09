use {
    super::connection::{Connection, Keepalive, Reset},
    crate::quota::Permit,
    hydrant::acceptor::{DroppedConnections, Load},
    std::{
        io,
        net::{IpAddr, SocketAddr, TcpStream as StdTcpStream},
        os::unix::net::UnixStream as StdUnixStream,
        time::Duration,
    },
    tokio::net::{TcpStream, UnixStream},
};
#[cfg(target_os = "linux")]
use {super::tls::Handshake, hydrant::acceptor::Occupancy, rustls::ServerConfig, std::sync::Arc};

type Adopter = fn(StdTcpStream, Keepalive, &Load) -> io::Result<Connection>;

pub struct Admission {
    reset: Reset,
    pub keepalive: Keepalive,
    load: Load,
    pub dropped: DroppedConnections,
    adopt: Adopter,
}

impl Admission {
    pub fn new(keepalive: Keepalive, load: Load, dropped: DroppedConnections) -> Self {
        Self::adopting_with(keepalive, load, dropped, adopt)
    }

    fn adopting_with(
        keepalive: Keepalive,
        load: Load,
        dropped: DroppedConnections,
        adopt: Adopter,
    ) -> Self {
        Self {
            reset: Reset::default(),
            keepalive,
            load,
            dropped,
            adopt,
        }
    }

    pub fn admit(&self, stream: StdTcpStream) -> Option<Connection> {
        (self.adopt)(stream, self.keepalive, &self.load)
            .inspect_err(|_| self.dropped.record())
            .ok()
            .map(|connection| connection.resettable(self.reset.member()))
    }

    pub fn admit_unix(&self, stream: StdUnixStream) -> Option<Connection<UnixStream>> {
        adopt_unix(stream, self.keepalive, &self.load)
            .inspect_err(|_| self.dropped.record())
            .ok()
            .map(|connection| connection.resettable(self.reset.member()))
    }

    pub fn reset_admitted(&self) {
        self.reset.arm();
    }

    #[cfg(target_os = "linux")]
    pub fn handshake(
        &self,
        stream: StdTcpStream,
        config: Arc<ServerConfig>,
    ) -> Option<(Handshake, Occupancy, Reset)> {
        prepared(stream, self.keepalive)
            .and_then(|stream| Handshake::new(stream, config, self.keepalive.timeout))
            .inspect_err(|_| self.dropped.record())
            .ok()
            .map(|handshake| (handshake, self.load.occupy(), self.reset.member()))
    }
}

#[cfg(target_os = "linux")]
fn bound_unacknowledged_time(stream: &StdTcpStream, bound: Duration) {
    use std::os::fd::AsRawFd;
    let millis = libc::c_uint::try_from(bound.as_millis()).unwrap_or(libc::c_uint::MAX);
    // SAFETY: the descriptor is open for the borrow and the option value is a live c_uint of the stated size
    unsafe {
        libc::setsockopt(
            stream.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_USER_TIMEOUT,
            (&raw const millis).cast(),
            size_of::<libc::c_uint>() as libc::socklen_t,
        );
    }
}

#[cfg(not(target_os = "linux"))]
fn bound_unacknowledged_time(_: &StdTcpStream, _: Duration) {}

// sockets accepted by tokio are already non-blocking and into_std keeps the flag
fn prepared(stream: StdTcpStream, keepalive: Keepalive) -> io::Result<TcpStream> {
    stream.set_nodelay(true)?;
    bound_unacknowledged_time(&stream, keepalive.interval + keepalive.timeout);
    TcpStream::from_std(stream)
}

fn adopt(stream: StdTcpStream, keepalive: Keepalive, load: &Load) -> io::Result<Connection> {
    let connection = Connection::new(prepared(stream, keepalive)?, keepalive.timeout);
    Ok(connection.counted(load.occupy()))
}

fn adopt_unix(
    stream: StdUnixStream,
    keepalive: Keepalive,
    load: &Load,
) -> io::Result<Connection<UnixStream>> {
    stream.set_nonblocking(true)?;
    let connection = Connection::new(UnixStream::from_std(stream)?, keepalive.timeout);
    Ok(connection.counted(load.occupy()))
}

#[derive(Default)]
pub struct Peer {
    pub address: Option<SocketAddr>,
    pub held: Option<Permit<IpAddr>>,
}

#[cfg(test)]
mod tests {
    use {super::*, std::net::TcpListener};

    fn std_stream() -> StdTcpStream {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
        listener.accept().unwrap();
        client
    }

    fn refusing_adoption(_: StdTcpStream, _: Keepalive, _: &Load) -> io::Result<Connection> {
        Err(io::Error::other("refused"))
    }

    #[tokio::test]
    async fn a_failed_adoption_is_counted() {
        let dropped = DroppedConnections::default();
        let admission = Admission::adopting_with(
            Keepalive::default(),
            Load::default(),
            dropped.clone(),
            refusing_adoption,
        );

        let admitted = admission.admit(std_stream());

        assert!(admitted.is_none());
        assert_eq!(dropped.count(), 1);
    }

    #[tokio::test]
    async fn an_adopted_connection_occupies_its_shard_until_dropped() {
        let load = Load::default();
        let admission = Admission::new(
            Keepalive::default(),
            load.clone(),
            DroppedConnections::default(),
        );
        let client = std_stream();
        client.set_nonblocking(true).unwrap();

        let connection = admission.admit(client).unwrap();
        assert_eq!(load.open(), 1);
        drop(connection);

        assert_eq!(load.open(), 0);
    }
}
