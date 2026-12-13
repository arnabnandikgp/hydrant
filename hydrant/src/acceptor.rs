//! Listening sockets and the task that hands accepted connections to shards.
//!
//! An [`Acceptor`] runs on one runtime and each [`Shard`](crate::shard::Shard) on its own, so a connection crosses as a standard-library stream, an [`Incoming`], that the shard registers with its own reactor.

use crate::shutdown::ShutdownSignal;
use std::{
    fmt, fs,
    future::Future,
    io,
    net::{SocketAddr, TcpListener as StdTcpListener, TcpStream as StdTcpStream},
    os::unix::{fs::PermissionsExt, net::UnixStream as StdUnixStream},
    path::PathBuf,
    pin::Pin,
    str::FromStr,
    sync::{
        Arc,
        atomic::{
            AtomicU64, AtomicUsize,
            Ordering::{AcqRel, Relaxed},
        },
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::{mpsc::UnboundedSender, oneshot},
    time::{Sleep, sleep},
};

const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);
const UNIX_PREFIX: &str = "unix://";
const SOCKET_MODE: u32 = 0o660;

/// Where a server listens: a TCP address or the path of a Unix socket.
///
/// It parses from `unix://` followed by a path that is not empty, or from a socket address, and displays in the same form.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Endpoint {
    /// A TCP socket address. Port 0 lets the system choose, and [`Bound::local`] names the port chosen.
    Tcp(SocketAddr),
    /// The path of a Unix stream socket.
    Unix(PathBuf),
}

/// A bound endpoint.
///
/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[non_exhaustive]
pub struct Bound {
    /// The endpoint the listener is bound to, with the port the system chose for port 0.
    pub local: Endpoint,
    /// The listening socket, for an [`Acceptor`].
    pub listener: Listener,
}

impl Endpoint {
    /// Binds and listens. A Unix path is unlinked first if it exists, its socket is given mode `0660`, and the file is removed when the [`Listener`] drops.
    ///
    /// # Errors
    ///
    /// The error of binding, of making the socket non-blocking or of setting the mode.
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime with I/O enabled, which the listener is registered with.
    pub fn bind(&self) -> io::Result<Bound> {
        match self {
            Self::Tcp(address) => bind_tcp(*address),
            Self::Unix(path) => bind_unix(path),
        }
    }
}

impl FromStr for Endpoint {
    type Err = ();

    fn from_str(text: &str) -> Result<Self, ()> {
        match text.strip_prefix(UNIX_PREFIX) {
            Some("") => Err(()),
            Some(path) => Ok(Self::Unix(PathBuf::from(path))),
            None => text.parse().map(Self::Tcp).map_err(drop),
        }
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(address) => write!(out, "{address}"),
            Self::Unix(path) => write!(out, "{UNIX_PREFIX}{}", path.display()),
        }
    }
}

/// The error of a listener that could not be bound, naming the address it was
/// asked for: a daemon binds several, and the kernel's text names none.
pub fn naming(address: &dyn fmt::Display, error: io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("cannot listen on {address}: {error}"))
}

fn bind_tcp(address: SocketAddr) -> io::Result<Bound> {
    let listener = StdTcpListener::bind(address).map_err(|error| naming(&address, error))?;
    listener.set_nonblocking(true)?;
    Ok(Bound {
        local: Endpoint::Tcp(listener.local_addr()?),
        listener: Listener {
            accepting: Accepting::Tcp(TcpListener::from_std(listener)?),
            _file: None,
        },
    })
}

fn bind_unix(path: &PathBuf) -> io::Result<Bound> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    let listener = UnixListener::bind(path).map_err(|error| naming(&path.display(), error))?;
    let file = SocketFile(path.clone());
    fs::set_permissions(path, fs::Permissions::from_mode(SOCKET_MODE))?;
    Ok(Bound {
        local: Endpoint::Unix(path.clone()),
        listener: Listener {
            accepting: Accepting::Unix(listener),
            _file: Some(file),
        },
    })
}

struct SocketFile(PathBuf);

impl Drop for SocketFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// The number of connections a shard has open, shared between the shard, which counts, and the acceptor, which reads it to choose a shard.
#[derive(Clone, Default)]
pub struct Load(Arc<AtomicUsize>);

impl Load {
    /// The connections open now.
    pub fn open(&self) -> usize {
        self.0.load(Relaxed)
    }

    /// Counts one connection until the value returned drops.
    pub fn occupy(&self) -> Occupancy {
        self.0.fetch_add(1, AcqRel);
        Occupancy(self.clone())
    }
}

/// One open connection in a [`Load`]: dropping it counts the connection out.
pub struct Occupancy(Load);

impl Drop for Occupancy {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, AcqRel);
    }
}

/// A count of connections that were accepted and then dropped because no shard took them. Clones share the count.
#[derive(Clone, Default)]
pub struct DroppedConnections(Arc<AtomicU64>);

impl DroppedConnections {
    /// Counts one dropped connection.
    pub fn record(&self) {
        self.0.fetch_add(1, Relaxed);
    }

    /// The connections dropped so far.
    pub fn count(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

/// An accepted connection, taken out of the acceptor's runtime as a non-blocking standard-library stream.
pub enum Incoming {
    /// A TCP connection.
    Tcp(StdTcpStream),
    /// A connection on a Unix socket.
    Unix(StdUnixStream),
}

enum Accepted {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl Accepted {
    fn into_incoming(self) -> io::Result<Incoming> {
        match self {
            Self::Tcp(stream) => stream.into_std().map(Incoming::Tcp),
            Self::Unix(stream) => stream.into_std().map(Incoming::Unix),
        }
    }
}

/// A listening socket, made by [`Endpoint::bind`].
pub struct Listener {
    accepting: Accepting,
    _file: Option<SocketFile>,
}

enum Accepting {
    Tcp(TcpListener),
    Unix(UnixListener),
}

impl Listener {
    fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<Accepted>> {
        match &self.accepting {
            Accepting::Tcp(listener) => listener
                .poll_accept(cx)
                .map_ok(|(stream, _)| Accepted::Tcp(stream)),
            Accepting::Unix(listener) => listener
                .poll_accept(cx)
                .map_ok(|(stream, _)| Accepted::Unix(stream)),
        }
    }
}

/// One shard as the acceptor sees it.
pub struct ShardSlot {
    /// Where the acceptor sends the connections it gives the shard. A closed channel counts the connection as dropped.
    pub connections: UnboundedSender<Incoming>,
    /// The shard's count of open connections.
    pub load: Load,
}

fn raise_descriptor_limit() -> io::Result<()> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `limit` is a live rlimit the kernel fills in
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(io::Error::last_os_error());
    }
    limit.rlim_cur = limit.rlim_max;
    // SAFETY: `limit` is a live, initialised rlimit
    match unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) } {
        0 => Ok(()),
        _ => Err(io::Error::last_os_error()),
    }
}

fn least_loaded(loads: &[usize], start: usize) -> usize {
    (0..loads.len())
        .map(|offset| (start + offset) % loads.len())
        .min_by_key(|&shard| loads[shard])
        .unwrap_or_default()
}

fn is_connection_scoped(error: &io::Error) -> bool {
    matches!(
        error.raw_os_error(),
        Some(libc::ECONNABORTED | libc::ECONNRESET | libc::EINTR)
    )
}

enum Listening {
    Accepting,
    BackingOff(Pin<Box<Sleep>>),
}

/// A future that accepts on every listener and hands each connection to the shard with the fewest open, until the shutdown signal is requested.
///
/// Shards with equally few are taken in turn. An error of `accept` that is not of one connection, such as a process out of descriptors, pauses accepting for 100 ms.
pub struct Acceptor {
    listeners: Vec<Listener>,
    shards: Vec<ShardSlot>,
    next: usize,
    stop: oneshot::Receiver<()>,
    state: Listening,
    dropped: DroppedConnections,
}

impl Acceptor {
    /// An acceptor over `listeners` for `shards`, which counts in `dropped` each connection it accepts and cannot hand over.
    ///
    /// It raises the soft limit on open descriptors of the process to the hard one, and ignores a failure to.
    pub fn new(
        listeners: Vec<Listener>,
        shards: Vec<ShardSlot>,
        stop: ShutdownSignal,
        dropped: DroppedConnections,
    ) -> Self {
        let _ = raise_descriptor_limit();
        Self {
            listeners,
            shards,
            next: 0,
            stop: stop.notified(),
            state: Listening::Accepting,
            dropped,
        }
    }

    fn hand_over(&mut self, stream: Accepted) {
        let loads: Vec<usize> = self.shards.iter().map(|shard| shard.load.open()).collect();
        let shard = self.shards.get(least_loaded(&loads, self.next));
        self.next = self.next.wrapping_add(1);
        let delivered = shard
            .zip(stream.into_incoming().ok())
            .and_then(|(shard, stream)| shard.connections.send(stream).ok());
        if delivered.is_none() {
            self.dropped.record();
        }
    }

    fn fail(&mut self, error: &io::Error) {
        if !is_connection_scoped(error) {
            self.back_off();
        }
    }

    fn back_off(&mut self) {
        self.state = Listening::BackingOff(Box::pin(sleep(ACCEPT_BACKOFF)));
    }

    fn poll_listeners(&self, cx: &mut Context<'_>) -> Poll<io::Result<Accepted>> {
        self.listeners
            .iter()
            .find_map(|listener| match listener.poll_accept(cx) {
                Poll::Ready(accepted) => Some(Poll::Ready(accepted)),
                Poll::Pending => None,
            })
            .unwrap_or(Poll::Pending)
    }
}

impl Future for Acceptor {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if Pin::new(&mut self.stop).poll(cx).is_ready() {
            return Poll::Ready(());
        }
        loop {
            if let Listening::BackingOff(pause) = &mut self.state {
                if pause.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                self.state = Listening::Accepting;
            }
            match self.poll_listeners(cx) {
                Poll::Ready(Ok(stream)) => self.hand_over(stream),
                Poll::Ready(Err(error)) => self.fail(&error),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::shutdown::Trigger,
        tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel},
    };

    struct Harness {
        address: SocketAddr,
        receivers: Vec<UnboundedReceiver<Incoming>>,
        loads: Vec<Load>,
        dropped: DroppedConnections,
        _stop: Trigger,
    }

    impl Harness {
        async fn start(shards: usize) -> Self {
            let (mut slots, mut receivers, mut loads) = (Vec::new(), Vec::new(), Vec::new());
            for _ in 0..shards {
                let (connections, receiver) = unbounded_channel();
                let load = Load::default();
                slots.push(ShardSlot {
                    connections,
                    load: load.clone(),
                });
                receivers.push(receiver);
                loads.push(load);
            }
            let (stopped, stop) = ShutdownSignal::manual();
            let dropped = DroppedConnections::default();
            let (address, listener) = loopback();
            tokio::spawn(Acceptor::new(
                vec![listener],
                slots,
                stopped,
                dropped.clone(),
            ));
            Self {
                address,
                receivers,
                loads,
                dropped,
                _stop: stop,
            }
        }

        fn connect(&self) -> StdTcpStream {
            StdTcpStream::connect(self.address).unwrap()
        }

        async fn handed_to(&mut self, shard: usize, count: usize) {
            for _ in 0..count {
                self.receivers[shard].recv().await.unwrap();
            }
        }
    }

    fn loopback() -> (SocketAddr, Listener) {
        let bound = "127.0.0.1:0".parse::<Endpoint>().unwrap().bind().unwrap();
        let Endpoint::Tcp(address) = bound.local else {
            unreachable!("a TCP endpoint binds to a TCP address")
        };
        (address, bound.listener)
    }

    #[test]
    fn unix_paths_and_socket_addresses_parse_and_print_back() {
        for text in ["unix:///run/hydrant.sock", "127.0.0.1:10000"] {
            assert_eq!(text.parse::<Endpoint>().unwrap().to_string(), text);
        }
        for text in ["unix://", "localhost", "/run/hydrant.sock"] {
            assert!(text.parse::<Endpoint>().is_err());
        }
    }

    #[tokio::test]
    async fn connections_on_every_listener_reach_the_shards() {
        let path = std::env::temp_dir().join(format!("hydrant-acceptor-{}", std::process::id()));
        let (address, tcp) = loopback();
        let unix = Endpoint::Unix(path.clone()).bind().unwrap().listener;
        let (connections, mut receiver) = unbounded_channel();
        let slot = ShardSlot {
            connections,
            load: Load::default(),
        };
        let (stopped, _stop) = ShutdownSignal::manual();
        let listeners = vec![tcp, unix];
        tokio::spawn(Acceptor::new(
            listeners,
            vec![slot],
            stopped,
            DroppedConnections::default(),
        ));

        let _tcp_client = StdTcpStream::connect(address).unwrap();
        let _unix_client = StdUnixStream::connect(&path).unwrap();
        let mut arrived = [
            receiver.recv().await.unwrap(),
            receiver.recv().await.unwrap(),
        ];
        arrived.sort_by_key(|incoming| matches!(incoming, Incoming::Unix(_)));

        assert!(matches!(arrived, [Incoming::Tcp(_), Incoming::Unix(_)]));
    }

    #[test]
    fn only_connection_scoped_errors_skip_the_back_off() {
        for code in [libc::ECONNABORTED, libc::ECONNRESET, libc::EINTR] {
            assert!(is_connection_scoped(&io::Error::from_raw_os_error(code)));
        }
        for code in [libc::EMFILE, libc::ENFILE, libc::ENOMEM] {
            assert!(!is_connection_scoped(&io::Error::from_raw_os_error(code)));
        }
    }

    #[tokio::test]
    async fn a_connection_that_cannot_be_handed_over_is_counted() {
        let mut harness = Harness::start(1).await;
        harness.receivers.clear();
        let _client = harness.connect();

        while harness.dropped.count() == 0 {
            tokio::task::yield_now().await;
        }

        assert_eq!(harness.dropped.count(), 1);
    }

    #[tokio::test]
    async fn a_connection_accepted_with_no_shard_to_take_it_is_counted_and_the_next_one_too() {
        let harness = Harness::start(0).await;
        let _first = harness.connect();
        let _second = harness.connect();

        while harness.dropped.count() < 2 {
            tokio::task::yield_now().await;
        }

        assert_eq!(harness.dropped.count(), 2);
    }

    #[tokio::test]
    async fn connections_go_to_the_shard_with_the_fewest_open() {
        let mut harness = Harness::start(2).await;
        let _busy = harness.loads[0].occupy();
        let _first = harness.connect();
        let _second = harness.connect();

        harness.handed_to(1, 2).await;

        assert!(harness.receivers[0].try_recv().is_err());
    }

    #[test]
    fn ties_rotate_from_the_starting_shard_and_the_least_loaded_wins() {
        assert_eq!(least_loaded(&[3, 1, 2], 0), 1);
        assert_eq!(least_loaded(&[0, 0, 0], 2), 2);
        assert_eq!(least_loaded(&[1, 0, 0], 0), 1);
    }

    #[test]
    fn an_occupancy_counts_until_it_is_dropped() {
        let load = Load::default();
        let first = load.occupy();
        let _second = load.occupy();
        assert_eq!(load.open(), 2);
        drop(first);
        assert_eq!(load.open(), 1);
    }
}
