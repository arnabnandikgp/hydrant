//! One accepted connection: the HTTP/2 keepalive settings, the limit on the wait for the client preface, and the wait for the peer to close after shutdown.

use {
    hydrant::acceptor::Occupancy,
    std::{
        cell::Cell,
        future::Future,
        io::{self, IoSlice},
        os::fd::{AsRawFd, RawFd},
        pin::Pin,
        rc::Rc,
        task::{Context, Poll, ready},
        time::Duration,
    },
    tokio::{
        io::{AsyncRead, AsyncWrite, ReadBuf},
        net::TcpStream,
        time::{Sleep, sleep},
    },
};

const CLIENT_PREFACE_LEN: usize = 24;
const DISCARD_BUFFER_LEN: usize = 4096;
/// The default for [`Keepalive::max_streams`].
pub const DEFAULT_MAX_STREAMS: u32 = 128;

/// A later version may add a setting: start from `default()` and change settings with the `with_` methods or by assigning the fields.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub struct Keepalive {
    /// How long a connection may be idle before the server sends it an HTTP/2 ping. Default 30 s.
    pub interval: Duration,
    /// How long the server waits for the answer to a ping before it closes the connection. Also the limit on the TLS handshake, on the arrival of the HTTP/2 client preface, and on the wait for the peer to close after shutdown. Default 10 s.
    pub timeout: Duration,
    /// The most streams one connection may have open at once. Default [`DEFAULT_MAX_STREAMS`].
    pub max_streams: u32,
}

impl Keepalive {
    /// Sets [`interval`](Self::interval).
    pub fn with_interval(self, interval: Duration) -> Self {
        Self { interval, ..self }
    }

    /// Sets [`timeout`](Self::timeout).
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self { timeout, ..self }
    }

    /// Sets [`max_streams`](Self::max_streams).
    pub fn with_max_streams(self, max_streams: u32) -> Self {
        Self {
            max_streams,
            ..self
        }
    }
}

impl Default for Keepalive {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(30),
            timeout: Duration::from_secs(10),
            max_streams: DEFAULT_MAX_STREAMS,
        }
    }
}

type Deadline = Pin<Box<Sleep>>;

#[derive(Clone, Default)]
pub(crate) struct Reset {
    own: Rc<Cell<bool>>,
    group: Option<Rc<Cell<bool>>>,
}

impl Reset {
    pub(crate) fn arm(&self) {
        self.own.set(true);
    }

    pub(crate) fn member(&self) -> Self {
        Self {
            own: Rc::default(),
            group: Some(Rc::clone(&self.own)),
        }
    }

    fn armed(&self) -> bool {
        self.own.get() || self.group.as_ref().is_some_and(|group| group.get())
    }
}

fn discard_unsent_bytes_on_close(descriptor: RawFd) {
    let discard = libc::linger {
        l_onoff: 1,
        l_linger: 0,
    };
    // SAFETY: the descriptor is open for the duration of the call and the option value is a live linger of the stated size
    unsafe {
        libc::setsockopt(
            descriptor,
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            (&raw const discard).cast(),
            size_of::<libc::linger>() as libc::socklen_t,
        );
    }
}

enum Phase {
    Handshaking {
        deadline: Deadline,
        preface_read: usize,
    },
    Open,
    Lingering {
        deadline: Deadline,
    },
}

/// A stream with the two waits of a served connection. Reads fail with `TimedOut` once the timeout passes before the 24 bytes of the HTTP/2 client preface were read. Shutdown closes the write side, then reads and discards what the peer still sends until the peer closes or the timeout passes again.
///
/// Public for the workspace's own use.
// closing a socket that holds unread bytes resets the peer and discards what it has not yet received
pub struct Connection<S = TcpStream> {
    stream: S,
    phase: Phase,
    timeout: Duration,
    _occupancy: Option<Occupancy>,
    reset: Option<(Reset, RawFd)>,
}

impl<S> Drop for Connection<S> {
    fn drop(&mut self) {
        if let Some((reset, descriptor)) = &self.reset
            && reset.armed()
        {
            discard_unsent_bytes_on_close(*descriptor);
        }
    }
}

impl<S> Connection<S> {
    /// Wraps `stream`. `timeout` bounds the wait for the preface, counted from this call, and the wait after shutdown. It starts a timer, so call it inside a tokio runtime.
    pub fn new(stream: S, timeout: Duration) -> Self {
        Self {
            stream,
            phase: Phase::Handshaking {
                deadline: Box::pin(sleep(timeout)),
                preface_read: 0,
            },
            timeout,
            _occupancy: None,
            reset: None,
        }
    }

    pub(crate) fn counted(mut self, occupancy: Occupancy) -> Self {
        self._occupancy = Some(occupancy);
        self
    }

    fn read_preface(&mut self, len: usize) {
        if let Phase::Handshaking { preface_read, .. } = &mut self.phase {
            *preface_read += len;
            if *preface_read >= CLIENT_PREFACE_LEN {
                self.phase = Phase::Open;
            }
        }
    }

    fn start_lingering(&mut self) {
        self.phase = Phase::Lingering {
            deadline: Box::pin(sleep(self.timeout)),
        };
    }
}

impl<S: AsRawFd> Connection<S> {
    pub(crate) fn resettable(mut self, reset: Reset) -> Self {
        self.reset = Some((reset, self.stream.as_raw_fd()));
        self
    }
}

impl<S: AsyncRead + Unpin> Connection<S> {
    fn poll_linger(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Phase::Lingering { deadline } = &mut self.phase else {
            return Poll::Ready(Ok(()));
        };
        if deadline.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Ok(()));
        }
        let mut scratch = [0; DISCARD_BUFFER_LEN];
        loop {
            let mut read = ReadBuf::new(&mut scratch);
            match ready!(Pin::new(&mut self.stream).poll_read(cx, &mut read)) {
                Ok(()) if !read.filled().is_empty() => {}
                _ => return Poll::Ready(Ok(())),
            }
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Connection<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if let Phase::Handshaking { deadline, .. } = &mut this.phase
            && deadline.as_mut().poll(cx).is_ready()
        {
            return Poll::Ready(Err(io::ErrorKind::TimedOut.into()));
        }
        let before = buf.filled().len();
        ready!(Pin::new(&mut this.stream).poll_read(cx, buf))?;
        this.read_preface(buf.filled().len() - before);
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin> AsyncWrite for Connection<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if !matches!(this.phase, Phase::Lingering { .. }) {
            ready!(Pin::new(&mut this.stream).poll_shutdown(cx))?;
            this.start_lingering();
        }
        this.poll_linger(cx)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::future::poll_fn,
        tokio::{
            io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex},
            net::{TcpListener, TcpStream},
            time::timeout,
        },
    };

    const SILENCE_LIMIT: Duration = Duration::from_secs(5);

    async fn connected_pair() -> (TcpStream, Connection) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let served = Connection::new(listener.accept().await.unwrap().0, SILENCE_LIMIT);
        (client, served)
    }

    #[tokio::test]
    async fn shutdown_waits_for_the_peer_to_close_and_reads_what_it_sent() {
        let (mut client, mut served) = connected_pair().await;
        served.write_all(b"status").await.unwrap();
        client.write_all(b"window update").await.unwrap();

        let lingering = poll_fn(|cx| Pin::new(&mut served).poll_shutdown(cx));
        tokio::pin!(lingering);
        assert!(
            timeout(Duration::from_millis(100), &mut lingering)
                .await
                .is_err()
        );

        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, b"status");
        drop(client);
        timeout(Duration::from_secs(1), lingering)
            .await
            .unwrap()
            .unwrap();
    }

    fn shut_down(
        connection: &mut Connection<DuplexStream>,
    ) -> impl Future<Output = io::Result<()>> {
        poll_fn(|cx| Pin::new(&mut *connection).poll_shutdown(cx))
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_peer_is_released_when_the_linger_deadline_expires() {
        let (_peer, stream) = duplex(1024);
        let mut connection = Connection::new(stream, SILENCE_LIMIT);
        connection.read_preface(CLIENT_PREFACE_LEN);

        let lingering = shut_down(&mut connection);
        tokio::pin!(lingering);
        assert!(
            timeout(SILENCE_LIMIT - Duration::from_millis(1), &mut lingering)
                .await
                .is_err()
        );
        timeout(Duration::from_millis(2), lingering)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_never_sends_the_preface_times_out_the_read() {
        let (_peer, stream) = duplex(1024);
        let mut connection = Connection::new(stream, SILENCE_LIMIT);
        let mut buf = [0; 16];

        let error = connection.read(&mut buf).await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test(start_paused = true)]
    async fn the_handshake_deadline_is_disarmed_once_the_preface_is_read() {
        let (mut peer, stream) = duplex(1024);
        let mut connection = Connection::new(stream, SILENCE_LIMIT);
        peer.write_all(&[0; CLIENT_PREFACE_LEN]).await.unwrap();
        let mut preface = [0; CLIENT_PREFACE_LEN];
        connection.read_exact(&mut preface).await.unwrap();

        let mut buf = [0; 16];
        let silent = timeout(SILENCE_LIMIT * 10, connection.read(&mut buf)).await;

        assert!(silent.is_err());
    }
}
