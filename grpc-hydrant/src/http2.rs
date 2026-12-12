//! Serving HTTP/2 on one connection.

use {
    super::connection::Keepalive,
    crate::streams::Streams,
    http_body::Body,
    hyper::{
        body::Incoming,
        rt::Executor,
        server::conn::http2::{Builder, Connection as Http2Connection},
        service::HttpService,
    },
    hyper_util::rt::{TokioIo, TokioTimer},
    std::{
        error::Error,
        future::Future,
        pin::Pin,
        task::{Context, Poll},
    },
    tokio::{
        io::{AsyncRead, AsyncWrite},
        sync::watch,
        task::spawn_local,
    },
    tokio_stream::{Stream, wrappers::WatchStream},
};

#[derive(Clone, Default)]
pub(crate) struct LocalExec(Streams);

impl<F: Future + 'static> Executor<F> for LocalExec {
    fn execute(&self, future: F) {
        self.0.spawned(spawn_local(future).abort_handle());
    }
}

impl Keepalive {
    fn http2_builder(&self, exec: LocalExec) -> Builder<LocalExec> {
        let mut builder = Builder::new(exec);
        builder
            .timer(TokioTimer::new())
            .keep_alive_interval(self.interval)
            .keep_alive_timeout(self.timeout)
            .max_concurrent_streams(self.max_streams);
        builder
    }
}

/// The future that serves HTTP/2 on one connection until the connection ends. It spawns each stream as a local task, so it must run inside a tokio `LocalSet`.
///
/// Public for the workspace's own use.
pub struct Served<I, S>
where
    S: HttpService<Incoming>,
{
    connection: Pin<Box<Http2Connection<TokioIo<I>, S, LocalExec>>>,
    drain: WatchStream<()>,
    draining: Draining,
    retired: WatchStream<()>,
}

#[cfg(target_os = "linux")]
pub(crate) struct Retiring(watch::Sender<()>);

#[cfg(target_os = "linux")]
impl Retiring {
    pub(crate) fn new() -> Self {
        Self(watch::channel(()).0)
    }

    pub(crate) fn retire(&self) {
        let _ = self.0.send(());
    }
}

#[derive(PartialEq)]
enum Draining {
    Not,
    Started,
}

impl<I, S> Served<I, S>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
    S: HttpService<Incoming> + 'static,
    S::ResBody: 'static,
    <S::ResBody as Body>::Error: Into<Box<dyn Error + Send + Sync>>,
{
    /// Serves `service` on `io` with the settings of `keepalive`, tracking the streams it opens in `streams`. A change of `drain`, or the drop of its sender, starts a graceful shutdown: no new stream is accepted and the connection ends when the open ones have.
    pub fn new(
        io: I,
        service: S,
        streams: Streams,
        keepalive: Keepalive,
        drain: watch::Receiver<()>,
    ) -> Self {
        Self {
            connection: Box::pin(
                keepalive
                    .http2_builder(LocalExec(streams))
                    .serve_connection(TokioIo::new(io), service),
            ),
            drain: WatchStream::from_changes(drain),
            draining: Draining::Not,
            retired: WatchStream::from_changes(watch::channel(()).1),
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn retirable(mut self, retiring: &Retiring) -> Self {
        self.retired = WatchStream::from_changes(retiring.0.subscribe());
        self
    }

    fn drain_gracefully(&mut self) {
        if self.draining == Draining::Not {
            self.connection.as_mut().graceful_shutdown();
            self.draining = Draining::Started;
        }
    }
}

impl<I, S> Future for Served<I, S>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
    S: HttpService<Incoming> + 'static,
    S::ResBody: 'static,
    <S::ResBody as Body>::Error: Into<Box<dyn Error + Send + Sync>>,
{
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        if let Poll::Ready(Some(())) = Pin::new(&mut this.retired).poll_next(cx) {
            this.drain_gracefully();
        }
        if this.draining == Draining::Not && Pin::new(&mut this.drain).poll_next(cx).is_ready() {
            this.drain_gracefully();
        }
        this.connection.as_mut().poll(cx).map(|_| ())
    }
}
