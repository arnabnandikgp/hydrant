#[cfg(target_os = "linux")]
mod tls;

use {
    super::{Tls, drain::Drain},
    crate::{
        admission::{Admission, Peer},
        connection::{Connection, Keepalive},
        http2::Served,
        protocol::{Meta, Protocol},
        service::{Service, ServicePolicy},
        streams::Streams,
    },
    hydrant::{
        acceptor::{DroppedConnections, Incoming as Accepted, Load},
        journal::Port,
        pin,
        shard::{Shard, ShardReport, Tick},
        shutdown::ShutdownSignal,
    },
    std::{
        convert::Infallible,
        future::Future,
        io,
        net::{SocketAddr, TcpStream as StdTcpStream},
        os::unix::net::UnixStream as StdUnixStream,
        pin::Pin,
        task::{Context, Poll},
        thread::{self, JoinHandle},
        time::Duration,
    },
    tokio::{
        io::{AsyncRead, AsyncWrite},
        runtime::{Builder, Runtime},
        sync::{
            mpsc::UnboundedReceiver,
            oneshot::{self, Receiver},
            watch,
        },
        task::{JoinSet, LocalSet, spawn_local},
    },
};

#[derive(Clone)]
pub struct ShardPolicy<L> {
    pub service: ServicePolicy<L>,
    pub ping_interval: Duration,
    pub drain: Duration,
    pub keepalive: Keepalive,
    pub tls: Tls,
    pub dropped: DroppedConnections,
    pub shutdown: ShutdownSignal,
}

pub struct ShardThread<P: Protocol> {
    pub port: Port<Meta<P>>,
    pub load: Load,
    pub connections: UnboundedReceiver<Accepted>,
    pub policy: ShardPolicy<P::Limits>,
}

pub fn spawn<P: Protocol>(
    index: usize,
    cpu: Option<usize>,
    thread_state: ShardThread<P>,
) -> io::Result<JoinHandle<io::Result<ShardReport>>> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    thread::Builder::new()
        .name(format!("hydrant-shard-{index}"))
        .spawn(move || {
            pin::current_thread(cpu);
            serve_on(LocalSet::new(), runtime, thread_state)
        })
}

fn serve_on<P: Protocol>(
    local: LocalSet,
    runtime: Runtime,
    thread: ShardThread<P>,
) -> io::Result<ShardReport> {
    let report = local.block_on(&runtime, serve(thread));
    // bodies and sessions hold the journal, so they are dropped only after every connection has been reset
    drop(local);
    report
}

async fn serve<P: Protocol>(thread: ShardThread<P>) -> io::Result<ShardReport> {
    let ShardThread {
        port,
        load,
        connections,
        policy,
    } = thread;
    let (shard, opener) =
        Shard::ticking(port, P::Router::default(), Tick::new(policy.ping_interval));
    let (finished, drained) = oneshot::channel();
    let (ended, shard_ended) = oneshot::channel();
    let running = spawn_local(async move {
        let report = shard.await;
        let _ = finished.send(());
        let _ = ended.send(());
        report
    });
    let (shutdown, drain) = (policy.shutdown.clone(), policy.drain);
    let serving = ShardConnections::<P> {
        service: Service::new(opener, policy.service.clone()),
        admission: Admission::new(policy.keepalive, load, policy.dropped.clone()),
        policy,
        connections,
        drained: Some(drained),
        drain: watch::channel(()).0,
        tasks: JoinSet::new(),
        intaking: Intaking::Open,
    };
    let Ok(()) = Drain::new(serving, shard_ended, shutdown, drain).await;
    running.await.map_err(io::Error::other)
}

enum Intaking {
    Open,
    Closed,
}

pub struct ShardConnections<P: Protocol> {
    service: Service<P>,
    policy: ShardPolicy<P::Limits>,
    admission: Admission,
    connections: UnboundedReceiver<Accepted>,
    drained: Option<Receiver<()>>,
    drain: watch::Sender<()>,
    tasks: JoinSet<()>,
    intaking: Intaking,
}

impl<P: Protocol> Unpin for ShardConnections<P> {}

impl<P: Protocol> ShardConnections<P> {
    pub fn abort(&mut self) {
        self.admission.reset_admitted();
        self.intaking = Intaking::Closed;
        self.connections.close();
        self.tasks.abort_all();
    }

    fn spawn<I: AsyncRead + AsyncWrite + Unpin + 'static>(
        &mut self,
        connection: Connection<I>,
        peer: Peer,
    ) {
        let streams = Streams::default();
        let served = Served::new(
            connection,
            self.connection_service(&streams, peer.address),
            streams,
            self.policy.keepalive,
            self.drain.subscribe(),
        );
        self.tasks.spawn_local(async move {
            let _held = peer.held;
            served.await;
        });
    }

    fn connection_service(&self, streams: &Streams, address: Option<SocketAddr>) -> Service<P> {
        self.service.clone().serving(address, streams.clone())
    }

    fn admit_tcp(&mut self, stream: StdTcpStream) {
        let address = stream.peer_addr().ok();
        let Ok(held) = self
            .policy
            .service
            .quotas
            .connection(address.map(|address| address.ip()))
        else {
            self.admission.dropped.record();
            return;
        };
        self.admit_secured(stream, Peer { address, held });
    }

    #[cfg(not(target_os = "linux"))]
    fn admit_secured(&mut self, stream: StdTcpStream, peer: Peer) {
        let super::PlainOnly = self.policy.tls;
        self.admit_plain(stream, peer);
    }

    fn admit_plain(&mut self, stream: StdTcpStream, peer: Peer) {
        if let Some(connection) = self.admission.admit(stream) {
            self.spawn(connection, peer);
        }
    }

    fn admit_unix(&mut self, stream: StdUnixStream) {
        if let Some(connection) = self.admission.admit_unix(stream) {
            self.spawn(connection, Peer::default());
        }
    }

    fn poll_drained(&mut self, cx: &mut Context<'_>) {
        let Some(drained) = &mut self.drained else {
            return;
        };
        if Pin::new(drained).poll(cx).is_ready() {
            self.drained = None;
            self.intaking = Intaking::Closed;
            self.connections.close();
            let _ = self.drain.send(());
        }
    }

    fn poll_intake(&mut self, cx: &mut Context<'_>) {
        while let Poll::Ready(next) = self.connections.poll_recv(cx) {
            match next {
                Some(Accepted::Tcp(stream)) => self.admit_tcp(stream),
                Some(Accepted::Unix(stream)) => self.admit_unix(stream),
                None => {
                    self.intaking = Intaking::Closed;
                    return;
                }
            }
        }
    }
}

impl<P: Protocol> Future for ShardConnections<P> {
    type Output = Result<(), Infallible>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        this.poll_drained(cx);
        if matches!(this.intaking, Intaking::Open) {
            this.poll_intake(cx);
        }
        while let Poll::Ready(Some(_)) = this.tasks.poll_join_next(cx) {}
        match this.intaking {
            Intaking::Closed if this.tasks.is_empty() => Poll::Ready(Ok(())),
            _ => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{metrics::Subscribers, quota::Quotas, testing::Echo},
        bytes::Bytes,
        http_body::{Body, Frame},
        hydrant::{
            journal::{JournalConfig, Opened, open},
            shard::Evict,
            shutdown::ShutdownSignal,
        },
        hyper::body::Incoming,
        std::{
            cell::Cell,
            io::{Read, Write},
            net::TcpListener,
            rc::Rc,
            sync::{
                Arc, Mutex,
                atomic::{AtomicBool, Ordering::Relaxed},
            },
            thread,
            time::Instant,
        },
        tokio::sync::mpsc::unbounded_channel,
    };

    const PING_INTERVAL: Duration = Duration::from_secs(10);
    const MESSAGE_BYTES: usize = 4 << 20;

    const FREE: Duration = Duration::from_millis(1_500);
    const DRAIN: Duration = Duration::from_millis(50);
    const KEEPALIVE_TIMEOUT: Duration = Duration::from_millis(100);
    const RESET_MARGIN: Duration = Duration::from_millis(600);
    const CLIENT_PATIENCE: Duration = Duration::from_secs(5);
    const HTTP2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
    const SETTINGS: u8 = 4;
    const HEADERS: u8 = 1;
    const END_HEADERS: u8 = 4;
    const FIRST_STREAM: u32 = 1;
    const METHOD_POST: u8 = 0x83;
    const SCHEME_HTTP: u8 = 0x86;
    const NAME_PATH: u8 = 0x04;
    const NAME_AUTHORITY: u8 = 0x01;
    const NAME_CONTENT_TYPE: [u8; 2] = [0x0f, 0x10];
    const NEW_NAME: u8 = 0x00;
    const STREAM_SETTLE: Duration = Duration::from_millis(300);
    const JOURNAL_BUDGET: usize = 64 << 20;
    const _: () = assert!(
        DRAIN.as_millis() + KEEPALIVE_TIMEOUT.as_millis() + RESET_MARGIN.as_millis()
            < FREE.as_millis()
    );

    struct SlowFree(Arc<Mutex<Option<Instant>>>);

    impl Drop for SlowFree {
        fn drop(&mut self) {
            *self.0.lock().unwrap() = Some(Instant::now());
            thread::sleep(FREE);
        }
    }

    fn shard_thread(
        connections: UnboundedReceiver<Accepted>,
        load: Load,
        shutdown: ShutdownSignal,
    ) -> (ShardThread<Echo>, hydrant::journal::Writer<()>) {
        let Opened {
            writer, mut ports, ..
        } = open::<()>(
            JournalConfig::default()
                .with_budget(JOURNAL_BUDGET)
                .with_ports(1),
        )
        .unwrap();
        let keepalive = Keepalive {
            timeout: KEEPALIVE_TIMEOUT,
            ..Keepalive::default()
        };
        let thread = ShardThread {
            port: ports.remove(0),
            load,
            connections,
            policy: ShardPolicy {
                service: ServicePolicy {
                    subscribers: Subscribers::default(),
                    limits: (),
                    message_bytes: MESSAGE_BYTES,
                    token: None,
                    quotas: Quotas::default(),
                },
                ping_interval: PING_INTERVAL,
                drain: DRAIN,
                keepalive,
                tls: Default::default(),
                dropped: DroppedConnections::default(),
                shutdown,
            },
        };
        (thread, writer)
    }

    fn http2_frame(kind: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
        let len = (payload.len() as u32).to_be_bytes();
        let mut frame = len[1..].to_vec();
        frame.extend([kind, flags]);
        frame.extend(stream.to_be_bytes());
        frame.extend(payload);
        frame
    }

    fn literal(name: &[u8], value: &[u8]) -> Vec<u8> {
        let mut field = name.to_vec();
        field.push(value.len() as u8);
        field.extend(value);
        field
    }

    fn subscribe_headers() -> Vec<u8> {
        subscribe_headers_on(FIRST_STREAM)
    }

    fn subscribe_headers_on(stream: u32) -> Vec<u8> {
        let mut block = vec![METHOD_POST, SCHEME_HTTP];
        block.extend(literal(&[NAME_PATH], Echo::SUBSCRIBE.as_bytes()));
        block.extend(literal(&[NAME_AUTHORITY], b"localhost"));
        block.extend(literal(&NAME_CONTENT_TYPE, b"application/grpc"));
        block.extend(literal(&[NEW_NAME, 2, b't', b'e'], b"trailers"));
        http2_frame(HEADERS, END_HEADERS, stream, &block)
    }

    fn stalled_client(sender: &tokio::sync::mpsc::UnboundedSender<Accepted>) -> StdTcpStream {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = StdTcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server_side, _) = listener.accept().unwrap();
        server_side.set_nonblocking(true).unwrap();
        sender.send(Accepted::Tcp(server_side)).unwrap();
        client.write_all(HTTP2_PREFACE).unwrap();
        client.write_all(&http2_frame(SETTINGS, 0, 0, &[])).unwrap();
        client.write_all(&subscribe_headers()).unwrap();
        client.set_read_timeout(Some(CLIENT_PATIENCE)).unwrap();
        client
    }

    fn read_until_closed(client: &mut StdTcpStream) -> io::Result<()> {
        let mut buffer = [0; 256];
        loop {
            if client.read(&mut buffer)? == 0 {
                return Ok(());
            }
        }
    }

    const FLOOD_CHUNK: usize = 16 << 10;

    struct Flood(Arc<AtomicBool>);

    impl Drop for Flood {
        fn drop(&mut self) {
            self.0.store(true, Relaxed);
        }
    }

    impl Body for Flood {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(&[0; FLOOD_CHUNK])))))
        }
    }

    struct Flooding {
        dropped: Arc<AtomicBool>,
        streams: Streams,
        opened: Rc<Cell<Option<Rc<dyn Evict>>>>,
    }

    impl hyper::service::Service<http::Request<Incoming>> for Flooding {
        type Response = http::Response<Flood>;
        type Error = Infallible;
        type Future = std::future::Ready<Result<Self::Response, Infallible>>;

        fn call(&self, _: http::Request<Incoming>) -> Self::Future {
            self.opened.set(Some(self.streams.open().evictor()));
            std::future::ready(Ok(http::Response::new(Flood(Arc::clone(&self.dropped)))))
        }
    }

    const RST_STREAM: u8 = 3;
    const CANCEL: u32 = 8;
    const REFUSED_STREAM: u32 = 7;
    const SECOND_STREAM: u32 = 3;
    const FRAME_HEADER: usize = 9;

    fn reset_of(client: &mut StdTcpStream, stream: u32) -> Option<u32> {
        let mut header = [0; FRAME_HEADER];
        while client.read_exact(&mut header).is_ok() {
            let len = u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize;
            let id = u32::from_be_bytes(header[5..].try_into().unwrap()) & !(1 << 31);
            let mut payload = vec![0; len];
            client.read_exact(&mut payload).ok()?;
            if header[3] == RST_STREAM && id == stream {
                return Some(u32::from_be_bytes(payload[..4].try_into().unwrap()));
            }
        }
        None
    }

    #[test]
    fn an_evicted_stream_is_reset_alone_and_its_body_is_dropped() {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        let admission = Admission::new(
            Keepalive::default(),
            Load::default(),
            DroppedConnections::default(),
        );
        let (sender, mut connections) = unbounded_channel();
        let mut client = stalled_client(&sender);
        let Accepted::Tcp(server_side) = connections.try_recv().unwrap() else {
            panic!("a tcp stream was sent")
        };
        let body_dropped = Arc::new(AtomicBool::new(false));
        let (_drain, drained) = watch::channel(());

        let streams = Streams::default();
        let flooding = Flooding {
            dropped: Arc::clone(&body_dropped),
            streams: streams.clone(),
            opened: Rc::default(),
        };
        let opened = Rc::clone(&flooding.opened);

        let (released, connection_open) = local.block_on(&runtime, async {
            let connection = admission.admit(server_side).unwrap();
            let served = spawn_local(Served::new(
                connection,
                flooding,
                streams,
                Keepalive::default(),
                drained,
            ));
            tokio::time::sleep(STREAM_SETTLE).await;
            assert!(!body_dropped.load(Relaxed));
            opened.take().expect("the stream was opened").evict();
            tokio::time::sleep(STREAM_SETTLE).await;
            (body_dropped.load(Relaxed), !served.is_finished())
        });

        assert_eq!(reset_of(&mut client, FIRST_STREAM), Some(CANCEL));
        assert!(released, "the stream body outlived its reset");
        assert!(connection_open, "the connection ended with its stream");
    }

    #[test]
    fn a_stream_beyond_the_connection_limit_is_refused_alone_and_the_connection_stays_open() {
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let local = LocalSet::new();
        let keepalive = Keepalive {
            max_streams: 1,
            ..Keepalive::default()
        };
        let admission = Admission::new(keepalive, Load::default(), DroppedConnections::default());
        let (sender, mut connections) = unbounded_channel();
        let mut client = stalled_client(&sender);
        let Accepted::Tcp(server_side) = connections.try_recv().unwrap() else {
            panic!("a tcp stream was sent")
        };
        let body_dropped = Arc::new(AtomicBool::new(false));
        let (_drain, drained) = watch::channel(());
        let streams = Streams::default();
        let flooding = Flooding {
            dropped: Arc::clone(&body_dropped),
            streams: streams.clone(),
            opened: Rc::default(),
        };

        let (first_open, connection_open) = local.block_on(&runtime, async {
            let connection = admission.admit(server_side).unwrap();
            let served = spawn_local(Served::new(
                connection, flooding, streams, keepalive, drained,
            ));
            tokio::time::sleep(STREAM_SETTLE).await;
            client
                .write_all(&subscribe_headers_on(SECOND_STREAM))
                .unwrap();
            tokio::time::sleep(STREAM_SETTLE).await;
            (!body_dropped.load(Relaxed), !served.is_finished())
        });

        assert_eq!(reset_of(&mut client, SECOND_STREAM), Some(REFUSED_STREAM));
        assert!(first_open, "the stream within the limit was closed");
        assert!(connection_open, "the connection ended with the refusal");
    }

    #[test]
    fn a_stalled_client_is_reset_before_bodies_and_sessions_are_dropped() {
        let (shutdown, trigger) = ShutdownSignal::manual();
        let (sender, connections) = unbounded_channel();
        let load = Load::default();
        let (thread, writer) = shard_thread(connections, load.clone(), shutdown);
        let freed = Arc::new(Mutex::new(None));
        let body = SlowFree(Arc::clone(&freed));
        let runtime = Builder::new_current_thread().enable_all().build().unwrap();
        let shard = thread::spawn(move || {
            let local = LocalSet::new();
            local.spawn_local(async move {
                let _held = body;
                std::future::pending::<()>().await;
            });
            serve_on(local, runtime, thread)
        });
        let mut client = stalled_client(&sender);
        while load.open() == 0 {
            thread::sleep(Duration::from_millis(5));
        }

        thread::sleep(STREAM_SETTLE);

        trigger.request();
        let requested = Instant::now();
        drop(writer);
        let outcome = read_until_closed(&mut client);
        let reset_after = requested.elapsed();
        shard.join().unwrap().unwrap();

        assert_eq!(outcome.unwrap_err().kind(), io::ErrorKind::ConnectionReset);
        assert!(
            reset_after < DRAIN + KEEPALIVE_TIMEOUT + RESET_MARGIN,
            "{reset_after:?}"
        );
        assert!(freed.lock().unwrap().is_some(), "the slow body was dropped");
    }
}
