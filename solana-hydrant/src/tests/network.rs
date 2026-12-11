use super::support::{self};

use {
    crate::{
        account::AccountMeta,
        request::Limits,
        serve::{ServeConfig, ServeReport, Server, start},
    },
    bytes::{BufMut, Bytes},
    grpc_hydrant::connection::Keepalive,
    http::uri::PathAndQuery,
    hydrant::{
        acceptor::Endpoint as Listen,
        journal::Writer,
        pump::{INLINE_DRAFTS, Polled, Source},
        shutdown::{ShutdownSignal, Trigger},
    },
    prost::Message,
    std::{
        io::Write,
        net::{SocketAddr, TcpStream as StdTcpStream},
        os::unix::net::UnixStream as StdUnixStream,
        path::PathBuf,
        sync::mpsc,
        thread,
        time::Duration,
    },
    tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
        sync::mpsc::channel,
        time::{Instant, sleep, timeout},
    },
    tokio_stream::{iter, wrappers::ReceiverStream},
    tonic::{
        Code, Request, Status,
        client::Grpc,
        codec::{Codec, CompressionEncoding, EncodeBuf, Encoder},
        transport::Channel,
    },
    tonic_prost::ProstCodec,
    yellowstone_grpc_proto::geyser::{
        SubscribeRequest, SubscribeRequestFilterAccounts, SubscribeRequestPing, SubscribeUpdate,
        subscribe_update::UpdateOneof,
    },
};

const BOUND: Duration = Duration::from_millis(500);
const SLACK: Duration = Duration::from_secs(3);
const PROBE_EVERY: Duration = Duration::from_millis(20);
const CLIENT_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const EMPTY_SETTINGS: [u8; 9] = [0, 0, 0, 4, 0, 0, 0, 0, 0];
const GOAWAY_NO_ERROR: [u8; 17] = [0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];

fn bounded() -> ServeConfig {
    ServeConfig {
        keepalive: Keepalive {
            interval: Duration::from_secs(60),
            timeout: BOUND,
            ..Keepalive::default()
        },
        ..support::config(1, 0)
    }
}

#[test]
fn a_server_asked_for_no_shards_is_refused_at_start() {
    let refused = start(Quiet, ShutdownSignal::process(), support::config(0, 0)).err();

    let kind = refused.map(|error| error.kind());
    assert_eq!(kind, Some(std::io::ErrorKind::InvalidInput));
}

fn serve() -> Server {
    start(Quiet, ShutdownSignal::process(), bounded()).unwrap()
}

async fn connect_raw(server: &Server) -> TcpStream {
    TcpStream::connect(support::address(server)).await.unwrap()
}

async fn until_eof(stream: &mut TcpStream) {
    let mut sink = Vec::new();
    timeout(SLACK, stream.read_to_end(&mut sink))
        .await
        .expect("the server kept the connection open")
        .ok();
}

async fn until_peer_releases_the_socket(stream: &mut TcpStream) -> Duration {
    let started = Instant::now();
    while stream.write_all(&[0]).await.is_ok() {
        assert!(started.elapsed() < SLACK, "the server pinned the socket");
        sleep(PROBE_EVERY).await;
    }
    started.elapsed()
}

#[tokio::test]
async fn a_peer_that_sends_goaway_and_goes_silent_is_released_within_the_linger_bound() {
    let server = serve();
    let mut peer = connect_raw(&server).await;
    peer.write_all(CLIENT_PREFACE).await.unwrap();
    peer.write_all(&EMPTY_SETTINGS).await.unwrap();
    peer.write_all(&GOAWAY_NO_ERROR).await.unwrap();

    until_eof(&mut peer).await;
    let released = until_peer_releases_the_socket(&mut peer).await;

    assert!(released < BOUND + SLACK);
}

#[tokio::test]
async fn a_peer_that_connects_and_sends_nothing_is_closed_within_the_handshake_bound() {
    let server = serve();

    let started = Instant::now();
    let mut peer = connect_raw(&server).await;
    until_eof(&mut peer).await;

    assert!(started.elapsed() >= BOUND);
}

fn is_ping(update: &SubscribeUpdate) -> bool {
    matches!(update.update_oneof, Some(UpdateOneof::Ping(_)))
}

async fn status_after_pings(stream: &mut tonic::Streaming<SubscribeUpdate>) -> Status {
    loop {
        match timeout(SLACK, stream.message()).await.unwrap() {
            Ok(Some(update)) => assert!(is_ping(&update), "{update:?}"),
            Ok(None) => panic!("the stream ended without a status"),
            Err(status) => return status,
        }
    }
}

async fn pinged_then_unavailable_at_shutdown(
    requests: impl tokio_stream::Stream<Item = SubscribeRequest> + Send + 'static,
) {
    let (shutdown, trigger) = ShutdownSignal::manual();
    let server = start(Quiet, shutdown, bounded()).unwrap();
    let mut client = support::connect(&server).await;
    let mut stream = client.subscribe(requests).await.unwrap().into_inner();

    let first = timeout(SLACK, stream.message()).await.unwrap().unwrap();
    assert!(first.as_ref().is_some_and(is_ping), "{first:?}");
    trigger.request();

    assert_eq!(
        status_after_pings(&mut stream).await.code(),
        Code::Unavailable
    );
    drop(client);
    tokio::task::spawn_blocking(move || server.join().unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_client_that_half_closes_before_subscribing_is_pinged_and_gets_the_shutdown_status() {
    pinged_then_unavailable_at_shutdown(iter(Vec::new())).await;
}

#[tokio::test]
async fn a_stream_that_asks_for_nothing_is_pinged_and_gets_the_shutdown_status() {
    let (requests, received) = channel(1);
    requests.send(SubscribeRequest::default()).await.unwrap();
    pinged_then_unavailable_at_shutdown(ReceiverStream::new(received)).await;
    drop(requests);
}

struct Quiet;

impl Source for Quiet {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, _: &mut Writer<AccountMeta>) -> Polled {
        Polled::Empty
    }

    fn idle(&mut self) {
        thread::sleep(Duration::from_millis(1));
    }
}

struct RawEncoder;

impl Encoder for RawEncoder {
    type Item = Bytes;
    type Error = Status;

    fn encode(&mut self, item: Bytes, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        dst.put(item);
        Ok(())
    }
}

struct RawMessages;

impl Codec for RawMessages {
    type Encode = Bytes;
    type Decode = SubscribeUpdate;
    type Encoder = RawEncoder;
    type Decoder = <ProstCodec<SubscribeRequest, SubscribeUpdate> as Codec>::Decoder;

    fn encoder(&mut self) -> RawEncoder {
        RawEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        ProstCodec::<SubscribeRequest, SubscribeUpdate>::default().decoder()
    }
}

fn encoded(request: SubscribeRequest) -> Bytes {
    request.encode_to_vec().into()
}

fn ping(id: i32) -> Bytes {
    encoded(SubscribeRequest {
        ping: Some(SubscribeRequestPing { id }),
        ..Default::default()
    })
}

fn subscribe_to_everything() -> Bytes {
    encoded(SubscribeRequest {
        accounts: [("all".to_string(), SubscribeRequestFilterAccounts::default())].into(),
        ..Default::default()
    })
}

async fn raw_subscribe(server: &Server, requests: Vec<Bytes>) -> tonic::Streaming<SubscribeUpdate> {
    let channel = Channel::from_shared(format!("http://{}", support::address(server)))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = Grpc::new(channel);
    client.ready().await.unwrap();
    client
        .streaming(
            Request::new(iter(requests)),
            PathAndQuery::from_static("/geyser.Geyser/Subscribe"),
            RawMessages,
        )
        .await
        .unwrap()
        .into_inner()
}

#[tokio::test]
async fn a_malformed_request_ends_the_stream_quietly_after_the_queued_pongs() {
    const GARBAGE: [u8; 3] = [0xff, 0xff, 0xff];
    let server = serve();
    let requests = vec![
        subscribe_to_everything(),
        ping(1),
        ping(2),
        ping(3),
        Bytes::from_static(&GARBAGE),
    ];
    let mut stream = raw_subscribe(&server, requests).await;

    let mut pongs = Vec::new();
    loop {
        match timeout(SLACK, stream.message()).await.unwrap() {
            Ok(Some(update)) if matches!(update.update_oneof, Some(UpdateOneof::Ping(_))) => {}
            Ok(Some(update)) => pongs.push(support::pong_id(&update).expect("a pong")),
            Ok(None) => break,
            Err(status) => panic!("the stream must end without a status: {status:?}"),
        }
    }

    assert_eq!(pongs, [1, 2, 3]);
}

#[tokio::test]
async fn a_zstd_compressed_request_stream_is_accepted() {
    let server = serve();
    let mut client = support::connect(&server)
        .await
        .send_compressed(CompressionEncoding::Zstd);
    let ping = SubscribeRequest {
        ping: Some(SubscribeRequestPing { id: 7 }),
        ..Default::default()
    };

    let mut stream = client.subscribe(iter([ping])).await.unwrap().into_inner();

    let update = loop {
        let update = timeout(SLACK, stream.message()).await.unwrap().unwrap();
        match update {
            Some(update) if is_ping(&update) => {}
            update => break update.unwrap(),
        }
    };
    assert_eq!(support::pong_id(&update), Some(7));
}

#[tokio::test]
async fn an_unsupported_request_encoding_is_unimplemented_and_names_the_accepted_ones() {
    let server = serve();
    let mut client = support::connect(&server).await;
    let mut request = Request::new(iter([SubscribeRequest::default()]));
    request
        .metadata_mut()
        .insert("grpc-encoding", "br".parse().unwrap());

    let status = client.subscribe(request).await.unwrap_err();

    assert_eq!(status.code(), Code::Unimplemented);
    assert_eq!(
        status.message(),
        "Content is compressed with `br` which isn't supported"
    );
    assert_eq!(
        status.metadata().get("grpc-accept-encoding").unwrap(),
        "gzip,zstd,identity"
    );
}

#[tokio::test]
async fn a_request_message_above_the_size_limit_closes_with_a_status() {
    const LIMIT_KIB: usize = 1;
    let limits = Limits {
        message_bytes: LIMIT_KIB << 10,
        ..Limits::default()
    };
    let server = start(
        Quiet,
        ShutdownSignal::process(),
        ServeConfig {
            limits,
            ..bounded()
        },
    )
    .unwrap();
    let oversized = SubscribeRequest {
        accounts: [(
            "x".repeat(2 * limits.message_bytes),
            SubscribeRequestFilterAccounts::default(),
        )]
        .into(),
        ..Default::default()
    };
    let mut stream = raw_subscribe(&server, vec![encoded(oversized)]).await;

    let status = status_after_pings(&mut stream).await;

    assert_eq!(status.code(), Code::ResourceExhausted);
    assert!(
        status
            .message()
            .starts_with("SubscribeRequest is too large: "),
        "{}",
        status.message()
    );
}

#[tokio::test]
async fn a_connection_with_a_raised_stream_limit_admits_more_streams_than_hypers_default_limit() {
    const STREAMS: usize = 256;
    let mut config = bounded();
    config.keepalive.max_streams = STREAMS as u32;
    let server = start(Quiet, ShutdownSignal::process(), config).unwrap();
    let mut client = support::connect(&server).await;
    let mut held_open = Vec::new();
    let mut admitted = Vec::new();
    for _ in 0..STREAMS {
        let (sender, requests) = channel::<SubscribeRequest>(1);
        held_open.push(sender);
        let opening = client.subscribe(ReceiverStream::new(requests));
        admitted.push(timeout(SLACK, opening).await.unwrap().unwrap());
    }

    assert_eq!(admitted.len(), STREAMS);
}

#[test]
fn an_idle_connection_to_the_metrics_listener_does_not_keep_the_server_from_shutting_down() {
    let probe = std::net::TcpListener::bind(("127.0.0.1", 0)).unwrap();
    let address = probe.local_addr().unwrap();
    drop(probe);
    let (shutdown, trigger) = ShutdownSignal::manual();
    let server = start(
        Quiet,
        shutdown,
        ServeConfig {
            metrics: Some(address),
            ..bounded()
        },
    )
    .unwrap();
    let idle = std::net::TcpStream::connect(address).unwrap();

    trigger.request();
    let joined = thread::spawn(move || server.join().unwrap());

    let started = std::time::Instant::now();
    while !joined.is_finished() {
        assert!(started.elapsed() < SLACK, "shutdown waited for the scraper");
        thread::sleep(PROBE_EVERY);
    }
    drop(idle);
}

const DRAIN: Duration = Duration::from_secs(2);
const OPEN_CONNECTIONS: &str = "hydrant_open_connections";

fn socket_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("hydrant-{}-{name}.sock", std::process::id()))
}

fn draining(listen: Listen, metrics: SocketAddr) -> ServeConfig {
    ServeConfig {
        listen: vec![listen],
        metrics: Some(metrics),
        drain: DRAIN,
        ..bounded()
    }
}

fn is_open(endpoint: &Listen) -> bool {
    match endpoint {
        Listen::Tcp(address) => StdTcpStream::connect(address).is_ok(),
        Listen::Unix(path) => path.exists(),
    }
}

fn open_connections(metrics: SocketAddr) -> u64 {
    support::series(&support::scrape(metrics), OPEN_CONNECTIONS)
}

fn until(what: &str, mut reached: impl FnMut() -> bool) {
    let started = std::time::Instant::now();
    while !reached() {
        assert!(started.elapsed() < DRAIN / 2, "{what}");
        thread::sleep(PROBE_EVERY);
    }
}

fn silent_after_the_preface(mut peer: impl Write, metrics: SocketAddr) -> impl Write {
    peer.write_all(CLIENT_PREFACE).unwrap();
    peer.write_all(&EMPTY_SETTINGS).unwrap();
    until("the peer was not adopted", || {
        open_connections(metrics) == 1
    });
    peer
}

struct Draining {
    server: thread::JoinHandle<ServeReport>,
    requested: std::time::Instant,
}

impl Draining {
    fn stop(server: Server, trigger: &Trigger) -> Self {
        trigger.request();
        Self {
            requested: std::time::Instant::now(),
            server: thread::spawn(move || server.join().unwrap()),
        }
    }

    fn outlasts_the_drain(self) -> bool {
        let still_draining = !self.server.is_finished();
        self.server.join().unwrap();
        still_draining && self.requested.elapsed() >= DRAIN
    }
}

fn succeed(listen: Listen, metrics: SocketAddr) -> (Server, Trigger) {
    let (shutdown, trigger) = ShutdownSignal::manual();
    let server = start(Quiet, shutdown, draining(listen, metrics)).unwrap();
    (server, trigger)
}

#[test]
fn a_second_server_listens_on_the_same_port_and_metrics_port_while_the_first_drains_a_silent_peer()
{
    let (address, metrics) = (support::free_address(), support::free_address());
    let (first, trigger) = succeed(Listen::Tcp(address), metrics);
    let peer = StdTcpStream::connect(address).unwrap();
    let _peer = silent_after_the_preface(peer, metrics);

    let first = Draining::stop(first, &trigger);
    until("the first server kept listening", || {
        !is_open(&Listen::Tcp(address)) && !is_open(&Listen::Tcp(metrics))
    });
    let (second, trigger) = succeed(Listen::Tcp(address), metrics);

    assert_eq!(open_connections(metrics), 0);
    assert!(is_open(&Listen::Tcp(address)));
    assert!(first.outlasts_the_drain());
    trigger.request();
    second.join().unwrap();
}

#[test]
fn a_second_server_binds_the_same_unix_path_while_the_first_drains_and_keeps_its_socket_file() {
    let (path, metrics) = (socket_path("succeeded"), support::free_address());
    let (first, trigger) = succeed(Listen::Unix(path.clone()), metrics);
    let peer = StdUnixStream::connect(&path).unwrap();
    let _peer = silent_after_the_preface(peer, metrics);

    let first = Draining::stop(first, &trigger);
    until("the first server kept its socket file", || {
        !path.exists() && !is_open(&Listen::Tcp(metrics))
    });
    let (second, trigger) = succeed(Listen::Unix(path.clone()), metrics);

    assert!(first.outlasts_the_drain());
    assert!(StdUnixStream::connect(&path).is_ok());
    trigger.request();
    second.join().unwrap();
}

struct Released {
    doors: Vec<Listen>,
    open: mpsc::Sender<Vec<Listen>>,
}

impl Source for Released {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, _: &mut Writer<AccountMeta>) -> Polled {
        Polled::Empty
    }

    fn idle(&mut self) {
        thread::sleep(Duration::from_millis(1));
    }
}

impl Drop for Released {
    fn drop(&mut self) {
        let open = self.doors.iter().filter(|door| is_open(door)).cloned();
        let _ = self.open.send(open.collect());
    }
}

#[test]
fn the_source_is_released_only_after_every_listener_is_closed_and_its_socket_file_removed() {
    let (address, metrics) = (support::free_address(), support::free_address());
    let path = socket_path("released");
    let (open, found_open) = mpsc::channel();
    let source = Released {
        doors: vec![
            Listen::Tcp(address),
            Listen::Tcp(metrics),
            Listen::Unix(path.clone()),
        ],
        open,
    };
    let (shutdown, trigger) = ShutdownSignal::manual();
    let config = ServeConfig {
        listen: vec![Listen::Tcp(address), Listen::Unix(path)],
        ..draining(Listen::Tcp(address), metrics)
    };
    let server = start(source, shutdown, config).unwrap();

    trigger.request();

    assert_eq!(found_open.recv_timeout(SLACK).unwrap(), Vec::new());
    server.join().unwrap();
}
