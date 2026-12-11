use super::{
    grpc::{
        Received, account_with_data, collect, everything, finish, next, resume_slot, steered,
        steered_until,
    },
    support::{self, GRPC_MESSAGE_HEADER, Step, Update, config, free_address, scrape, series},
};

use {
    crate::serve::{ServeConfig, Server},
    bytes::{Buf, Bytes, BytesMut},
    flate2::read::GzDecoder,
    http::{HeaderMap, HeaderValue, Request, header::CONTENT_TYPE},
    http_body::{Body, Frame},
    hydrant::shutdown::ShutdownSignal,
    prost::Message,
    std::{
        future::poll_fn,
        io::Read,
        pin::Pin,
        task::{Context, Poll},
        time::Duration,
    },
    tokio::time::timeout,
    tokio_stream::iter,
    tonic::{
        Code, Status,
        codec::CompressionEncoding,
        codegen::Service,
        transport::{Channel, Endpoint},
    },
    yellowstone_grpc_proto::geyser::{
        GetVersionRequest, SubscribeRequest, SubscribeRequestAccountsDataSlice,
        SubscribeRequestFilterAccounts, SubscribeRequestPing, SubscribeUpdate,
        subscribe_update::UpdateOneof,
    },
};

const PATIENCE: Duration = Duration::from_secs(30);
const SUBSCRIBE: &str = "/geyser.Geyser/Subscribe";
const GRPC_ENCODING: &str = "grpc-encoding";
const GRPC_ACCEPT_ENCODING: &str = "grpc-accept-encoding";
const IDENTITY: u8 = 0;
const COMPRESSED: u8 = 1;
const LARGEST_DATA: usize = 10 << 20;
const PONG_ID: i32 = 9;
const WIDE_FILTERS: usize = 200;
const OWNERS: usize = 5;
const FIRST_OWNER: u8 = 2;
const STRANGER: u8 = 9;

struct Single(Option<Bytes>);

impl Body for Single {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        Poll::Ready(self.0.take().map(|chunk| Ok(Frame::data(chunk))))
    }
}

struct Raw {
    encoding: Option<HeaderValue>,
    messages: Vec<(u8, Bytes)>,
    trailers: HeaderMap,
}

impl Raw {
    fn flags(&self) -> impl Iterator<Item = u8> {
        self.messages.iter().map(|(flag, _)| *flag)
    }

    fn decompressed(&self) -> Vec<Bytes> {
        let encoding = self.encoding.as_ref().map(HeaderValue::as_bytes);
        self.messages
            .iter()
            .map(|(flag, message)| match (*flag, encoding) {
                (IDENTITY, _) => message.clone(),
                (COMPRESSED, Some(b"gzip")) => {
                    let mut plain = Vec::new();
                    GzDecoder::new(&message[..])
                        .read_to_end(&mut plain)
                        .unwrap();
                    plain.into()
                }
                (COMPRESSED, Some(b"zstd")) => zstd::decode_all(&message[..]).unwrap().into(),
                other => panic!("flag and encoding {other:?}"),
            })
            .collect()
    }

    fn accounts(&self) -> Vec<Bytes> {
        self.decompressed()
            .into_iter()
            .filter(|message| {
                matches!(
                    SubscribeUpdate::decode(&message[..]).unwrap().update_oneof,
                    Some(UpdateOneof::Account(_))
                )
            })
            .collect()
    }

    fn pings(&self) -> usize {
        self.decompressed()
            .iter()
            .filter(|message| {
                matches!(
                    SubscribeUpdate::decode(&message[..]).unwrap().update_oneof,
                    Some(UpdateOneof::Ping(_))
                )
            })
            .count()
    }

    fn messages_sent(&self) -> u64 {
        self.messages.len() as u64
    }

    fn bytes_sent(&self) -> u64 {
        self.messages
            .iter()
            .map(|(_, message)| (GRPC_MESSAGE_HEADER + message.len()) as u64)
            .sum()
    }

    fn compressed_bytes(&self) -> usize {
        self.messages.iter().map(|(_, message)| message.len()).sum()
    }
}

fn split_messages(mut data: Bytes) -> Vec<(u8, Bytes)> {
    let mut messages = Vec::new();
    while data.has_remaining() {
        let flag = data.get_u8();
        let len = data.get_u32() as usize;
        messages.push((flag, data.split_to(len)));
    }
    messages
}

async fn raw_session(
    address: String,
    accept: Option<&'static str>,
    request: SubscribeRequest,
) -> Raw {
    raw_session_as(address, accept, None, request).await
}

async fn raw_session_as(
    address: String,
    accept: Option<&'static str>,
    subscriber: Option<&'static str>,
    request: SubscribeRequest,
) -> Raw {
    let mut channel: Channel = Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut builder = Request::post(format!("http://{address}{SUBSCRIBE}"))
        .header(CONTENT_TYPE, "application/grpc")
        .header("te", "trailers");
    if let Some(accept) = accept {
        builder = builder.header(GRPC_ACCEPT_ENCODING, accept);
    }
    if let Some(subscriber) = subscriber {
        builder = builder.header("x-subscription-id", subscriber);
    }
    let request = builder
        .body(tonic::body::Body::new(Single(Some(
            support::grpc_messages([request.encode_to_vec()]),
        ))))
        .unwrap();
    poll_fn(|cx| channel.poll_ready(cx)).await.unwrap();
    let response = channel.call(request).await.unwrap();
    let encoding = response.headers().get(GRPC_ENCODING).cloned();
    let mut body = response.into_body();
    let (mut data, mut trailers) = (BytesMut::new(), HeaderMap::new());
    while let Some(frame) = timeout(PATIENCE, poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)))
        .await
        .expect("stream stalled")
    {
        match frame.unwrap().into_data() {
            Ok(chunk) => data.extend_from_slice(&chunk),
            Err(frame) => trailers = frame.into_trailers().unwrap(),
        }
    }
    Raw {
        encoding,
        messages: split_messages(data.freeze()),
        trailers,
    }
}

fn status_code(raw: &Raw) -> &[u8] {
    raw.trailers.get("grpc-status").unwrap().as_bytes()
}

#[tokio::test(flavor = "multi_thread")]
async fn gzip_and_zstd_sessions_receive_every_capture_account_byte_identical_to_identity() {
    let server = support::replay_capture(config(1, 3));
    let address = support::address(&server).to_string();

    let (identity, gzip, zstd) = tokio::join!(
        raw_session(address.clone(), None, everything()),
        raw_session(address.clone(), Some("gzip"), everything()),
        raw_session(address, Some("zstd"), everything()),
    );
    finish(server).await;

    assert_eq!(identity.encoding, None);
    assert!(identity.flags().all(|flag| flag == IDENTITY));
    let expected = identity.accounts();
    assert_eq!(expected.len(), support::capture_accounts().len());
    for (raw, name) in [(&gzip, "gzip"), (&zstd, "zstd")] {
        assert_eq!(raw.encoding, Some(HeaderValue::from_static(name)));
        assert!(raw.flags().all(|flag| flag == COMPRESSED));
        assert_eq!(raw.accounts(), expected, "{name}");
        assert_eq!(raw.pings(), identity.pings());
        assert_eq!(status_code(raw), b"0");
        println!(
            "{name}: {} of {} bytes",
            raw.compressed_bytes(),
            identity.compressed_bytes()
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_scrape_counts_every_message_and_the_framed_and_compressed_bytes_the_sessions_received()
{
    let address = free_address();
    let server = support::replay_capture(ServeConfig {
        metrics: Some(address),
        ..config(1, 2)
    });
    let target = support::address(&server).to_string();

    let (plain, gzip) = tokio::join!(
        raw_session_as(target.clone(), None, Some("alpha"), everything()),
        raw_session_as(target, Some("gzip"), Some("beta"), everything()),
    );

    let (messages, bytes) = (
        plain.messages_sent() + gzip.messages_sent(),
        plain.bytes_sent() + gzip.bytes_sent(),
    );
    assert!(gzip.bytes_sent() < plain.bytes_sent());
    let started = std::time::Instant::now();
    let body = loop {
        let body = tokio::task::spawn_blocking(move || scrape(address))
            .await
            .unwrap();
        if series(&body, "hydrant_closed_subscribers_messages_total") == messages {
            break body;
        }
        assert!(
            started.elapsed() < PATIENCE,
            "the sessions were never folded"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(
        series(&body, "hydrant_closed_subscribers_bytes_total"),
        bytes
    );
    assert!(!body.contains("hydrant_subscriber_streams{"));
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_known_encoding_in_the_client_list_is_chosen_and_unknown_ones_are_skipped() {
    const CASES: usize = 8;
    let (server, feed) = steered(config(1, CASES));
    let address = support::address(&server).to_string();
    let cases: [_; CASES] = [
        (Some("gzip,zstd,identity"), Some("gzip")),
        (Some("zstd,gzip,identity"), Some("zstd")),
        (Some("br, deflate , zstd"), Some("zstd")),
        (Some("deflate,gzip"), Some("gzip")),
        (Some("br"), None),
        (Some("GZIP"), None),
        (Some("identity"), None),
        (None, None),
    ];
    let sessions: Vec<_> = cases
        .iter()
        .map(|(accept, _)| tokio::spawn(raw_session(address.clone(), *accept, everything())))
        .collect();
    feed.send(account_with_data(1, 1, 300)).unwrap();
    drop(feed);

    for ((accept, chosen), session) in cases.into_iter().zip(sessions) {
        let raw = session.await.unwrap();
        assert_eq!(
            raw.encoding,
            chosen.map(HeaderValue::from_static),
            "{accept:?}"
        );
        let flag = chosen.map_or(IDENTITY, |_| COMPRESSED);
        assert!(raw.flags().all(|each| each == flag), "{accept:?}");
        assert_eq!(raw.pings(), 1, "{accept:?}");
        assert_eq!(status_code(&raw), b"0");
    }
    finish(server).await;
}

async fn compressed_client(server: &Server, encoding: CompressionEncoding) -> support::Client {
    support::connect(server).await.accept_compressed(encoding)
}

fn sliced() -> SubscribeRequest {
    SubscribeRequest {
        accounts_data_slice: vec![
            SubscribeRequestAccountsDataSlice {
                offset: 0,
                length: 64,
            },
            SubscribeRequestAccountsDataSlice {
                offset: 5_000_000,
                length: 3_000,
            },
        ],
        ..everything()
    }
}

fn account(slot: u64, data_len: usize) -> Update {
    let data: Vec<u8> = (0..data_len)
        .map(|index| (index / 7 % 251) as u8 ^ slot as u8)
        .collect();
    Update::new(support::header_for(slot, slot as u8, 1), data)
}

fn sliced_data(data: &[u8]) -> Vec<u8> {
    let beyond = data.get(5_000_000..5_003_000).unwrap_or_default();
    [&data[..64.min(data.len())], beyond].concat()
}

async fn take(stream: &mut tonic::Streaming<SubscribeUpdate>, count: usize) -> Vec<Received> {
    let mut received = Vec::new();
    while received.len() < count {
        received.push(Received::of(next(stream).await.unwrap().unwrap()));
    }
    received
}

async fn large_and_sliced_updates_arrive_intact(encoding: CompressionEncoding, name: &str) {
    let (server, feed) = steered(config(1, 2));
    let (mut whole, mut slices) = (
        compressed_client(&server, encoding).await,
        compressed_client(&server, encoding).await,
    );
    let whole_response = whole.subscribe(iter([everything()])).await.unwrap();
    let sliced_response = slices.subscribe(iter([sliced()])).await.unwrap();
    for response in [&whole_response, &sliced_response] {
        assert_eq!(
            response.metadata().get(GRPC_ENCODING).unwrap().as_bytes(),
            name.as_bytes()
        );
    }
    let (mut whole_stream, mut sliced_stream) =
        (whole_response.into_inner(), sliced_response.into_inner());
    let updates = [
        account(1, 200),
        account(2, LARGEST_DATA),
        account(3, 20_000),
        account(4, 6 << 20),
    ];
    for update in &updates {
        feed.send(Step::Update(Box::new(update.clone()))).unwrap();
    }
    let (whole_received, sliced_received) = tokio::join!(
        take(&mut whole_stream, updates.len()),
        take(&mut sliced_stream, updates.len())
    );
    drop(feed);
    let (whole_rest, sliced_rest) =
        tokio::join!(collect(&mut whole_stream), collect(&mut sliced_stream));
    finish(server).await;
    assert!(whole_rest.is_empty() && sliced_rest.is_empty());

    let expected: Vec<Received> = updates
        .iter()
        .map(|update| Received::expected(update, "all"))
        .collect();
    assert_eq!(whole_received, expected);
    let sliced_expected: Vec<Vec<u8>> = updates
        .iter()
        .map(|update| sliced_data(update.data()))
        .collect();
    let sliced_got: Vec<Vec<u8>> = sliced_received.into_iter().map(|item| item.data).collect();
    assert_eq!(sliced_got, sliced_expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gzip_session_receives_a_ten_mib_update_and_data_slices_intact() {
    large_and_sliced_updates_arrive_intact(CompressionEncoding::Gzip, "gzip").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_zstd_session_receives_a_ten_mib_update_and_data_slices_intact() {
    large_and_sliced_updates_arrive_intact(CompressionEncoding::Zstd, "zstd").await;
}

async fn replays_and_answers_pings(encoding: CompressionEncoding) {
    let (server, feed) = steered(config(1, 1));
    let mut opener = support::connect(&server).await;
    let mut first = opener
        .subscribe(iter([everything()]))
        .await
        .unwrap()
        .into_inner();
    for slot in 1..=6 {
        feed.send(account_with_data(slot, 1, 100 << 10)).unwrap();
    }
    while Received::of(next(&mut first).await.unwrap().unwrap()).slot != 6 {}

    let mut client = compressed_client(&server, encoding).await;
    let replay = SubscribeRequest {
        from_slot: Some(4),
        ..everything()
    };
    let ping = SubscribeRequest {
        ping: Some(SubscribeRequestPing { id: PONG_ID }),
        ..Default::default()
    };
    let mut late = client
        .subscribe(iter([replay, ping]))
        .await
        .unwrap()
        .into_inner();
    feed.send(account_with_data(7, 1, 100 << 10)).unwrap();
    drop((feed, first));

    let (mut slots, mut pongs) = (Vec::new(), 0);
    while let Some(update) = next(&mut late).await.unwrap() {
        match support::pong_id(&update) {
            Some(PONG_ID) => pongs += 1,
            _ => slots.push(Received::of(update).slot),
        }
    }
    finish(server).await;
    assert_eq!(slots, [4, 5, 6, 7]);
    assert_eq!(pongs, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn compressed_sessions_replay_from_slot_and_answer_pings() {
    replays_and_answers_pings(CompressionEncoding::Gzip).await;
    replays_and_answers_pings(CompressionEncoding::Zstd).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_compressed_session_ends_with_the_shutdown_status_and_its_resume_slot() {
    let (shutdown, trigger) = ShutdownSignal::manual();
    let (server, feed) = steered_until(shutdown, config(1, 1));
    let mut client = compressed_client(&server, CompressionEncoding::Zstd).await;
    let mut stream = client
        .subscribe(iter([everything()]))
        .await
        .unwrap()
        .into_inner();
    for slot in 1..=3 {
        feed.send(account_with_data(slot, 1, 300)).unwrap();
    }
    while Received::of(next(&mut stream).await.unwrap().unwrap()).slot != 3 {}

    trigger.request();
    let status = next(&mut stream).await.unwrap_err();
    finish(server).await;
    drop(feed);

    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(resume_slot(&status), Some(3));
}

fn wide_request() -> SubscribeRequest {
    SubscribeRequest {
        accounts: (0..WIDE_FILTERS)
            .map(|index| {
                let owner = support::key(FIRST_OWNER + (index % OWNERS) as u8);
                let filter = SubscribeRequestFilterAccounts {
                    owner: vec![owner.to_string()],
                    ..Default::default()
                };
                (format!("f{index:04}"), filter)
            })
            .collect(),
        ..Default::default()
    }
}

fn admitting_wide_requests(mut config: ServeConfig) -> ServeConfig {
    config.limits.filters = WIDE_FILTERS;
    config
}

fn names_for_owner(offset: usize) -> Vec<String> {
    (offset..WIDE_FILTERS)
        .step_by(OWNERS)
        .map(|index| format!("f{index:04}"))
        .collect()
}

async fn wide_session_names_exactly_the_matching_filters(encoding: CompressionEncoding) {
    let (server, feed) = steered(admitting_wide_requests(config(1, 1)));
    let mut client = compressed_client(&server, encoding).await;
    let mut stream = client
        .subscribe(iter([wide_request()]))
        .await
        .unwrap()
        .into_inner();
    let owners = (0..OWNERS).map(|offset| FIRST_OWNER + offset as u8);
    for (slot, owner) in owners.chain([STRANGER]).enumerate() {
        let header = support::header_for(slot as u64, slot as u8, owner);
        feed.send(Step::Update(Box::new(Update::new(header, [owner; 64]))))
            .unwrap();
    }
    drop(feed);

    let received = collect(&mut stream).await;
    finish(server).await;

    let names: Vec<Vec<String>> = received.into_iter().map(|item| item.filters).collect();
    let expected: Vec<Vec<String>> = (0..OWNERS).map(names_for_owner).collect();
    assert_eq!(names, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_compressed_session_with_200_filters_lists_exactly_the_matching_names() {
    wide_session_names_exactly_the_matching_filters(CompressionEncoding::Gzip).await;
    wide_session_names_exactly_the_matching_filters(CompressionEncoding::Zstd).await;
}

fn wide_sliced_request() -> SubscribeRequest {
    SubscribeRequest {
        accounts_data_slice: vec![
            SubscribeRequestAccountsDataSlice {
                offset: 0,
                length: 64,
            },
            SubscribeRequestAccountsDataSlice {
                offset: 1_000,
                length: 5_000_000,
            },
        ],
        ..wide_request()
    }
}

async fn every_account_message_is_identical_to_identity(request: SubscribeRequest) {
    let (server, feed) = steered(admitting_wide_requests(config(1, 3)));
    let address = support::address(&server).to_string();
    let sessions = [None, Some("gzip"), Some("zstd")]
        .map(|accept| tokio::spawn(raw_session(address.clone(), accept, request.clone())));
    let sizes = [200, LARGEST_DATA, 20_000, 600 << 10];
    for (slot, len) in (1..).zip(sizes) {
        let owner = FIRST_OWNER + (slot as usize % OWNERS) as u8;
        let data = account(slot, len).data().to_vec();
        let header = support::header_for(slot, slot as u8, owner);
        feed.send(Step::Update(Box::new(Update::new(header, data))))
            .unwrap();
    }
    drop(feed);

    let mut raws = Vec::new();
    for session in sessions {
        raws.push(session.await.unwrap());
    }
    finish(server).await;

    let expected = raws[0].accounts();
    assert_eq!(expected.len(), sizes.len());
    for raw in &raws[1..] {
        assert!(raw.flags().all(|flag| flag == COMPRESSED));
        assert_eq!(raw.accounts(), expected, "{:?}", raw.encoding);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn large_accounts_compressed_across_polls_are_byte_identical_to_identity_whole_sliced_and_wide()
 {
    every_account_message_is_identical_to_identity(everything()).await;
    every_account_message_is_identical_to_identity(wide_sliced_request()).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn geyser_unary_replies_are_compressed_for_a_client_that_accepts_it() {
    let (server, feed) = steered(config(1, 0));
    let mut client = compressed_client(&server, CompressionEncoding::Gzip).await;

    let version = client.get_version(GetVersionRequest {}).await.unwrap();

    assert_eq!(
        version.metadata().get(GRPC_ENCODING).unwrap().as_bytes(),
        b"gzip"
    );
    assert!(version.into_inner().version.contains("hydrant"));
    drop(feed);
    finish(server).await;
}
