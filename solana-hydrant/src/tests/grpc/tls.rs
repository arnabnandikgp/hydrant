use {
    super::*,
    crate::tests::tls_client::{TlsClient, TlsConnector},
    grpc_hydrant::{
        connection::Keepalive,
        tls::{self, fixtures::Cipher},
    },
    rustls::ClientConfig,
    std::sync::{Arc, atomic::Ordering::Relaxed},
    tokio::io::AsyncWriteExt,
};

const LARGE_UPDATES: u64 = 6;
const LARGE_DATA: usize = 4 << 20;
const HANDSHAKE_BOUND: Duration = Duration::from_millis(500);
const HTTP2_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const EMPTY_SETTINGS: [u8; 9] = [0, 0, 0, 4, 0, 0, 0, 0, 0];
const FRAME_HEADER_LEN: usize = 9;
const FRAME_TYPE_AT: usize = 3;
const FRAME_FLAGS_AT: usize = 4;
const SETTINGS: u8 = 4;
const PING: u8 = 6;
const ACK: u8 = 1;
const RETAINS_EVERY_LARGE_UPDATE: JournalConfig = JournalConfig {
    budget: 256 << 20,
    ports: 1,
    largest_update: 0,
    open_drafts: 0,
    share: None,
};

fn kernel_tls() -> bool {
    match tls::prepare(Some(&tls::fixtures::files())) {
        Ok(_) => true,
        Err(error) => {
            eprintln!("skipping: {error}");
            false
        }
    }
}

fn secured(config: ServeConfig) -> ServeConfig {
    ServeConfig {
        tls: Some(tls::fixtures::files()),
        ..config
    }
}

async fn connect_tls(server: &Server) -> Client {
    connect_as(server, tls::fixtures::any_client()).await
}

async fn connect_as(server: &Server, config: Arc<ClientConfig>) -> Client {
    connect_with(TlsConnector::new(support::address(server), config)).await
}

fn both_versions() -> [Arc<ClientConfig>; 2] {
    [
        tls::fixtures::any_client(),
        tls::fixtures::client_config(&Cipher::ALL, tls::fixtures::ONLY_TLS12),
    ]
}

async fn connect_with(connector: TlsConnector) -> Client {
    let channel = Endpoint::from_shared(format!("http://{}", connector.address))
        .unwrap()
        .connect_with_connector(connector)
        .await
        .unwrap();
    GeyserClient::new(channel).max_decoding_message_size(64 << 20)
}

fn aes_gcm_only() -> [Arc<ClientConfig>; 2] {
    [
        tls::fixtures::client_config(&[Cipher::Aes128Gcm], tls::fixtures::ONLY_TLS13),
        tls::fixtures::client_config(&[Cipher::Aes128Gcm], tls::fixtures::ONLY_TLS12),
    ]
}

async fn opened_raw(server: &Server, config: Arc<ClientConfig>) -> TlsClient {
    let mut client = TlsClient::connect(TlsConnector::new(support::address(server), config))
        .await
        .unwrap();
    client.write_all(HTTP2_PREFACE).await.unwrap();
    client.write_all(&EMPTY_SETTINGS).await.unwrap();
    assert!(next_frame(&mut client).await.unwrap().is_some());
    client
}

async fn next_frame(
    client: &mut TlsClient,
) -> io::Result<Option<([u8; FRAME_HEADER_LEN], Vec<u8>)>> {
    let mut header = [0; FRAME_HEADER_LEN];
    if client.read(&mut header[..1]).await? == 0 {
        return Ok(None);
    }
    client.read_exact(&mut header[1..]).await?;
    let mut payload = vec![0; u32::from_be_bytes([0, header[0], header[1], header[2]]) as usize];
    client.read_exact(&mut payload).await?;
    Ok(Some((header, payload)))
}

async fn acknowledging_until_closed(client: &mut TlsClient) -> io::Result<()> {
    while let Some((mut header, payload)) = next_frame(client).await? {
        let kind = header[FRAME_TYPE_AT];
        if (kind == PING || kind == SETTINGS) && header[FRAME_FLAGS_AT] & ACK == 0 {
            header[FRAME_FLAGS_AT] |= ACK;
            client.write_all(&header).await?;
            client.write_all(&payload).await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn every_account_of_the_capture_arrives_over_both_tls_versions() {
    if !kernel_tls() {
        return;
    }
    for client in both_versions() {
        let server = replay_capture(secured(config(1, 1)));
        let mut client = connect_as(&server, client).await;
        let mut stream = subscribe(&mut client, everything()).await;

        let received = collect(&mut stream).await;

        assert_eq!(received, expected_everything());
        finish(server).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_mebibyte_updates_arrive_intact_over_both_tls_versions() {
    if !kernel_tls() {
        return;
    }
    for client in both_versions() {
        multi_mebibyte_updates_arrive_intact(client).await;
    }
}

async fn multi_mebibyte_updates_arrive_intact(client: Arc<ClientConfig>) {
    let (server, feed) = steered(secured(ServeConfig {
        journal: RETAINS_EVERY_LARGE_UPDATE,
        ..config(1, 1)
    }));
    let mut client = connect_as(&server, client).await;
    let mut stream = subscribe(&mut client, everything()).await;

    for slot in 0..LARGE_UPDATES {
        feed.send(account_with_data(slot, 1, LARGE_DATA + slot as usize))
            .unwrap();
    }
    drop(feed);
    let received = collect(&mut stream).await;

    assert_eq!(received.len() as u64, LARGE_UPDATES);
    for (slot, update) in received.iter().enumerate() {
        assert_eq!(update.slot, slot as u64);
        assert_eq!(update.data.len(), LARGE_DATA + slot);
        assert!(update.data.iter().all(|byte| *byte == 1));
    }
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_x_token_is_enforced_over_both_tls_versions() {
    if !kernel_tls() {
        return;
    }
    for client in both_versions() {
        the_x_token_is_enforced(client).await;
    }
}

async fn the_x_token_is_enforced(client: Arc<ClientConfig>) {
    const TOKEN: &str = "secret";
    let (server, feed) = steered(secured(ServeConfig {
        x_token: Some(TOKEN.parse().unwrap()),
        ..config(1, 0)
    }));
    let mut client = connect_as(&server, client).await;

    let refused = client
        .ping(with_token(PingRequest { count: 1 }, Some("wrong")))
        .await
        .unwrap_err();
    let pong = client
        .ping(with_token(PingRequest { count: 2 }, Some(TOKEN)))
        .await
        .unwrap();

    assert_eq!(refused.code(), Code::Unauthenticated);
    assert_eq!(pong.into_inner().count, 2);
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_finished_stream_ends_with_an_ok_status_over_kernel_tls() {
    if !kernel_tls() {
        return;
    }
    let (server, feed) = steered(secured(config(1, 1)));
    let mut client = connect_tls(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;
    feed.send(account(1, 1)).unwrap();
    assert!(next(&mut stream).await.unwrap().is_some());

    drop(feed);

    assert!(next(&mut stream).await.unwrap().is_none());
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_server_that_shuts_down_sends_close_notify_before_its_fin_over_both_tls_versions() {
    if !kernel_tls() {
        return;
    }
    for client in both_versions() {
        sends_close_notify_before_its_fin(client).await;
    }
}

async fn sends_close_notify_before_its_fin(client: Arc<ClientConfig>) {
    let (server, feed) = steered(secured(config(1, 0)));
    let mut client = opened_raw(&server, client).await;

    drop(feed);

    let closed = timeout(PATIENCE, acknowledging_until_closed(&mut client))
        .await
        .unwrap();
    assert!(
        closed.is_ok(),
        "rustls saw a FIN without close_notify: {closed:?}"
    );
    drop(client);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopping_server_ends_streams_with_the_shutdown_status_over_both_tls_versions() {
    if !kernel_tls() {
        return;
    }
    for client in both_versions() {
        let (shutdown, trigger) = ShutdownSignal::manual();
        let (server, feed) = steered_until(shutdown, secured(config(1, 1)));
        let mut client = connect_as(&server, client).await;
        let mut stream = subscribe(&mut client, everything()).await;
        for slot in 1..=3 {
            feed.send(account(slot, 1)).unwrap();
        }
        while Received::of(next(&mut stream).await.unwrap().unwrap()).slot != 3 {}

        trigger.request();
        let status = next(&mut stream).await.unwrap_err();
        finish(server).await;
        drop(feed);

        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(resume_slot(&status), Some(3));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_never_reads_is_reset_and_the_other_is_unaffected_over_both_tls_versions() {
    if !kernel_tls() {
        return;
    }
    for client in both_versions() {
        a_client_that_never_reads_is_reset(client).await;
    }
}

async fn a_client_that_never_reads_is_reset(client: Arc<ClientConfig>) {
    const BATCHES: u64 = 200;
    const BATCH: u64 = 20;
    const DATA: usize = 16_000;
    let (server, feed) = steered(secured(ServeConfig {
        journal: JournalConfig {
            budget: support::EVICTING_BUDGET,
            ports: 1,
            ..JournalConfig::default()
        },
        ping_interval: STALL_PING,
        ..config(1, 2)
    }));
    let (mut stalled, mut healthy) = (
        connect_as(&server, Arc::clone(&client)).await,
        connect_as(&server, client).await,
    );
    let mut stalled_stream = subscribe(&mut stalled, everything()).await;
    let mut healthy_stream = subscribe(&mut healthy, everything()).await;

    for slot in 0..BATCHES * BATCH {
        feed.send(account_with_data(slot, 1, DATA)).unwrap();
        if slot % BATCH == BATCH - 1 {
            for _ in 0..BATCH {
                assert!(next(&mut healthy_stream).await.unwrap().is_some());
            }
        }
    }
    tokio::time::sleep(STALL_PING).await;
    feed.send(account_with_data(BATCHES * BATCH, 1, DATA))
        .unwrap();
    assert!(next(&mut healthy_stream).await.unwrap().is_some());

    let status = loop {
        match next(&mut stalled_stream).await {
            Ok(Some(_)) => {}
            Ok(None) => panic!("the stalled client must be reset"),
            Err(status) => break status,
        }
    };
    assert!(!status.message().contains("lagged"), "{status:?}");
    drop(feed);
    assert!(next(&mut healthy_stream).await.unwrap().is_none());
    let report = finish(server).await;
    let evicted: u64 = report.shards.iter().map(|shard| shard.evicted).sum();
    assert_eq!(evicted, 1);
}

async fn until_status(
    stream: &mut Streaming<SubscribeUpdate>,
    received: &mut Vec<Received>,
) -> Status {
    loop {
        match next(stream).await {
            Ok(Some(update)) => received.push(Received::of(update)),
            Ok(None) => panic!("the stream ended without a status"),
            Err(status) => return status,
        }
    }
}

const FIRST_REPLAYABLE: u64 = 1;

async fn resumed_without_loss(
    server: &Server,
    status: &Status,
    mut received: Vec<Received>,
    feed: mpsc::Sender<Step>,
    updates: u64,
) {
    assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    let resume = resume_slot(status).expect("a drained stream names its resume slot");
    let last = received.last().map(|update| update.slot);
    assert!(
        last.is_none_or(|last| resume <= last.max(FIRST_REPLAYABLE)),
        "{status:?}"
    );
    let mut again = connect_tls(server).await;
    let request = SubscribeRequest {
        from_slot: Some(resume),
        ..everything()
    };
    let mut resumed = subscribe(&mut again, request).await;
    drop(feed);
    received.extend(
        collect(&mut resumed)
            .await
            .into_iter()
            .filter(|update| last.is_none_or(|last| update.slot > last)),
    );
    let slots: Vec<u64> = received.iter().map(|update| update.slot).collect();
    assert_eq!(slots, (0..updates).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_key_update_drains_its_connection_with_a_resumable_status() {
    const UPDATES: u64 = 8;
    if !kernel_tls() {
        return;
    }
    let (server, feed) = steered(secured(config(1, 1)));
    let connector = TlsConnector::new(support::address(&server), tls::fixtures::any_client());
    let key_update = Arc::clone(&connector.key_update);
    let mut client = connect_with(connector).await;
    let mut stream = subscribe(&mut client, everything()).await;
    feed.send(account(0, 1)).unwrap();
    let mut received = vec![Received::of(next(&mut stream).await.unwrap().unwrap())];

    key_update.store(true, Relaxed);
    for slot in 1..UPDATES {
        feed.send(account(slot, 1)).unwrap();
    }
    let status = timeout(PATIENCE, until_status(&mut stream, &mut received))
        .await
        .expect("the server kept a connection it can no longer read");

    resumed_without_loss(&server, &status, received, feed, UPDATES).await;
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_never_completes_the_handshake_is_closed_at_the_bound() {
    if !kernel_tls() {
        return;
    }
    let (server, feed) = steered(secured(ServeConfig {
        keepalive: Keepalive {
            interval: Duration::from_secs(60),
            timeout: HANDSHAKE_BOUND,
            ..Keepalive::default()
        },
        ..config(1, 0)
    }));
    let started = Instant::now();
    let mut silent = TcpStream::connect(support::address(&server)).await.unwrap();

    let mut sink = Vec::new();
    timeout(PATIENCE, silent.read_to_end(&mut sink))
        .await
        .unwrap()
        .ok();

    assert!(started.elapsed() >= HANDSHAKE_BOUND);
    assert!(sink.is_empty());
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_unix_listener_stays_plain_beside_a_tls_tcp_listener() {
    if !kernel_tls() {
        return;
    }
    let path = socket_path("tls-beside");
    let server = replay_capture(secured(ServeConfig {
        listen: vec![
            Listen::Tcp(([127, 0, 0, 1], 0).into()),
            Listen::Unix(path.clone()),
        ],
        ..config(2, 2)
    }));
    let (mut secured, mut plain) = (connect_tls(&server).await, connect_unix(&path).await);
    let mut secured_stream = subscribe(&mut secured, everything()).await;
    let mut plain_stream = subscribe(&mut plain, everything()).await;

    let (a, b) = tokio::join!(collect(&mut secured_stream), collect(&mut plain_stream));

    assert_eq!(a, expected_everything());
    assert_eq!(a, b);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_aes_gcm_connection_nearing_its_record_limit_drains_with_a_resumable_status() {
    if !kernel_tls() {
        return;
    }
    for client in aes_gcm_only() {
        drains_before_its_record_limit(client).await;
    }
}

async fn drains_before_its_record_limit(client: Arc<ClientConfig>) {
    const UPDATES: u64 = 96;
    const DATA: usize = 512 << 10;
    const RECORDS: u64 = 2_000;
    const _: () = assert!((UPDATES as usize * DATA) >> 14 > RECORDS as usize * 3 / 2);
    let (server, feed) = steered(ServeConfig {
        tls: Some(tls::fixtures::files().with_aes_gcm_records(RECORDS)),
        journal: RETAINS_EVERY_LARGE_UPDATE,
        ..config(1, 1)
    });
    let mut client = connect_as(&server, client).await;
    let mut stream = subscribe(&mut client, everything()).await;

    let mut received = Vec::new();
    let mut status = None;
    let mut fed = 0;
    while status.is_none() && fed < UPDATES {
        feed.send(account_with_data(fed, 1, DATA)).unwrap();
        fed += 1;
        match next(&mut stream).await {
            Ok(Some(update)) => received.push(Received::of(update)),
            Ok(None) => panic!("the stream ended without a status"),
            Err(ended) => status = Some(ended),
        }
    }
    let status = status.expect("the stream outlived its record limit");
    for slot in fed..UPDATES {
        feed.send(account_with_data(slot, 1, DATA)).unwrap();
    }
    assert!(!received.is_empty());
    assert!(received.iter().all(|update| update.data.len() == DATA));

    resumed_without_loss(&server, &status, received, feed, UPDATES).await;
    let report = finish(server).await;
    let evicted: u64 = report.shards.iter().map(|shard| shard.evicted).sum();
    assert_eq!(evicted, 0);
}
