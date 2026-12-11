use super::support::{self, Client, Step, Update, config, connect, replay_capture};

use {
    crate::{
        account::AccountMeta,
        account_assembly::AccountLanes,
        account_event::AccountHeader,
        rejecting::{RejectedUpdates, Rejection},
        request::Rejected,
        serve::{ServeConfig, ServeReport, Server, start},
    },
    grpc_hydrant::quota::{Enforcement, QuotaConfig},
    http::{Uri, uri::PathAndQuery},
    hydrant::{
        acceptor::Endpoint as Listen,
        journal::{Cause, Ended, JournalConfig, Lost, Writer},
        pump::{INLINE_DRAFTS, Polled, Source},
        ring,
        shutdown::{ShutdownSignal, Signals},
    },
    hyper_util::rt::TokioIo,
    std::{
        io::{self, BufRead, BufReader},
        os::unix::process::CommandExt,
        path::{Path, PathBuf},
        process::{Command, Stdio},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
            mpsc,
        },
        task::{Context, Poll},
        thread,
        time::{Duration, Instant},
    },
    tokio::{
        io::AsyncReadExt,
        net::{TcpSocket, TcpStream, UnixStream},
        sync::mpsc as async_mpsc,
        time::timeout,
    },
    tokio_stream::{iter, wrappers::ReceiverStream},
    tonic::{
        Code, Status, Streaming,
        codegen::{BoxFuture, Service},
        transport::Endpoint,
    },
    yellowstone_grpc_proto::geyser::{
        CommitmentLevel, GetSlotRequest, GetVersionRequest, PingRequest,
        SubscribeReplayInfoRequest, SubscribeRequest, SubscribeRequestAccountsDataSlice,
        SubscribeRequestFilterAccounts, SubscribeRequestFilterSlots, SubscribeRequestPing,
        SubscribeUpdate, geyser_client::GeyserClient, subscribe_update::UpdateOneof,
    },
};

#[derive(Clone, PartialEq, prost::Message)]
struct HealthCheckRequest {
    #[prost(string, tag = "1")]
    service: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct HealthCheckResponse {
    #[prost(int32, tag = "1")]
    status: i32,
}

const PATIENCE: Duration = Duration::from_secs(10);
const SLOW_PING: Duration = Duration::from_secs(3_600);
const STALL_PING: Duration = Duration::from_millis(200);

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Received {
    pub(super) filters: Vec<String>,
    pubkey: Vec<u8>,
    owner: Vec<u8>,
    lamports: u64,
    pub(super) data: Vec<u8>,
    pub(super) slot: u64,
    write_version: u64,
}

impl Received {
    pub(super) fn of(update: SubscribeUpdate) -> Self {
        let Some(UpdateOneof::Account(account)) = update.update_oneof else {
            panic!("expected an account update, got {update:?}");
        };
        let info = account.account.unwrap();
        Self {
            filters: update.filters,
            pubkey: info.pubkey,
            owner: info.owner,
            lamports: info.lamports,
            data: info.data,
            slot: account.slot,
            write_version: info.write_version,
        }
    }

    pub(super) fn expected(update: &Update, filter: &str) -> Self {
        let header = &update.header;
        Self {
            filters: vec![filter.to_string()],
            pubkey: header.pubkey.to_bytes().to_vec(),
            owner: header.owner.to_bytes().to_vec(),
            lamports: header.lamports,
            data: update.data().to_vec(),
            slot: header.slot,
            write_version: header.write_version,
        }
    }
}

pub(super) async fn finish(server: Server) -> ServeReport {
    tokio::task::spawn_blocking(move || server.join().unwrap())
        .await
        .unwrap()
}

fn accounts(filters: &[(&str, SubscribeRequestFilterAccounts)]) -> SubscribeRequest {
    SubscribeRequest {
        accounts: filters
            .iter()
            .map(|(name, filter)| (name.to_string(), filter.clone()))
            .collect(),
        ..Default::default()
    }
}

pub(super) fn everything() -> SubscribeRequest {
    accounts(&[("all", SubscribeRequestFilterAccounts::default())])
}

fn owned_by(name: &str, owner: Vec<u8>) -> SubscribeRequest {
    let owner = bs58::encode(owner).into_string();
    let filter = SubscribeRequestFilterAccounts {
        owner: vec![owner],
        ..Default::default()
    };
    accounts(&[(name, filter)])
}

async fn subscribe(client: &mut Client, request: SubscribeRequest) -> Streaming<SubscribeUpdate> {
    client
        .subscribe(iter([request]))
        .await
        .unwrap()
        .into_inner()
}

async fn next_any(
    stream: &mut Streaming<SubscribeUpdate>,
) -> Result<Option<SubscribeUpdate>, Status> {
    timeout(PATIENCE, stream.message())
        .await
        .expect("stream stalled")
}

fn is_ping(update: &SubscribeUpdate) -> bool {
    matches!(update.update_oneof, Some(UpdateOneof::Ping(_)))
}

pub(super) async fn next(
    stream: &mut Streaming<SubscribeUpdate>,
) -> Result<Option<SubscribeUpdate>, Status> {
    loop {
        match next_any(stream).await {
            Ok(Some(update)) if is_ping(&update) => {}
            other => return other,
        }
    }
}

pub(super) async fn collect(stream: &mut Streaming<SubscribeUpdate>) -> Vec<Received> {
    let mut received = Vec::new();
    while let Some(update) = next(stream).await.unwrap() {
        received.push(Received::of(update));
    }
    received
}

async fn first_error(client: &mut Client, request: SubscribeRequest) -> Status {
    let mut stream = subscribe(client, request).await;
    next(&mut stream).await.unwrap_err()
}

#[tokio::test(flavor = "multi_thread")]
async fn subscribe_all_receives_every_account_once_in_journal_order() {
    let server = replay_capture(config(1, 1));
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;

    let received = collect(&mut stream).await;

    let expected: Vec<Received> = support::capture_accounts()
        .iter()
        .map(|record| Received::expected(record, "all"))
        .collect();
    assert!(expected.len() > 1000);
    assert_eq!(received, expected);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_filter_receives_exactly_the_matching_subset() {
    let records = support::capture_accounts();
    let owner = records[records.len() / 2].header.owner;
    let server = replay_capture(config(1, 1));
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, owned_by("mine", owner.to_bytes().to_vec())).await;

    let received = collect(&mut stream).await;

    let expected: Vec<Received> = records
        .iter()
        .filter(|update| update.header.owner == owner)
        .map(|record| Received::expected(record, "mine"))
        .collect();
    assert!(!expected.is_empty() && expected.len() < records.len());
    assert_eq!(received, expected);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_clients_on_different_shards_both_receive_everything() {
    let server = replay_capture(config(2, 2));
    let (mut first, mut second) = (connect(&server).await, connect(&server).await);
    let mut first_stream = subscribe(&mut first, everything()).await;
    let mut second_stream = subscribe(&mut second, everything()).await;

    let (a, b) = tokio::join!(collect(&mut first_stream), collect(&mut second_stream));

    let report = finish(server).await;
    assert_eq!(a.len(), support::capture_accounts().len());
    assert_eq!(a, b);
    assert!(
        report
            .shards
            .iter()
            .all(|shard| shard.delivered == a.len() as u64)
    );
}

struct Steered {
    rx: mpsc::Receiver<Step>,
}

impl Steered {
    fn poll_from(rx: &mpsc::Receiver<Step>, writer: &mut Writer<AccountMeta>) -> Polled {
        match rx.try_recv() {
            Ok(step) => step.apply(writer),
            Err(mpsc::TryRecvError::Empty) => Polled::Empty,
            Err(mpsc::TryRecvError::Disconnected) => Polled::End,
        }
    }
}

impl Source for Steered {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = AccountLanes::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<AccountMeta>) -> Polled {
        Self::poll_from(&self.rx, writer)
    }

    fn idle(&mut self) {
        thread::sleep(Duration::from_millis(1));
    }
}

struct Screened {
    rx: mpsc::Receiver<Step>,
    rejection: Rejection,
}

impl Source for Screened {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = AccountLanes::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<AccountMeta>) -> Polled {
        match self.rx.try_recv() {
            Ok(Step::Update(update)) => {
                let read = ring::Step::Event(update.sealed(writer));
                self.rejection.commit(read, writer)
            }
            Ok(step) => step.apply(writer),
            Err(mpsc::TryRecvError::Empty) => Polled::Empty,
            Err(mpsc::TryRecvError::Disconnected) => Polled::End,
        }
    }

    fn idle(&mut self) {
        thread::sleep(Duration::from_millis(1));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_update_from_a_rejected_owner_never_reaches_the_journal_or_a_subscriber() {
    const REJECTED_OWNER: u8 = 7;
    let rejected = RejectedUpdates::default();
    let rejection = Rejection {
        owners: Rejected::listing(vec![support::key(REJECTED_OWNER)]),
        rejected: rejected.clone(),
    };
    let (feed, rx) = mpsc::channel();
    let server = start(
        Screened { rx, rejection },
        ShutdownSignal::process(),
        config(1, 1),
    )
    .unwrap();
    let mut client = connect(&server).await;
    let named = |pubkeys: &[u8]| SubscribeRequestFilterAccounts {
        account: pubkeys
            .iter()
            .map(|key| support::key(*key).to_string())
            .collect(),
        ..Default::default()
    };
    let mut stream = subscribe(&mut client, accounts(&[("named", named(&[1, 2]))])).await;

    feed.send(account(1, REJECTED_OWNER)).unwrap();
    feed.send(account(2, 3)).unwrap();
    drop(feed);
    let received = collect(&mut stream).await;

    let report = finish(server).await;
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].slot, 2);
    assert_eq!(report.pump.events, 1);
    assert_eq!(rejected.count(), 1);
}

fn account(slot: u64, owner: u8) -> Step {
    account_with_data(slot, owner, 8)
}

pub(super) fn account_with_data(slot: u64, owner: u8, data_len: usize) -> Step {
    let header = support::header_for(slot, slot as u8, owner);
    Step::Update(Box::new(Update::new(header, vec![owner; data_len])))
}

pub(super) fn steered(config: ServeConfig) -> (Server, mpsc::Sender<Step>) {
    steered_until(ShutdownSignal::process(), config)
}

pub(super) fn steered_until(
    shutdown: ShutdownSignal,
    config: ServeConfig,
) -> (Server, mpsc::Sender<Step>) {
    let (feed, rx) = mpsc::channel();
    (start(Steered { rx }, shutdown, config).unwrap(), feed)
}

pub(super) fn resume_slot(status: &Status) -> Option<u64> {
    status
        .metadata()
        .get("x-hydrant-resume-slot")?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

fn owner_filter(name: &str, owner: u8) -> SubscribeRequest {
    owned_by(name, vec![owner; 32])
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_never_reads_is_closed_as_lagged_while_another_is_unaffected() {
    const BATCHES: u64 = 200;
    const BATCH: u64 = 20;
    const DATA: usize = 16_000;
    let (server, feed) = steered(ServeConfig {
        journal: JournalConfig {
            budget: support::EVICTING_BUDGET,
            ports: 2,
            ..JournalConfig::default()
        },
        ping_interval: SLOW_PING,
        ..config(2, 2)
    });
    let (mut stalled, mut healthy) = (connect(&server).await, connect(&server).await);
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
    drop(feed);
    assert!(next(&mut healthy_stream).await.unwrap().is_none());

    let mut delivered = 0;
    let status = loop {
        match next(&mut stalled_stream).await {
            Ok(Some(_)) => delivered += 1,
            Ok(None) => panic!("the stalled client must be closed with a status"),
            Err(status) => break status,
        }
    };
    assert!(delivered < BATCHES * BATCH);
    assert_eq!(status.code(), Code::Internal);
    assert!(status.message().contains("lagged to send an update"));
    assert!(status.message().contains("resubscribe with from_slot"));
    assert!(resume_slot(&status).is_some());
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_never_reads_is_reset_once_the_journal_passes_it_and_the_others_are_unaffected()
 {
    const BATCHES: u64 = 200;
    const BATCH: u64 = 20;
    const DATA: usize = 16_000;
    let (server, feed) = steered(ServeConfig {
        journal: JournalConfig {
            budget: support::EVICTING_BUDGET,
            ports: 1,
            ..JournalConfig::default()
        },
        ping_interval: STALL_PING,
        ..config(1, 2)
    });
    let (mut stalled, mut healthy) = (connect(&server).await, connect(&server).await);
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
    assert!(resume_slot(&status).is_none());
    drop(feed);
    assert!(next(&mut healthy_stream).await.unwrap().is_none());
    let report = finish(server).await;
    let (evicted, lagged): (u64, u64) = report
        .shards
        .iter()
        .fold((0, 0), |(evicted, lagged), shard| {
            (evicted + shard.evicted, lagged + shard.lagged)
        });
    assert_eq!((evicted, lagged), (1, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stream_that_never_reads_is_reset_alone_and_its_sibling_on_the_same_connection_is_unaffected()
 {
    const BATCHES: u64 = 200;
    const BATCH: u64 = 20;
    const DATA: usize = 16_000;
    const UPDATES: u64 = BATCHES * BATCH + 1;
    let (server, feed) = steered(ServeConfig {
        journal: JournalConfig {
            budget: support::EVICTING_BUDGET,
            ports: 1,
            ..JournalConfig::default()
        },
        ping_interval: STALL_PING,
        ..config(1, 2)
    });
    let mut client = connect(&server).await;
    let mut stalled_stream = subscribe(&mut client.clone(), everything()).await;
    let mut healthy_stream = subscribe(&mut client, everything()).await;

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
            Ok(None) => panic!("the stalled stream must be reset"),
            Err(status) => break status,
        }
    };
    assert!(!status.message().contains("lagged"), "{status:?}");
    drop(feed);
    assert!(next(&mut healthy_stream).await.unwrap().is_none());
    let report = finish(server).await;
    assert_eq!(report.pump.events, UPDATES);
    let (evicted, lagged): (u64, u64) = report
        .shards
        .iter()
        .fold((0, 0), |(evicted, lagged), shard| {
            (evicted + shard.evicted, lagged + shard.lagged)
        });
    assert_eq!((evicted, lagged), (1, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn replacing_the_filters_mid_stream_takes_effect_and_a_ping_is_answered() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let (requests, receiver) = async_mpsc::channel(8);
    requests.send(owner_filter("a", 1)).await.unwrap();
    let mut stream = client
        .subscribe(ReceiverStream::new(receiver))
        .await
        .unwrap()
        .into_inner();

    feed.send(account(1, 1)).unwrap();
    feed.send(account(2, 2)).unwrap();
    feed.send(account(3, 1)).unwrap();
    let first = Received::of(next(&mut stream).await.unwrap().unwrap());
    assert_eq!((first.slot, first.filters), (1, vec!["a".to_string()]));
    let routed_past_the_unmatched = Received::of(next(&mut stream).await.unwrap().unwrap());
    assert_eq!(routed_past_the_unmatched.slot, 3);

    requests.send(owner_filter("b", 2)).await.unwrap();
    let ping = SubscribeRequest {
        ping: Some(SubscribeRequestPing { id: 9 }),
        ..Default::default()
    };
    requests.send(ping).await.unwrap();
    let mut unmatched = 0;
    loop {
        let update = next(&mut stream).await.unwrap().unwrap();
        if support::pong_id(&update) == Some(9) {
            break;
        }
        unmatched += 1;
    }
    assert_eq!(unmatched, 0);

    feed.send(account(4, 1)).unwrap();
    feed.send(account(5, 2)).unwrap();
    let second = Received::of(next(&mut stream).await.unwrap().unwrap());
    assert_eq!((second.slot, second.filters), (5, vec!["b".to_string()]));

    drop(feed);
    assert!(next(&mut stream).await.unwrap().is_none());
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn from_slot_replays_the_journal_and_continues_live() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let mut first = subscribe(&mut client, everything()).await;
    for slot in 1..=6 {
        feed.send(account(slot, 1)).unwrap();
    }
    while Received::of(next(&mut first).await.unwrap().unwrap()).slot != 6 {}

    let mut late = subscribe(
        &mut client,
        SubscribeRequest {
            from_slot: Some(4),
            ..everything()
        },
    )
    .await;
    feed.send(account(7, 1)).unwrap();
    drop(feed);

    let slots: Vec<u64> = collect(&mut late).await.iter().map(|r| r.slot).collect();
    assert_eq!(slots, [4, 5, 6, 7]);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_replay_never_delivers_a_record_older_than_from_slot() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let mut first = subscribe(&mut client, everything()).await;
    for slot in [1, 2, 6, 4, 7] {
        feed.send(account(slot, 1)).unwrap();
    }
    while Received::of(next(&mut first).await.unwrap().unwrap()).slot != 7 {}

    let mut late = subscribe(
        &mut client,
        SubscribeRequest {
            from_slot: Some(5),
            ..everything()
        },
    )
    .await;
    drop(feed);

    let slots: Vec<u64> = collect(&mut late).await.iter().map(|r| r.slot).collect();
    assert_eq!(slots, [6, 7]);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_later_request_on_a_live_stream_ignores_from_slot() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let (requests, receiver) = async_mpsc::channel(8);
    requests.send(owner_filter("a", 1)).await.unwrap();
    let mut stream = client
        .subscribe(ReceiverStream::new(receiver))
        .await
        .unwrap()
        .into_inner();
    for slot in 1..=3 {
        feed.send(account(slot, 1)).unwrap();
        assert_eq!(
            Received::of(next(&mut stream).await.unwrap().unwrap()).slot,
            slot
        );
    }

    requests
        .send(SubscribeRequest {
            from_slot: Some(1),
            ..owner_filter("b", 1)
        })
        .await
        .unwrap();
    feed.send(account(4, 1)).unwrap();
    drop(feed);

    let slots: Vec<u64> = collect(&mut stream).await.iter().map(|r| r.slot).collect();
    assert_eq!(slots, [4]);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn from_slot_older_than_the_journal_retains_is_out_of_range() {
    let (server, feed) = steered(ServeConfig {
        journal: JournalConfig {
            budget: support::EVICTING_BUDGET,
            ports: 1,
            ..JournalConfig::default()
        },
        ..config(1, 1)
    });
    let mut client = connect(&server).await;
    let mut first = subscribe(&mut client, everything()).await;
    for slot in 1..=support::EVICTING_UPDATES {
        feed.send(account_with_data(slot, 1, support::EVICTING_PAYLOAD))
            .unwrap();
        assert_eq!(
            Received::of(next(&mut first).await.unwrap().unwrap()).slot,
            slot
        );
    }

    let status = first_error(
        &mut client,
        SubscribeRequest {
            from_slot: Some(2),
            ..everything()
        },
    )
    .await;

    assert_eq!(status.code(), Code::OutOfRange);
    let first_available = resume_slot(&status).unwrap();
    assert!(first_available > 2 && first_available <= support::EVICTING_UPDATES);
    assert_eq!(
        status.message(),
        format!(
            "broadcast from 2 is not available, last available: {first_available}, resubscribe with from_slot {first_available}"
        )
    );
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn from_slot_on_an_empty_journal_is_out_of_range_without_a_resume_slot() {
    let (shutdown, trigger) = ShutdownSignal::manual();
    let (server, feed) = steered_until(shutdown, config(1, 1));
    let mut client = connect(&server).await;

    let status = first_error(
        &mut client,
        SubscribeRequest {
            from_slot: Some(5),
            ..everything()
        },
    )
    .await;

    assert_eq!(status.code(), Code::OutOfRange);
    assert_eq!(status.message(), "broadcast from 5 is not available");
    assert_eq!(resume_slot(&status), None);
    trigger.request();
    finish(server).await;
    drop(feed);
}

#[tokio::test(flavor = "multi_thread")]
async fn subscribe_replay_info_reports_the_complete_floor_and_u64_max_before_the_first_record() {
    let (server, feed) = steered(ServeConfig {
        journal: JournalConfig {
            budget: support::EVICTING_BUDGET,
            ports: 1,
            ..JournalConfig::default()
        },
        ..config(1, 1)
    });
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;
    let before = client
        .subscribe_replay_info(SubscribeReplayInfoRequest {})
        .await
        .unwrap();
    for slot in 1..=support::EVICTING_UPDATES {
        feed.send(account_with_data(slot, 1, support::EVICTING_PAYLOAD))
            .unwrap();
        next(&mut stream).await.unwrap().unwrap();
    }

    let after = client
        .subscribe_replay_info(SubscribeReplayInfoRequest {})
        .await
        .unwrap();

    assert_eq!(before.into_inner().first_available, Some(u64::MAX));
    assert!(
        after
            .into_inner()
            .first_available
            .is_some_and(|slot| slot > 1)
    );
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gap_in_the_journal_closes_the_stream_with_a_resubscribe_status() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;
    feed.send(account(1, 1)).unwrap();
    feed.send(Step::Gap(Cause::Reconnected, Lost::Unknown))
        .unwrap();
    feed.send(account(2, 1)).unwrap();

    assert_eq!(
        Received::of(next(&mut stream).await.unwrap().unwrap()).slot,
        1
    );
    let status = next(&mut stream).await.unwrap_err();

    assert_eq!(status.code(), Code::DataLoss);
    assert!(status.message().contains("resubscribe with from_slot"));
    assert!(resume_slot(&status).is_some_and(|slot| slot >= 1));
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_publisher_death_closes_subscribers_with_a_message_that_names_it() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;
    feed.send(account(1, 1)).unwrap();
    feed.send(Step::Gap(Cause::PublisherGone, Lost::Unknown))
        .unwrap();

    assert_eq!(
        Received::of(next(&mut stream).await.unwrap().unwrap()).slot,
        1
    );
    let status = next(&mut stream).await.unwrap_err();

    assert_eq!(status.code(), Code::DataLoss);
    assert!(
        status.message().starts_with(
            "the validator stopped publishing, updates after its last one may be lost"
        )
    );
    assert!(resume_slot(&status).is_some_and(|slot| slot >= 1));
    drop(feed);
    let report = finish(server).await;
    assert_eq!(report.pump.by_cause[Cause::PublisherGone.index()], 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn ring_drops_close_subscribers_with_data_loss_and_count_the_lost_accounts() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;

    feed.send(account(1, 1)).unwrap();
    assert_eq!(
        Received::of(next(&mut stream).await.unwrap().unwrap()).slot,
        1
    );

    feed.send(Step::Gap(
        Cause::Dropped { lane: 2, events: 3 },
        Lost::Unknown,
    ))
    .unwrap();
    let status = next(&mut stream).await.unwrap_err();
    assert_eq!(status.code(), Code::DataLoss);
    assert!(
        status.message().starts_with(
            "stream gap (Dropped { lane: 2, accounts: 3 }), resubscribe with from_slot "
        )
    );

    drop(feed);
    let report = finish(server).await;
    assert_eq!(
        report.pump.by_cause[Cause::Dropped { lane: 0, events: 0 }.index()],
        1
    );
    assert_eq!(report.pump.gaps(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_hydrant_cannot_serve_are_rejected_with_a_status() {
    let (server, feed) = steered(config(1, 0));
    let mut client = connect(&server).await;
    let opener = subscribe(&mut client, everything()).await;
    let slots = SubscribeRequest {
        slots: [("s".to_string(), SubscribeRequestFilterSlots::default())].into(),
        ..everything()
    };
    let confirmed = SubscribeRequest {
        commitment: Some(CommitmentLevel::Confirmed as i32),
        ..everything()
    };
    let malformed = accounts(&[(
        "bad",
        SubscribeRequestFilterAccounts {
            account: vec!["not a pubkey".into()],
            ..Default::default()
        },
    )]);

    let slots = first_error(&mut client, slots).await;
    let confirmed = first_error(&mut client, confirmed).await;
    let malformed = first_error(&mut client, malformed).await;

    assert_eq!(slots.code(), Code::Unimplemented);
    assert!(slots.message().contains("slots"));
    assert_eq!(confirmed.code(), Code::Unimplemented);
    assert!(confirmed.message().contains("CONFIRMED"));
    assert_eq!(malformed.code(), Code::InvalidArgument);
    drop((feed, opener));
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn unary_ping_and_version_work_and_other_methods_are_unimplemented() {
    let (server, feed) = steered(config(1, 0));
    let mut client = connect(&server).await;
    let opener = subscribe(&mut client, everything()).await;

    let pong = client.ping(PingRequest { count: 7 }).await.unwrap();
    let version = client.get_version(GetVersionRequest {}).await.unwrap();
    let slot = client
        .get_slot(GetSlotRequest::default())
        .await
        .unwrap_err();

    assert_eq!(pong.into_inner().count, 7);
    let version = version.into_inner().version;
    assert!(
        version.starts_with(r#"{"version":{"package":"hydrant","version":""#),
        "{version}"
    );
    assert!(version.contains(env!("CARGO_PKG_VERSION")));
    assert_eq!(slot.code(), Code::Unimplemented);
    drop((feed, opener));
    finish(server).await;
}

fn with_token<T>(message: T, token: Option<&str>) -> tonic::Request<T> {
    let mut request = tonic::Request::new(message);
    if let Some(token) = token {
        request
            .metadata_mut()
            .insert("x-token", token.parse().unwrap());
    }
    request
}

async fn subscribe_refusal(client: &mut Client, token: Option<&str>) -> Option<Status> {
    let request = with_token(iter([everything()]), token);
    match client.subscribe(request).await {
        Err(status) => Some(status),
        Ok(stream) => next_any(&mut stream.into_inner()).await.err(),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_configured_x_token_is_required_on_every_served_method() {
    const TOKEN: &str = "secret";
    let metrics = support::free_address();
    let (server, feed) = steered(ServeConfig {
        x_token: Some(TOKEN.parse().unwrap()),
        metrics: Some(metrics),
        ..config(1, 0)
    });
    let mut client = connect(&server).await;

    for presented in [None, Some("wrong"), Some("")] {
        let ping = client
            .ping(with_token(PingRequest { count: 1 }, presented))
            .await
            .unwrap_err();
        let version = client
            .get_version(with_token(GetVersionRequest {}, presented))
            .await
            .unwrap_err();
        let replay = client
            .subscribe_replay_info(with_token(SubscribeReplayInfoRequest {}, presented))
            .await
            .unwrap_err();
        let subscribe = subscribe_refusal(&mut client, presented).await.unwrap();
        for status in [ping, version, replay, subscribe] {
            assert_eq!(status.code(), Code::Unauthenticated, "{presented:?}");
            assert_eq!(status.message(), "No valid auth token", "{presented:?}");
        }
    }

    let pong = client
        .ping(with_token(PingRequest { count: 3 }, Some(TOKEN)))
        .await
        .unwrap();
    assert_eq!(pong.into_inner().count, 3);
    assert!(subscribe_refusal(&mut client, Some(TOKEN)).await.is_none());
    for presented in [None, Some("wrong")] {
        let unserved = client
            .get_slot(with_token(GetSlotRequest::default(), presented))
            .await
            .unwrap_err();
        assert_eq!(unserved.code(), Code::Unauthenticated, "{presented:?}");
    }
    let unserved = client
        .get_slot(with_token(GetSlotRequest::default(), Some(TOKEN)))
        .await
        .unwrap_err();
    assert_eq!(unserved.code(), Code::Unimplemented);
    let body = support::scrape(metrics);
    assert_eq!(support::series(&body, "hydrant_unauthorized_total"), 14);
    assert_eq!(support::series(&body, "hydrant_authorized_total"), 3);
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_configured_x_token_the_header_is_ignored() {
    let (server, feed) = steered(config(1, 0));
    let mut client = connect(&server).await;

    for presented in [None, Some("anything")] {
        let pong = client
            .ping(with_token(PingRequest { count: 5 }, presented))
            .await
            .unwrap();
        assert_eq!(pong.into_inner().count, 5);
    }
    drop(feed);
    finish(server).await;
}

async fn health_client(server: &Server) -> tonic::client::Grpc<tonic::transport::Channel> {
    let channel = Endpoint::from_shared(format!("http://{}", support::address(server)))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = tonic::client::Grpc::new(channel);
    client.ready().await.unwrap();
    client
}

fn health_request(service: &str) -> tonic::Request<HealthCheckRequest> {
    tonic::Request::new(HealthCheckRequest {
        service: service.into(),
    })
}

fn health_codec() -> tonic_prost::ProstCodec<HealthCheckRequest, HealthCheckResponse> {
    tonic_prost::ProstCodec::default()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_health_service_checks_the_overall_and_geyser_names_even_behind_a_token() {
    const SERVING: i32 = 1;
    let (server, feed) = steered(ServeConfig {
        x_token: Some("secret".parse().unwrap()),
        ..config(1, 0)
    });
    let mut client = health_client(&server).await;
    let path = PathAndQuery::from_static("/grpc.health.v1.Health/Check");

    for name in ["", "geyser.Geyser"] {
        client.ready().await.unwrap();
        let answer = client
            .unary(health_request(name), path.clone(), health_codec())
            .await
            .unwrap();
        assert_eq!(answer.into_inner().status, SERVING, "{name:?}");
    }
    client.ready().await.unwrap();
    let unknown = client
        .unary(health_request("other"), path, health_codec())
        .await
        .unwrap_err();

    assert_eq!(unknown.code(), Code::NotFound);
    assert_eq!(unknown.message(), "service not registered");
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn watching_health_announces_serving_then_stays_open() {
    const SERVING: i32 = 1;
    let (server, feed) = steered(config(1, 0));
    let mut client = health_client(&server).await;
    let path = PathAndQuery::from_static("/grpc.health.v1.Health/Watch");

    let mut watching = client
        .server_streaming(
            health_request("geyser.Geyser"),
            path.clone(),
            health_codec(),
        )
        .await
        .unwrap()
        .into_inner();
    let first = next_any_of(&mut watching).await.unwrap().unwrap();
    let silence = timeout(Duration::from_millis(300), watching.message()).await;
    client.ready().await.unwrap();
    let unknown = client
        .server_streaming(health_request("other"), path, health_codec())
        .await
        .unwrap_err();

    assert_eq!(first.status, SERVING);
    assert!(silence.is_err());
    assert_eq!(unknown.code(), Code::NotFound);
    drop((watching, feed));
    finish(server).await;
}

async fn next_any_of<T: Send + 'static>(stream: &mut Streaming<T>) -> Result<Option<T>, Status> {
    timeout(PATIENCE, stream.message())
        .await
        .expect("stream stalled")
}

const LOOPBACK_SEGMENT: u32 = 1 << 16;
const SMALL_RECEIVE_BUFFER: u32 = 2 * LOOPBACK_SEGMENT;

#[derive(Clone)]
struct SmallReceiveBuffer;

impl Service<Uri> for SmallReceiveBuffer {
    type Response = TokioIo<TcpStream>;
    type Error = io::Error;
    type Future = BoxFuture<Self::Response, io::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        Box::pin(async move {
            let socket = TcpSocket::new_v4()?;
            socket.set_recv_buffer_size(SMALL_RECEIVE_BUFFER)?;
            let address = format!("{}:{}", uri.host().unwrap(), uri.port_u16().unwrap());
            Ok(TokioIo::new(
                socket.connect(address.parse().unwrap()).await?,
            ))
        })
    }
}

fn limited(subscriptions: usize, enforcement: Enforcement) -> ServeConfig {
    ServeConfig {
        quotas: QuotaConfig {
            subscriptions,
            enforcement,
            trust_subscription_id: true,
            ..QuotaConfig::default()
        },
        ..config(1, 0)
    }
}

async fn subscribe_as(
    client: &mut Client,
    subscriber: Option<&str>,
) -> Result<Streaming<SubscribeUpdate>, Status> {
    let mut request = tonic::Request::new(iter([everything()]));
    if let Some(subscriber) = subscriber {
        let id = subscriber.parse().unwrap();
        request.metadata_mut().insert("x-subscription-id", id);
    }
    client
        .subscribe(request)
        .await
        .map(tonic::Response::into_inner)
}

async fn admitted_once_released(client: &mut Client, subscriber: Option<&str>) {
    let started = Instant::now();
    while subscribe_as(client, subscriber).await.is_err() {
        assert!(
            started.elapsed() < PATIENCE,
            "the subscription was not released"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_subscriber_over_its_limit_is_refused_by_id_and_admitted_again_once_a_stream_closes() {
    let (server, feed) = steered(limited(1, Enforcement::Refuse));
    let mut client = connect(&server).await;
    let held = subscribe_as(&mut client, Some("alpha")).await.unwrap();

    let refused = subscribe_as(&mut client, Some("alpha")).await.unwrap_err();
    let other = subscribe_as(&mut client, Some("beta")).await;

    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert_eq!(refused.message(), "max subscription limit exceeded");
    assert!(other.is_ok());
    drop(held);
    admitted_once_released(&mut client, Some("alpha")).await;
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn without_the_header_the_peer_address_is_the_subscriber() {
    let (server, feed) = steered(limited(1, Enforcement::Refuse));
    let mut client = connect(&server).await;
    let _held = subscribe_as(&mut client, None).await.unwrap();

    let refused = subscribe_as(&mut client, None).await.unwrap_err();
    let named = subscribe_as(&mut client, Some("named")).await;

    assert_eq!(refused.code(), Code::ResourceExhausted);
    assert!(named.is_ok());
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_untrusted_subscription_id_is_ignored_and_the_peer_address_is_the_subscriber() {
    let (server, feed) = steered(ServeConfig {
        quotas: QuotaConfig {
            subscriptions: 1,
            enforcement: Enforcement::Refuse,
            ..QuotaConfig::default()
        },
        ..config(1, 0)
    });
    let mut client = connect(&server).await;
    let _held = subscribe_as(&mut client, Some("alpha")).await.unwrap();

    let refused = subscribe_as(&mut client, Some("beta")).await.unwrap_err();

    assert_eq!(refused.code(), Code::ResourceExhausted);
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn over_the_limit_without_enforcement_the_subscription_is_admitted() {
    let (server, feed) = steered(limited(1, Enforcement::Log));
    let mut client = connect(&server).await;
    let _first = subscribe_as(&mut client, Some("alpha")).await.unwrap();

    let second = subscribe_as(&mut client, Some("alpha")).await;

    assert!(second.is_ok());
    drop(feed);
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_unix_client_without_the_header_has_no_subscriber_to_count() {
    let path = socket_path("anonymous");
    let (server, feed) = steered(ServeConfig {
        listen: vec![Listen::Unix(path.clone())],
        ..limited(1, Enforcement::Refuse)
    });
    let mut client = connect_unix(&path).await;
    let _first = subscribe_as(&mut client, None).await.unwrap();

    let second = subscribe_as(&mut client, None).await;
    let named = subscribe_as(&mut client, Some("alpha")).await.unwrap();
    let refused = subscribe_as(&mut client, Some("alpha")).await.unwrap_err();

    assert!(second.is_ok());
    assert_eq!(refused.code(), Code::ResourceExhausted);
    drop((named, feed));
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_over_the_per_address_limit_is_closed_and_the_slot_is_released_on_close() {
    let (server, feed) = steered(ServeConfig {
        quotas: QuotaConfig {
            connections_per_ip: 1,
            ..QuotaConfig::default()
        },
        ..config(1, 0)
    });
    let mut first = connect(&server).await;
    first.ping(PingRequest { count: 1 }).await.unwrap();

    let mut second = TcpStream::connect(support::address(&server)).await.unwrap();
    let mut sink = Vec::new();
    let closed = timeout(PATIENCE, second.read_to_end(&mut sink)).await;

    assert!(closed.is_ok(), "the refused connection stayed open");
    drop(first);
    let started = Instant::now();
    loop {
        let mut again = connect(&server).await;
        if again.ping(PingRequest { count: 2 }).await.is_ok() {
            break;
        }
        assert!(started.elapsed() < PATIENCE, "the slot was not released");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(feed);
    finish(server).await;
}

struct UnixConnector(PathBuf);

impl Service<Uri> for UnixConnector {
    type Response = TokioIo<UnixStream>;
    type Error = io::Error;
    type Future = BoxFuture<Self::Response, io::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: Uri) -> Self::Future {
        let path = self.0.clone();
        Box::pin(async move { Ok(TokioIo::new(UnixStream::connect(path).await?)) })
    }
}

async fn connect_unix(path: &Path) -> Client {
    let channel = Endpoint::from_static("http://hydrant")
        .connect_with_connector(UnixConnector(path.to_path_buf()))
        .await
        .unwrap();
    GeyserClient::new(channel).max_decoding_message_size(64 << 20)
}

fn socket_path(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!("hydrant-{}-{name}.sock", std::process::id()))
}

fn expected_everything() -> Vec<Received> {
    support::capture_accounts()
        .iter()
        .map(|record| Received::expected(record, "all"))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_over_a_unix_socket_receives_every_account() {
    let path = socket_path("alone");
    let server = replay_capture(ServeConfig {
        listen: vec![Listen::Unix(path.clone())],
        ..config(1, 1)
    });
    let mut client = connect_unix(&path).await;
    let mut stream = subscribe(&mut client, everything()).await;

    let received = collect(&mut stream).await;

    assert_eq!(received, expected_everything());
    finish(server).await;
    assert!(!path.exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn two_listeners_serve_at_once_into_the_same_shards() {
    let path = socket_path("pair");
    let server = replay_capture(ServeConfig {
        listen: vec![
            Listen::Tcp(([127, 0, 0, 1], 0).into()),
            Listen::Unix(path.clone()),
        ],
        ..config(2, 2)
    });
    let (mut tcp, mut unix) = (connect(&server).await, connect_unix(&path).await);
    let mut tcp_stream = subscribe(&mut tcp, everything()).await;
    let mut unix_stream = subscribe(&mut unix, everything()).await;

    let (a, b) = tokio::join!(collect(&mut tcp_stream), collect(&mut unix_stream));

    assert_eq!(a, expected_everything());
    assert_eq!(a, b);
    finish(server).await;
}

async fn connect_slowly(server: &Server) -> Client {
    let endpoint = Endpoint::from_shared(format!("http://{}", support::address(server)))
        .unwrap()
        .initial_stream_window_size(Some(8 << 20))
        .initial_connection_window_size(Some(8 << 20));
    GeyserClient::new(
        endpoint
            .connect_with_connector(SmallReceiveBuffer)
            .await
            .unwrap(),
    )
    .max_decoding_message_size(64 << 20)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_client_still_gets_every_message_and_a_clean_status_after_the_source_ends() {
    const ACCOUNTS: u64 = 600;
    let (server, feed) = steered(config(1, 2));
    let (mut slow, mut fast) = (connect_slowly(&server).await, connect(&server).await);
    let mut slow_stream = subscribe(&mut slow, everything()).await;
    let mut fast_stream = subscribe(&mut fast, everything()).await;
    let fast_reader = tokio::spawn(async move { collect(&mut fast_stream).await.len() });

    for slot in 0..ACCOUNTS {
        feed.send(account_with_data(slot, 1, 5_000)).unwrap();
    }
    drop(feed);
    let joined = tokio::spawn(finish(server));

    let mut received = 0;
    while next(&mut slow_stream).await.unwrap().is_some() {
        received += 1;
        if received % 20 == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    assert_eq!(received, ACCOUNTS);
    assert_eq!(fast_reader.await.unwrap() as u64, ACCOUNTS);
    joined.await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn live_shutdown_ends_every_stream_unavailable_with_its_resume_slot() {
    const ACCOUNTS: u64 = 5;
    let (shutdown, trigger) = ShutdownSignal::manual();
    let (server, feed) = steered_until(shutdown, config(2, 2));
    let (mut first, mut second) = (connect(&server).await, connect(&server).await);
    let mut streams = [
        subscribe(&mut first, everything()).await,
        subscribe(&mut second, everything()).await,
    ];
    for slot in 1..=ACCOUNTS {
        feed.send(account(slot, 1)).unwrap();
    }
    for stream in &mut streams {
        for _ in 0..ACCOUNTS {
            assert!(next(stream).await.unwrap().is_some());
        }
    }

    trigger.request();

    for stream in &mut streams {
        let status = next(stream).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(resume_slot(&status), Some(ACCOUNTS));
    }
    finish(server).await;
    drop(feed);
}

struct Withholding {
    rx: mpsc::Receiver<Step>,
    held: Vec<Step>,
    taken: Arc<AtomicUsize>,
}

impl Source for Withholding {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, _: &mut Writer<AccountMeta>) -> Polled {
        match self.rx.try_recv() {
            Ok(step) => {
                self.held.push(step);
                self.taken.fetch_add(1, Relaxed);
                Polled::Progress
            }
            Err(mpsc::TryRecvError::Empty) => Polled::Empty,
            Err(mpsc::TryRecvError::Disconnected) => Polled::End,
        }
    }

    fn idle(&mut self) {
        thread::sleep(Duration::from_millis(1));
    }

    fn finish(&mut self, writer: &mut Writer<AccountMeta>) {
        for step in self.held.drain(..) {
            step.apply(writer);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_delivers_the_updates_the_source_held_before_the_unavailable_status() {
    const ACCOUNTS: usize = 3;
    let (shutdown, trigger) = ShutdownSignal::manual();
    let (feed, rx) = mpsc::channel();
    let taken = Arc::new(AtomicUsize::new(0));
    let source = Withholding {
        rx,
        held: Vec::new(),
        taken: taken.clone(),
    };
    let server = start(source, shutdown, config(1, 1)).unwrap();
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;
    for slot in 1..=ACCOUNTS as u64 {
        feed.send(account(slot, 1)).unwrap();
    }
    while taken.load(Relaxed) < ACCOUNTS {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    trigger.request();

    for slot in 1..=ACCOUNTS as u64 {
        assert_eq!(
            Received::of(next(&mut stream).await.unwrap().unwrap()).slot,
            slot
        );
    }
    let status = next(&mut stream).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(resume_slot(&status), Some(ACCOUNTS as u64));
    finish(server).await;
    drop(feed);
}

struct Failing {
    rx: mpsc::Receiver<Step>,
}

impl Source for Failing {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = AccountLanes::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<AccountMeta>) -> Polled {
        Steered::poll_from(&self.rx, writer)
    }

    fn idle(&mut self) {
        thread::sleep(Duration::from_millis(1));
    }

    fn ended(&self) -> Ended {
        Ended::Shutdown
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_source_that_ends_closes_streams_unavailable_with_the_resume_slot() {
    let (feed, rx) = mpsc::channel();
    let server = start(Failing { rx }, ShutdownSignal::process(), config(1, 1)).unwrap();
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;
    for slot in [1, 2] {
        feed.send(account(slot, 1)).unwrap();
        assert!(next(&mut stream).await.unwrap().is_some());
    }

    drop(feed);

    let status = next(&mut stream).await.unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(resume_slot(&status), Some(2));
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capture_that_ends_closes_streams_ok() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let mut stream = subscribe(&mut client, everything()).await;
    feed.send(account(1, 1)).unwrap();
    assert!(next(&mut stream).await.unwrap().is_some());

    drop(feed);

    assert!(next(&mut stream).await.unwrap().is_none());
    assert!(
        stream
            .trailers()
            .await
            .unwrap()
            .is_none_or(|trailers| { trailers.get("x-hydrant-resume-slot").is_none() })
    );
    finish(server).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_client_that_never_reads_cannot_hold_the_server_past_drain() {
    const DRAIN: Duration = Duration::from_millis(300);
    const MARGIN: Duration = Duration::from_millis(500);
    const UPDATES: u64 = 160;
    const UPDATE_DATA: usize = 128 << 10;
    const RETAINS_ALL_IT_OWES_BEYOND_THE_CLIENT_WINDOW: JournalConfig = JournalConfig {
        budget: 256 << 20,
        ports: 1,
        largest_update: 0,
        open_drafts: 0,
        share: None,
    };
    let (shutdown, trigger) = ShutdownSignal::manual();
    let (feed, rx) = mpsc::sync_channel(0);
    let server = start(
        Steered { rx },
        shutdown,
        ServeConfig {
            drain: DRAIN,
            journal: RETAINS_ALL_IT_OWES_BEYOND_THE_CLIENT_WINDOW,
            ..config(1, 1)
        },
    )
    .unwrap();
    let mut stalled = connect_slowly(&server).await;
    let _stream = subscribe(&mut stalled, everything()).await;
    for slot in 0..UPDATES {
        feed.send(account_with_data(slot, 1, UPDATE_DATA)).unwrap();
    }

    let started = Instant::now();
    trigger.request();
    let report = timeout(PATIENCE, finish(server)).await.unwrap();

    let elapsed = started.elapsed();
    let lagged: u64 = report.shards.iter().map(|shard| shard.lagged).sum();
    assert_eq!(lagged, 0, "the stalled stream was closed before shutdown");
    assert!(elapsed >= DRAIN, "{elapsed:?}");
    assert!(elapsed < DRAIN + MARGIN, "{elapsed:?}");
    drop(feed);
}

const SIGNAL_CHILD: &str = "HYDRANT_SIGNAL_CHILD";
const CHILD_TIMEOUT: Duration = Duration::from_secs(20);

fn wait_for_line(lines: &mut impl Iterator<Item = io::Result<String>>, expected: &str) {
    assert!(lines.any(|line| line.is_ok_and(|line| line.ends_with(expected))));
}

// the test harness owns threads this child cannot mask, so the child starts with the signal blocked as the daemon's first thread does
fn block_termination() -> io::Result<()> {
    // SAFETY: an all-zero sigset_t is valid input to sigemptyset, and the set is initialised before use
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGTERM);
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
    }
    Ok(())
}

fn signal_child() {
    let signal = Signals::spawn().unwrap().signal();
    println!("ready");
    while !signal.requested() {
        thread::sleep(Duration::from_millis(10));
    }
    println!("requested");
    thread::sleep(CHILD_TIMEOUT);
}

#[test]
fn a_second_signal_exits_immediately() {
    if std::env::var_os(SIGNAL_CHILD).is_some() {
        return signal_child();
    }
    let mut command = Command::new(std::env::current_exe().unwrap());
    // SAFETY: the closure only calls async-signal-safe functions between fork and exec
    unsafe { command.pre_exec(block_termination) };
    let mut child = command
        .args([
            "--exact",
            "tests::grpc::a_second_signal_exits_immediately",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(SIGNAL_CHILD, "1")
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = child.id() as libc::pid_t;
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    wait_for_line(&mut lines, "ready");

    // SAFETY: the pid is that of a child this test spawned and has not yet reaped
    unsafe { libc::kill(pid, libc::SIGTERM) };
    wait_for_line(&mut lines, "requested");
    let sent = Instant::now();
    // SAFETY: as above
    unsafe { libc::kill(pid, libc::SIGTERM) };
    let status = child.wait().unwrap();

    assert_eq!(status.code(), Some(1));
    assert!(sent.elapsed() < CHILD_TIMEOUT / 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn sliced_and_replayed_streams_complete_for_small_and_large_data_slices() {
    let (server, feed) = steered(config(1, 2));
    let (mut small_client, mut large_client) = (connect(&server).await, connect(&server).await);
    let mut small_stream = subscribe(
        &mut small_client,
        SubscribeRequest {
            accounts_data_slice: vec![SubscribeRequestAccountsDataSlice {
                offset: 10,
                length: 64,
            }],
            ..everything()
        },
    )
    .await;
    let mut large_stream = subscribe(
        &mut large_client,
        SubscribeRequest {
            accounts_data_slice: vec![
                SubscribeRequestAccountsDataSlice {
                    offset: 0,
                    length: 2048,
                },
                SubscribeRequestAccountsDataSlice {
                    offset: 500_000,
                    length: 3000,
                },
            ],
            ..everything()
        },
    )
    .await;

    for slot in 1..=8 {
        let header = AccountHeader {
            lamports: 42,
            ..support::header_for(slot, slot as u8, 7)
        };
        let payload: Vec<u8> = (0..(1 << 20))
            .map(|index| ((index + slot as usize) % 251) as u8)
            .collect();
        feed.send(Step::Update(Box::new(Update::new(header, payload))))
            .unwrap();
    }
    drop(feed);

    let (small_received, large_received) =
        tokio::join!(collect(&mut small_stream), collect(&mut large_stream));
    finish(server).await;

    assert_eq!(small_received.len(), 8);
    assert!(small_received.iter().all(|item| item.data.len() == 64));
    assert_eq!(large_received.len(), 8);
    for (index, item) in large_received.iter().enumerate() {
        let slot = index + 1;
        assert_eq!(item.data.len(), 5048);
        assert_eq!(item.data[0], (slot % 251) as u8);
        assert_eq!(item.data[2048], ((500_000 + slot) % 251) as u8);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn sliced_and_replayed_streams_complete_for_a_from_slot_replay_of_large_accounts() {
    let (server, feed) = steered(config(1, 1));
    let mut client = connect(&server).await;
    let mut opener = subscribe(&mut client, everything()).await;

    for slot in 0..=20 {
        feed.send(account_with_data(slot, 1, 100 << 10)).unwrap();
        assert_eq!(
            Received::of(next(&mut opener).await.unwrap().unwrap()).slot,
            slot
        );
    }

    let mut replaying = subscribe(
        &mut client,
        SubscribeRequest {
            from_slot: Some(1),
            ..everything()
        },
    )
    .await;
    feed.send(account_with_data(21, 1, 100 << 10)).unwrap();
    assert_eq!(
        Received::of(next(&mut opener).await.unwrap().unwrap()).slot,
        21
    );
    drop((feed, opener));

    let received = collect(&mut replaying).await;
    let report = finish(server).await;

    let slots: Vec<u64> = received.iter().map(|item| item.slot).collect();
    assert_eq!(slots, (1..=21).collect::<Vec<_>>());
    assert!(received.iter().all(|item| item.data.len() == 100 << 10));
    assert_eq!(report.pump.events, 22);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_close_status_carries_the_resume_trailer() {
    let (server, feed) = steered(ServeConfig {
        journal: JournalConfig {
            budget: support::EVICTING_BUDGET,
            ports: 1,
            ..JournalConfig::default()
        },
        ..config(1, 1)
    });
    let mut client = connect(&server).await;
    let mut watcher = subscribe(&mut client, everything()).await;
    for slot in 1..=support::EVICTING_UPDATES {
        feed.send(account_with_data(slot, 1, support::EVICTING_PAYLOAD))
            .unwrap();
        assert_eq!(
            Received::of(next(&mut watcher).await.unwrap().unwrap()).slot,
            slot
        );
    }

    let incomplete = first_error(
        &mut client,
        SubscribeRequest {
            from_slot: Some(2),
            ..everything()
        },
    )
    .await;
    assert_eq!(incomplete.code(), Code::OutOfRange);
    assert!(resume_slot(&incomplete).is_some_and(|slot| slot > 2));

    feed.send(Step::Gap(Cause::Reconnected, Lost::Unknown))
        .unwrap();
    let gap = next(&mut watcher).await.unwrap_err();
    assert_eq!(gap.code(), Code::DataLoss);
    assert!(resume_slot(&gap).is_some_and(|slot| slot >= 10));
    drop(feed);
    finish(server).await;
}

fn joined_within_patience(server: Server) -> Option<ServeReport> {
    let (done, joined) = mpsc::channel();
    thread::spawn(move || done.send(server.join().unwrap()));
    joined.recv_timeout(PATIENCE).ok()
}

#[test]
fn a_source_that_ends_without_ever_publishing_ends_the_server_with_no_client_and_no_wait() {
    let (server, feed) = steered(config(1, 0));
    drop(feed);

    let report = joined_within_patience(server).expect("the server must end");

    assert_eq!(report.pump.events, 0);
}

#[test]
fn a_source_that_ends_while_the_gate_waits_for_a_client_is_noticed_once_a_client_opens_it() {
    let (shutdown, trigger) = ShutdownSignal::manual();
    let (server, feed) = steered_until(shutdown, config(1, 1));
    drop(feed);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut stream = runtime.block_on(async {
        let mut client = connect(&server).await;
        subscribe(&mut client, everything()).await
    });

    assert!(runtime.block_on(next(&mut stream)).unwrap().is_none());

    drop(trigger);
    let report = joined_within_patience(server).expect("the server must end");
    assert_eq!(report.pump.events, 0);
}

#[test]
fn a_shutdown_while_the_gate_waits_for_a_client_ends_the_server_within_the_drain() {
    let (shutdown, trigger) = ShutdownSignal::manual();
    let config = config(1, 1);
    let drain = config.drain;
    let (server, _feed) = steered_until(shutdown, config);
    let started = Instant::now();

    trigger.request();
    let report = joined_within_patience(server).expect("the server must end");

    assert!(started.elapsed() < drain);
    assert_eq!(report.pump.events, 0);
}

#[test]
fn a_shutdown_before_the_source_published_anything_ends_the_server_within_the_drain() {
    let (shutdown, trigger) = ShutdownSignal::manual();
    let config = config(1, 0);
    let drain = config.drain;
    let (server, _feed) = steered_until(shutdown, config);
    let started = Instant::now();

    trigger.request();
    let report = joined_within_patience(server).expect("the server must end");

    assert!(started.elapsed() < drain);
    assert_eq!(report.pump.events, 0);
}

#[cfg(target_os = "linux")]
mod tls;

const SLOT_UPDATES: u64 = 100;
const LANE_DEPTH: usize = 89;

struct Lagging {
    taken: Arc<AtomicUsize>,
    lanes: std::collections::VecDeque<u64>,
}

impl Lagging {
    fn append(writer: &mut Writer<AccountMeta>, write_version: u64) {
        let header = AccountHeader {
            write_version,
            ..support::header_for(write_version / SLOT_UPDATES, 1, 1)
        };
        Update::new(header, vec![1; 200]).append(writer);
    }
}

impl Source for Lagging {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = INLINE_DRAFTS;

    fn poll(&mut self, writer: &mut Writer<AccountMeta>) -> Polled {
        self.lanes
            .push_back(self.taken.fetch_add(1, Relaxed) as u64);
        if self.lanes.len() > LANE_DEPTH {
            Self::append(writer, self.lanes.pop_front().unwrap());
        }
        Polled::Empty
    }

    fn idle(&mut self) {
        thread::sleep(Duration::from_micros(50));
    }

    fn finish(&mut self, writer: &mut Writer<AccountMeta>) {
        for write_version in self.lanes.drain(..) {
            Self::append(writer, write_version);
        }
    }
}

async fn read_until_status(
    mut stream: Streaming<SubscribeUpdate>,
    pause_every: usize,
) -> (Vec<u64>, Status) {
    let mut versions = Vec::new();
    loop {
        match next(&mut stream).await {
            Ok(Some(update)) => versions.push(Received::of(update).write_version),
            Ok(None) => panic!("the stream ended without a status"),
            Err(status) => return (versions, status),
        }
        if versions.len().is_multiple_of(pause_every) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_under_load_delivers_every_journaled_update_to_fast_and_slow_readers_on_every_shard_then_the_status()
 {
    const SHARDS: usize = 3;
    const BEFORE_STOP: usize = 3_000;
    const FAST: usize = usize::MAX;
    const SLOW: usize = 20;
    let (shutdown, trigger) = ShutdownSignal::manual();
    let taken = Arc::new(AtomicUsize::new(0));
    let source = Lagging {
        taken: taken.clone(),
        lanes: Default::default(),
    };
    let server = start(source, shutdown, config(SHARDS, 2 * SHARDS)).unwrap();
    let mut readers = Vec::new();
    for pair in 0..SHARDS {
        let (mut fast, mut slow) = (connect(&server).await, connect_slowly(&server).await);
        let fast_stream = subscribe(&mut fast, everything()).await;
        let slow_stream = subscribe(&mut slow, everything()).await;
        readers.push((
            format!("fast {pair}"),
            tokio::spawn(async move {
                let _fast = fast;
                read_until_status(fast_stream, FAST).await
            }),
        ));
        readers.push((
            format!("slow {pair}"),
            tokio::spawn(async move {
                let _slow = slow;
                read_until_status(slow_stream, SLOW).await
            }),
        ));
    }
    while taken.load(Relaxed) < BEFORE_STOP {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    let stopped = Instant::now();
    trigger.request();
    let report = finish(server).await;
    let stopping = stopped.elapsed();

    let taken = taken.load(Relaxed) as u64;
    assert_eq!(report.pump.events, taken);
    let mut cut_short = Vec::new();
    for (reader, reading) in readers {
        let (versions, status) = reading.await.unwrap();
        let in_order = versions.iter().copied().eq(0..versions.len() as u64);
        let whole = in_order && versions.len() as u64 == taken;
        let resumable = status.code() == Code::Unavailable
            && resume_slot(&status) == Some((taken - 1) / SLOT_UPDATES);
        if !(whole && resumable) {
            cut_short.push((reader, versions.len(), in_order, status));
        }
    }
    assert!(
        cut_short.is_empty(),
        "of {taken} updates, {stopping:?} after the stop: {cut_short:?}"
    );
}
