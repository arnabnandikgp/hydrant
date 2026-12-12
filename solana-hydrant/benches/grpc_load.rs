//! Opens a number of gRPC subscriptions to a daemon and prints messages, bytes, throughput and latency for each client.
#[path = "support/mod.rs"]
mod support;

use {
    bytes::Buf,
    clap::Parser,
    http::uri::PathAndQuery,
    prost::{
        Message,
        encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field},
    },
    prost_types::Timestamp,
    std::{
        str::FromStr,
        thread,
        time::{Instant, SystemTime, UNIX_EPOCH},
    },
    tokio::runtime::Builder,
    tonic::{
        Request, Status,
        client::Grpc,
        codec::{Codec, CompressionEncoding, DecodeBuf, Decoder},
        transport::Channel,
    },
    tonic_prost::ProstCodec,
    yellowstone_grpc_proto::geyser::{
        SubscribeRequest, SubscribeRequestFilterAccounts, SubscribeUpdate,
    },
};

const SUBSCRIBE: &str = "/geyser.Geyser/Subscribe";
const UPDATE_ACCOUNT: u32 = 2;
const UPDATE_CREATED_AT: u32 = 11;
const NANOS_PER_SECOND: u64 = 1_000_000_000;
const NANOS_PER_MICRO: f64 = 1_000.0;
const SUB_BUCKET_BITS: u32 = 6;
const SUB_BUCKETS: usize = 1 << SUB_BUCKET_BITS;
const BUCKETS: usize = (u64::BITS - SUB_BUCKET_BITS + 1) as usize * SUB_BUCKETS;
const PER_TEN_THOUSAND: u64 = 10_000;
const QUANTILES: [(&str, u64); 4] = [
    ("p50", 5_000),
    ("p90", 9_000),
    ("p99", 9_900),
    ("p99.9", 9_990),
];

struct Arrival {
    len: usize,
    latency_ns: Option<u64>,
}

struct Arrivals;

impl Decoder for Arrivals {
    type Item = Arrival;
    type Error = Status;

    fn decode(&mut self, message: &mut DecodeBuf<'_>) -> Result<Option<Arrival>, Status> {
        let received_ns = wall_ns();
        let len = message.remaining();
        let latency_ns =
            account_created_at_ns(message).map(|created| received_ns.saturating_sub(created));
        message.advance(message.remaining());
        Ok(Some(Arrival { len, latency_ns }))
    }
}

fn wall_ns() -> u64 {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since_epoch.as_nanos()).unwrap_or(u64::MAX)
}

fn account_created_at_ns(message: &mut impl Buf) -> Option<u64> {
    let (mut account, mut created_at) = (false, None);
    while message.has_remaining() {
        match decode_key(message).ok()? {
            (UPDATE_CREATED_AT, WireType::LengthDelimited) => {
                let len = usize::try_from(decode_varint(message).ok()?).ok()?;
                if len > message.remaining() {
                    return None;
                }
                created_at = timestamp_ns(&Timestamp::decode((&mut *message).take(len)).ok()?);
            }
            (tag, wire) => {
                account |= tag == UPDATE_ACCOUNT;
                skip_field(wire, tag, message, DecodeContext::default()).ok()?;
            }
        }
    }
    created_at.filter(|_| account)
}

fn timestamp_ns(timestamp: &Timestamp) -> Option<u64> {
    let seconds = u64::try_from(timestamp.seconds).ok()?;
    let nanos = u64::try_from(timestamp.nanos).ok()?;
    seconds.checked_mul(NANOS_PER_SECOND)?.checked_add(nanos)
}

struct Latencies {
    counts: Vec<u64>,
    count: u64,
    max_ns: u64,
}

impl Latencies {
    fn new() -> Self {
        Self {
            counts: vec![0; BUCKETS],
            count: 0,
            max_ns: 0,
        }
    }

    fn record(&mut self, latency_ns: u64) {
        self.counts[bucket(latency_ns)] += 1;
        self.count += 1;
        self.max_ns = self.max_ns.max(latency_ns);
    }

    fn merge(&mut self, other: &Self) {
        for (count, more) in self.counts.iter_mut().zip(&other.counts) {
            *count += more;
        }
        self.count += other.count;
        self.max_ns = self.max_ns.max(other.max_ns);
    }

    fn at(&self, per_ten_thousand: u64) -> u64 {
        let rank = (self.count * per_ten_thousand)
            .div_ceil(PER_TEN_THOUSAND)
            .max(1);
        let mut seen = 0;
        for (bucket, count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= rank {
                return ceiling(bucket).min(self.max_ns);
            }
        }
        self.max_ns
    }

    fn summary(&self) -> String {
        if self.count == 0 {
            return "latency: no stamped account updates".to_owned();
        }
        let micros = |ns: u64| ns as f64 / NANOS_PER_MICRO;
        let mut line = format!("latency us over {} updates:", self.count);
        for (name, quantile) in QUANTILES {
            line += &format!(" {name}={:.1}", micros(self.at(quantile)));
        }
        line + &format!(" max={:.1}", micros(self.max_ns))
    }
}

fn bucket(latency_ns: u64) -> usize {
    if latency_ns < SUB_BUCKETS as u64 {
        return latency_ns as usize;
    }
    let shift = latency_ns.ilog2() - SUB_BUCKET_BITS;
    let sub = (latency_ns >> shift) as usize & (SUB_BUCKETS - 1);
    (shift as usize + 1) * SUB_BUCKETS + sub
}

fn ceiling(bucket: usize) -> u64 {
    if bucket < SUB_BUCKETS {
        return bucket as u64;
    }
    let shift = bucket / SUB_BUCKETS - 1;
    let floor = ((SUB_BUCKETS + bucket % SUB_BUCKETS) as u64) << shift;
    floor + ((1 << shift) - 1)
}

struct Counting;

impl Codec for Counting {
    type Encode = SubscribeRequest;
    type Decode = Arrival;
    type Encoder = <ProstCodec<SubscribeRequest, SubscribeUpdate> as Codec>::Encoder;
    type Decoder = Arrivals;

    fn encoder(&mut self) -> Self::Encoder {
        ProstCodec::<SubscribeRequest, SubscribeUpdate>::default().encoder()
    }

    fn decoder(&mut self) -> Arrivals {
        Arrivals
    }
}

struct Outcome {
    messages: u64,
    bytes: u64,
    seconds: f64,
    latencies: Latencies,
}

#[derive(Clone)]
enum Choice {
    Owner(String),
    Accounts(Vec<String>),
    Accept(CompressionEncoding),
}

impl FromStr for Choice {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        match text.split_once(':') {
            Some(("owner", owner)) => Ok(Self::Owner(owner.to_owned())),
            Some(("accounts", list)) => {
                Ok(Self::Accounts(list.split(',').map(String::from).collect()))
            }
            Some(_) => Err("expected owner:<key> or accounts:<key,..>".to_owned()),
            None => accepted(text)
                .map(Self::Accept)
                .ok_or_else(|| "expected gzip or zstd".to_owned()),
        }
    }
}

#[derive(Parser)]
struct Cli {
    address: String,
    clients: usize,
    options: Vec<Choice>,
}

impl Cli {
    fn filter(&self) -> SubscribeRequestFilterAccounts {
        let mut filter = SubscribeRequestFilterAccounts::default();
        match self
            .options
            .iter()
            .find(|option| !matches!(option, Choice::Accept(_)))
        {
            Some(Choice::Owner(owner)) => filter.owner = vec![owner.clone()],
            Some(Choice::Accounts(list)) => filter.account = list.clone(),
            _ => {}
        }
        filter
    }

    fn accept(&self) -> Option<CompressionEncoding> {
        self.options.iter().find_map(|option| match option {
            Choice::Accept(encoding) => Some(*encoding),
            _ => None,
        })
    }
}

fn main() {
    let cli = support::parse::<Cli>();
    let address = format!("http://{}", cli.address);
    let accept = cli.accept();
    let threads: Vec<_> = (0..cli.clients)
        .map(|_| {
            let (address, request) = (address.clone(), request(cli.filter()));
            thread::spawn(move || {
                let runtime = Builder::new_current_thread().enable_all().build().unwrap();
                runtime.block_on(run_client(address, request, accept))
            })
        })
        .collect();
    let mut all = Latencies::new();
    for (index, thread) in threads.into_iter().enumerate() {
        let outcome = thread.join().unwrap();
        println!(
            "client {index}: {} messages, {:.1} MB, {:.3} s, {:.1} MB/s, {}",
            outcome.messages,
            outcome.bytes as f64 / 1e6,
            outcome.seconds,
            outcome.bytes as f64 / 1e6 / outcome.seconds,
            outcome.latencies.summary()
        );
        all.merge(&outcome.latencies);
    }
    println!("all clients: {}", all.summary());
}

fn request(filter: SubscribeRequestFilterAccounts) -> SubscribeRequest {
    SubscribeRequest {
        accounts: [("bench".to_string(), filter)].into(),
        ..Default::default()
    }
}

fn accepted(name: &str) -> Option<CompressionEncoding> {
    match name {
        "gzip" => Some(CompressionEncoding::Gzip),
        "zstd" => Some(CompressionEncoding::Zstd),
        _ => None,
    }
}

async fn run_client(
    address: String,
    request: SubscribeRequest,
    accept: Option<CompressionEncoding>,
) -> Outcome {
    let channel = Channel::from_shared(address)
        .unwrap()
        .connect()
        .await
        .unwrap();
    let grpc = Grpc::new(channel).max_decoding_message_size(64 << 20);
    let mut grpc = accept
        .into_iter()
        .fold(grpc, |grpc, encoding| grpc.accept_compressed(encoding));
    grpc.ready().await.unwrap();
    let requests = Request::new(tokio_stream::iter([request]));
    let path = PathAndQuery::from_static(SUBSCRIBE);
    let mut stream = grpc
        .streaming(requests, path, Counting)
        .await
        .unwrap()
        .into_inner();
    let (mut messages, mut bytes) = (0, 0);
    let mut latencies = Latencies::new();
    let mut started = None;
    loop {
        match stream.message().await {
            Ok(Some(Arrival { len, latency_ns })) => {
                started.get_or_insert_with(Instant::now);
                messages += 1;
                bytes += len as u64;
                if let Some(latency_ns) = latency_ns {
                    latencies.record(latency_ns);
                }
            }
            Ok(None) => break,
            Err(status) => {
                eprintln!("stream failed after {messages} messages: {status}");
                break;
            }
        }
    }
    Outcome {
        messages,
        bytes,
        seconds: started.map_or(0.0, |started| started.elapsed().as_secs_f64()),
        latencies,
    }
}
