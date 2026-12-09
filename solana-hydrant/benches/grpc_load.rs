#[path = "support/mod.rs"]
mod support;

use {
    bytes::Buf,
    clap::Parser,
    http::uri::PathAndQuery,
    std::{str::FromStr, thread, time::Instant},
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

struct MessageLen;

impl Decoder for MessageLen {
    type Item = usize;
    type Error = Status;

    fn decode(&mut self, message: &mut DecodeBuf<'_>) -> Result<Option<usize>, Status> {
        let len = message.remaining();
        message.advance(len);
        Ok(Some(len))
    }
}

struct Counting;

impl Codec for Counting {
    type Encode = SubscribeRequest;
    type Decode = usize;
    type Encoder = <ProstCodec<SubscribeRequest, SubscribeUpdate> as Codec>::Encoder;
    type Decoder = MessageLen;

    fn encoder(&mut self) -> Self::Encoder {
        ProstCodec::<SubscribeRequest, SubscribeUpdate>::default().encoder()
    }

    fn decoder(&mut self) -> MessageLen {
        MessageLen
    }
}

struct Outcome {
    messages: u64,
    bytes: u64,
    seconds: f64,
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
    for (index, thread) in threads.into_iter().enumerate() {
        let outcome = thread.join().unwrap();
        println!(
            "client {index}: {} messages, {:.1} MB, {:.3} s, {:.1} MB/s",
            outcome.messages,
            outcome.bytes as f64 / 1e6,
            outcome.seconds,
            outcome.bytes as f64 / 1e6 / outcome.seconds
        );
    }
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
    let mut started = None;
    loop {
        match stream.message().await {
            Ok(Some(len)) => {
                started.get_or_insert_with(Instant::now);
                messages += 1;
                bytes += len as u64;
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
    }
}
