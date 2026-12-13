use {
    crate::{
        frames::{FRAME_HEADER_LEN, Frames, Framing},
        metrics::{Series, Subscribers, Vocabulary},
        protocol::{Asked, Meta, Protocol, Selects, Subscribe},
        service::{SubscribeBody, Unary},
        streams::Stalled,
    },
    bytes::{Buf, BufMut, Bytes, BytesMut},
    flate2::read::GzDecoder,
    http::HeaderMap,
    http_body::{Body, Frame},
    hydrant::{
        journal::{EventRef, JournalConfig, Opened, SweepStats, Writer, open},
        shard::{Broadcast, Match, Opener, Router, SessionKey, Shard},
    },
    prost::Message,
    std::{
        collections::VecDeque,
        convert::Infallible,
        env, fs,
        future::Future,
        io::Read,
        net::{SocketAddr, TcpListener},
        ops::Deref,
        path::{Path, PathBuf},
        pin::Pin,
        process,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
        task::{Context, Poll, Waker},
    },
    tonic::{Status, Streaming},
    tonic_prost::ProstDecoder,
};

const UNCOMPRESSED: u8 = 0;
const COMPRESSED: u8 = 1;
const POSITION_LEN: usize = size_of::<u64>();
pub const PING: &[u8] = b"ping";

/// A path under the system's temporary directory, named after `name` and this process, at which nothing is left once the value drops, whether the test passed or is unwinding from a panic.
pub struct TempPath(PathBuf);

impl TempPath {
    /// The path, cleared of whatever an earlier run left at it. Nothing is created there.
    pub fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("hydrant-{name}-{}", process::id()));
        remove(&path);
        Self(path)
    }
}

impl Deref for TempPath {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for TempPath {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        remove(&self.0);
    }
}

/// Removes what is at `path`: a directory with everything under it, or a file, link or socket.
fn remove(path: &Path) {
    let _ = fs::remove_dir_all(path).or_else(|_| fs::remove_file(path));
}

pub struct Echo;

#[derive(Clone, PartialEq, prost::Message)]
pub struct Asking {
    #[prost(uint64, optional, tag = "1")]
    pub from: Option<u64>,
    #[prost(bytes = "bytes", tag = "2")]
    pub label: Bytes,
    #[prost(int32, optional, tag = "3")]
    pub ping: Option<i32>,
}

#[derive(Clone, Debug, Default)]
pub struct Label {
    name: Bytes,
    since: u64,
}

#[derive(Default)]
pub struct Labelled(Broadcast<()>);

impl Protocol for Echo {
    type Router = Labelled;
    type Request = Asking;
    type Limits = ();

    const SERVICE: &'static str = "test.Echo";
    const SUBSCRIBE: &'static str = "/test.Echo/Subscribe";
    const REQUEST: &'static str = "Asking";
    const FROM: &'static str = "from";
    const RESUME_HEADER: &'static str = "x-test-resume";
    const EVENTS: &'static str = "events";
    const PUBLISHER_GONE: &'static str = "the publisher is gone";
    const OVERRUN: &'static str = "overrun";
    const VOCABULARY: &'static Vocabulary = &Vocabulary {
        events: "Events appended to the journal",
        event_bytes: "Event bytes appended to the journal",
        lost: Series {
            name: "hydrant_lost_events_total",
            help: "Events reported lost",
        },
        oldest: Series {
            name: "hydrant_oldest_position",
            help: "Oldest position from which a replay is complete",
        },
        window: Series {
            name: "hydrant_retained_positions",
            help: "Positions the journal retains",
        },
        discarded: Series {
            name: "hydrant_discarded_total",
            help: "Events discarded before the journal",
        },
        version: version_labels,
    };

    fn nothing() -> Label {
        Label::default()
    }

    fn parse(request: Asking, _: &()) -> Result<Asked<Self>, Status> {
        if let Some(id) = request.ping {
            return Ok(Asked::Reply(Bytes::copy_from_slice(&id.to_be_bytes())));
        }
        Ok(Asked::Subscribe(Subscribe {
            subscription: Label::of(&request.label).since(request.from.unwrap_or_default()),
            from: request.from,
        }))
    }

    fn record<F: Framing>(frames: &mut F, label: &Label, event: EventRef<'_, ()>, _: u64) {
        frames.push(&label.name[..], event.payload);
    }

    fn ping<F: Framing>(frames: &mut F) {
        frames.push_message(PING);
    }

    fn unary(_: &str, _: &Opener<Labelled>) -> Option<Unary> {
        None
    }
}

impl Label {
    fn of(name: &[u8]) -> Self {
        match name.is_empty() {
            true => Self::default(),
            false => Self {
                name: [&[name.len() as u8][..], name].concat().into(),
                since: 0,
            },
        }
    }

    pub fn name(&self) -> &[u8] {
        self.name.get(1..).unwrap_or_default()
    }
}

impl Selects for Label {
    fn is_empty(&self) -> bool {
        self.name.is_empty()
    }

    fn since(self, since: u64) -> Self {
        Self { since, ..self }
    }
}

impl Router for Labelled {
    type Meta = ();
    type Subscription = Label;

    fn insert(&mut self, key: SessionKey, label: &Label) {
        if !label.is_empty() {
            self.0.insert(key, &());
        }
    }

    fn remove(&mut self, key: SessionKey, label: &Label) {
        if !label.is_empty() {
            self.0.remove(key, &());
        }
    }

    fn route(&mut self, event: EventRef<'_, ()>, matches: &mut Vec<Match>) {
        self.0.route(event, matches);
    }

    fn select(label: &Label, event: EventRef<'_, ()>) -> u64 {
        match label.is_empty() || event.position < label.since {
            true => 0,
            false => Broadcast::<()>::select(&(), event),
        }
    }

    fn admits(label: &Label, event: EventRef<'_, ()>) -> bool {
        event.position >= label.since
    }
}

fn version_labels() -> Vec<(&'static str, &'static str)> {
    vec![
        ("package", "hydrant"),
        ("version", "0.1.0"),
        ("git", "unknown"),
        ("buildts", "unknown"),
    ]
}

pub fn free_address() -> SocketAddr {
    TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
}

pub fn watching(label: &str) -> Asking {
    Asking {
        label: Bytes::copy_from_slice(label.as_bytes()),
        ..Asking::default()
    }
}

pub fn pinging(id: i32) -> Asking {
    Asking {
        ping: Some(id),
        ..Asking::default()
    }
}

pub fn replaying_from(position: u64, label: &str) -> Asking {
    Asking {
        from: Some(position),
        ..watching(label)
    }
}

pub fn framed<M: Message>(requests: impl IntoIterator<Item = M>) -> Bytes {
    let mut framed = BytesMut::new();
    for request in requests {
        let message = request.encode_to_vec();
        framed.put_u8(UNCOMPRESSED);
        framed.put_u32(message.len() as u32);
        framed.put_slice(&message);
    }
    framed.freeze()
}

pub fn event_payload(position: u64, data_len: usize) -> Bytes {
    let data = (0..data_len).map(|index| index as u8);
    position.to_le_bytes().into_iter().chain(data).collect()
}

pub struct Delivered {
    pub label: Vec<u8>,
    pub position: u64,
    pub data: Bytes,
}

impl Delivered {
    pub fn of(message: &Bytes) -> Self {
        let label_len = usize::from(message[0]);
        let payload = message.slice(1 + label_len..);
        Self {
            label: message[1..1 + label_len].to_vec(),
            position: u64::from_le_bytes(payload[..POSITION_LEN].try_into().unwrap()),
            data: payload.slice(POSITION_LEN..),
        }
    }
}

pub type FramePoll = Poll<Option<Result<Frame<Bytes>, Infallible>>>;

pub struct Burst {
    chunks: VecDeque<Bytes>,
    released: Arc<AtomicUsize>,
}

impl Body for Burst {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> FramePoll {
        if self.released.load(Relaxed) == 0 {
            return Poll::Pending;
        }
        match self.chunks.pop_front() {
            Some(bytes) => {
                self.released.fetch_sub(1, Relaxed);
                Poll::Ready(Some(Ok(Frame::data(bytes))))
            }
            None => Poll::Pending,
        }
    }
}

pub struct Session<P: Protocol, F = Frames> {
    pub body: Pin<Box<SubscribeBody<P, F>>>,
    pub released: Arc<AtomicUsize>,
    pub subscribers: Subscribers,
    pub stalled: Stalled,
}

impl<P: Protocol<Limits = ()>, F: Framing + Default> Session<P, F> {
    pub fn open(opener: &Opener<P::Router>, chunks: Vec<Bytes>) -> Self {
        let released = Arc::new(AtomicUsize::new(1));
        let burst = Burst {
            chunks: chunks.into(),
            released: Arc::clone(&released),
        };
        let decoder = ProstDecoder::<P::Request>::default();
        let requests = Streaming::new_request(decoder, burst, None, None);
        let (subscribers, stalled) = (Subscribers::default(), Stalled::default());
        let body = Box::pin(SubscribeBody::new(
            requests,
            opener.clone(),
            subscribers.clone(),
            (),
            None,
            stalled.clone(),
            None,
        ));
        Self {
            body,
            released,
            subscribers,
            stalled,
        }
    }
}

pub struct Fixture<P: Protocol, F = Frames> {
    pub body: Pin<Box<SubscribeBody<P, F>>>,
    pub opener: Opener<P::Router>,
    pub released: Arc<AtomicUsize>,
    pub subscribers: Subscribers,
    pub stalled: Stalled,
    pub shard: Shard<P::Router>,
    pub writer: Writer<Meta<P>>,
}

impl<P: Protocol<Limits = ()>, F: Framing + Default> Fixture<P, F> {
    pub fn open(chunks: Vec<Bytes>) -> Self {
        let Opened {
            writer, mut ports, ..
        } = open::<Meta<P>>(JournalConfig::default()).unwrap();
        let (shard, opener) = Shard::new(ports.remove(0), P::Router::default());
        let Session {
            body,
            released,
            subscribers,
            stalled,
        } = Session::open(&opener, chunks);
        Self {
            body,
            opener,
            released,
            subscribers,
            stalled,
            shard,
            writer,
        }
    }
}

impl<P: Protocol, F> Fixture<P, F> {
    pub fn publish<'e>(&mut self, events: impl IntoIterator<Item = (Meta<P>, u64, &'e [u8])>) {
        events
            .into_iter()
            .for_each(|(meta, position, payload)| self.writer.put(payload, meta, position));
        self.writer.end_sweep(SweepStats::default());
        run(&mut self.shard);
    }
}

pub fn run<R: Router>(shard: &mut Shard<R>) {
    let _ = Pin::new(shard).poll(&mut Context::from_waker(Waker::noop()));
}

pub fn poll_body<P: Protocol, F: Framing + Unpin>(
    body: &mut Pin<Box<SubscribeBody<P, F>>>,
) -> FramePoll {
    let mut cx = Context::from_waker(Waker::noop());
    body.as_mut().poll_frame(&mut cx)
}

pub struct Received {
    pub sent: BytesMut,
    pub pending: usize,
    pub trailers: Option<HeaderMap>,
}

pub fn deliver<P: Protocol, F: Framing + Unpin>(
    body: &mut Pin<Box<SubscribeBody<P, F>>>,
    messages: usize,
) -> Received {
    let mut received = Received {
        sent: BytesMut::new(),
        pending: 0,
        trailers: None,
    };
    while complete_messages(&received.sent) < messages {
        match poll_body(body) {
            Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                Ok(chunk) => received.sent.extend_from_slice(&chunk),
                Err(frame) => {
                    received.trailers = frame.into_trailers().ok();
                    return received;
                }
            },
            Poll::Ready(None) => return received,
            Poll::Pending => received.pending += 1,
        }
    }
    received
}

pub fn plain_messages(mut sent: Bytes) -> Vec<Bytes> {
    let mut messages = Vec::new();
    while sent.has_remaining() {
        let flag = sent.get_u8();
        let len = sent.get_u32() as usize;
        let message = sent.split_to(len);
        messages.push(match flag {
            COMPRESSED => {
                let mut plain = Vec::new();
                GzDecoder::new(&message[..])
                    .read_to_end(&mut plain)
                    .unwrap();
                plain.into()
            }
            _ => message,
        });
    }
    messages
}

fn complete_messages(mut sent: &[u8]) -> usize {
    let mut complete = 0;
    while sent.len() >= FRAME_HEADER_LEN {
        let len = u32::from_be_bytes(sent[1..FRAME_HEADER_LEN].try_into().unwrap()) as usize;
        let Some(rest) = sent.get(FRAME_HEADER_LEN + len..) else {
            break;
        };
        complete += 1;
        sent = rest;
    }
    complete
}
