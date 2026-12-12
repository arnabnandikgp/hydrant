mod health;
mod session;
mod status;

use {
    crate::{
        compress::{self, Compressed, Encoding, Gzip, Zstd},
        frames::Framing,
        metrics::Subscribers,
        protocol::Protocol,
        quota::{Permit, Quotas},
        streams::Streams,
    },
    bytes::Bytes,
    health::{Watches, Watching},
    http::{HeaderMap, HeaderValue, Request, Response, header::CONTENT_TYPE},
    http_body::{Body, Frame, SizeHint},
    hydrant::shard::Opener,
    hyper::{body::Incoming, service::Service as HyperService},
    prost::Message,
    std::{
        convert::Infallible,
        future::Future,
        hint::black_box,
        net::SocketAddr,
        pin::Pin,
        task::{Context, Poll},
    },
    tonic::{
        Status, Streaming,
        codec::CompressionEncoding,
        metadata::{AsciiMetadataValue, MetadataValue},
        server::{Grpc, UnaryService},
    },
    tonic_prost::{ProstCodec, ProstDecoder},
};

pub(crate) use session::SubscribeBody;

const X_TOKEN: &str = "x-token";
const X_SUBSCRIPTION_ID: &str = "x-subscription-id";
const GRPC_ENCODING: &str = "grpc-encoding";
pub(crate) const GRPC_ACCEPT_ENCODING: &str = "grpc-accept-encoding";
const ACCEPTED_ENCODINGS: &str = "gzip,zstd,identity";
const HEALTH_REQUEST_BYTES: usize = 4 << 10;
const TOO_MANY_WATCHES: &str = "too many health watches on this connection";

#[derive(Clone, Copy)]
struct Coding {
    compressions: &'static [CompressionEncoding],
    message_bytes: usize,
}

impl Coding {
    const HEALTH: Self = Self {
        compressions: &[],
        message_bytes: HEALTH_REQUEST_BYTES,
    };

    fn protocol(message_bytes: usize) -> Self {
        Self {
            compressions: &[CompressionEncoding::Gzip, CompressionEncoding::Zstd],
            message_bytes,
        }
    }

    fn grpc<T, U>(self, codec: ProstCodec<T, U>) -> Grpc<ProstCodec<T, U>>
    where
        T: Message + Send + 'static,
        U: Message + Default + Send + 'static,
    {
        let limited = Grpc::new(codec).max_decoding_message_size(self.message_bytes);
        self.compressions.iter().fold(limited, |grpc, &encoding| {
            grpc.accept_compressed(encoding).send_compressed(encoding)
        })
    }
}

#[derive(Clone)]
pub struct ServicePolicy<L> {
    pub subscribers: Subscribers,
    pub limits: L,
    pub message_bytes: usize,
    pub token: Option<AsciiMetadataValue>,
    pub quotas: Quotas,
}

pub struct Service<P: Protocol> {
    opener: Opener<P::Router>,
    policy: ServicePolicy<P::Limits>,
    peer: Option<SocketAddr>,
    streams: Streams,
    watches: Watches,
}

impl<P: Protocol> Service<P> {
    pub fn new(opener: Opener<P::Router>, policy: ServicePolicy<P::Limits>) -> Self {
        Self {
            opener,
            policy,
            peer: None,
            streams: Streams::default(),
            watches: Watches::default(),
        }
    }

    #[cfg(target_os = "linux")]
    pub fn drain(&self) {
        for evictor in self.streams.evictors() {
            self.opener.evicting(evictor).drain();
        }
    }

    pub fn serving(self, peer: Option<SocketAddr>, streams: Streams) -> Self {
        Self {
            peer,
            streams,
            watches: Watches::default(),
            ..self
        }
    }

    fn subscriber(&self, headers: &HeaderMap) -> Option<String> {
        let named = match self.policy.quotas.trusts_subscription_id() {
            true => headers.get(X_SUBSCRIPTION_ID),
            false => None,
        };
        named
            .and_then(|id| id.to_str().ok())
            .map(str::to_owned)
            .or_else(|| self.peer.map(|address| address.ip().to_string()))
    }

    fn admit_subscriber(&self, headers: &HeaderMap) -> Result<Option<Permit<String>>, Status> {
        match self.subscriber(headers) {
            None => Ok(None),
            Some(subscriber) => self
                .policy
                .quotas
                .subscription(subscriber)
                .map(Some)
                .map_err(|_| Status::resource_exhausted("max subscription limit exceeded")),
        }
    }

    fn refusal(&self, request: &Request<Incoming>) -> Option<Status> {
        let expected = self.policy.token.as_ref()?;
        let guarded = guards::<P>(request.uri().path());
        let presented = request.headers().get(X_TOKEN);
        let authorized = presented
            .is_some_and(|value| same_bytes(value.as_bytes(), expected.as_encoded_bytes()));
        match (guarded, authorized) {
            (false, _) => None,
            (true, true) => {
                self.policy.subscribers.authorized();
                None
            }
            (true, false) => {
                self.policy.subscribers.unauthorized();
                Some(Status::unauthenticated("No valid auth token"))
            }
        }
    }

    fn subscribe(&self, request: Request<Incoming>) -> Response<Reply<P>> {
        let encoding = match request_encoding(request.headers()) {
            Ok(encoding) => encoding,
            Err(status) => return status.into_http().map(Reply::Unary),
        };
        let subscription = match self.admit_subscriber(request.headers()) {
            Ok(subscription) => subscription,
            Err(status) => return status.into_http().map(Reply::Unary),
        };
        let sending = compress::negotiate(request.headers());
        let requests = Streaming::new_request(
            ProstDecoder::<P::Request>::default(),
            request.into_body(),
            encoding,
            Some(self.policy.message_bytes),
        );
        let mut response = Response::new(self.reply(sending, requests, subscription));
        let headers = response.headers_mut();
        headers.insert(
            CONTENT_TYPE,
            "application/grpc".parse().expect("static header"),
        );
        if let Some(sending) = sending {
            headers.insert(GRPC_ENCODING, sending.header());
        }
        response
    }

    fn reply(
        &self,
        sending: Option<Encoding>,
        requests: Streaming<P::Request>,
        subscription: Option<Permit<String>>,
    ) -> Reply<P> {
        match sending {
            None => Reply::Subscribe(self.body(requests, subscription)),
            Some(Encoding::Gzip) => Reply::Compressed(Box::new(
                self.body::<Compressed<Gzip>>(requests, subscription),
            )),
            Some(Encoding::Zstd) => Reply::Compressed(Box::new(
                self.body::<Compressed<Zstd>>(requests, subscription),
            )),
        }
    }

    fn body<F: Framing + Default>(
        &self,
        requests: Streaming<P::Request>,
        subscription: Option<Permit<String>>,
    ) -> SubscribeBody<P, F> {
        SubscribeBody::new(
            requests,
            self.opener.clone(),
            self.policy.subscribers.clone(),
            self.policy.limits.clone(),
            self.peer,
            self.streams.open(),
            subscription,
        )
    }

    fn unary(&self, request: Request<Incoming>) -> Answer<P> {
        match P::unary(request.uri().path(), &self.opener) {
            Some(unary) => Answer::Unary((unary.0)(request, self.policy.message_bytes)),
            None => Answer::ready(Status::unimplemented("").into_http().map(Reply::Unary)),
        }
    }
}

// every presented byte is compared, so the time taken depends on the presented length and never on where the secret first differs
fn same_bytes(presented: &[u8], secret: &[u8]) -> bool {
    let lengths = presented.len() ^ secret.len();
    let bytes = presented
        .iter()
        .zip(secret.iter().cycle())
        .fold(0, |differing, (presented, secret)| {
            differing | (presented ^ secret)
        });
    black_box(lengths | usize::from(bytes)) == 0
}

fn guards<P: Protocol>(path: &str) -> bool {
    path.strip_prefix('/')
        .and_then(|rest| rest.strip_prefix(P::SERVICE))
        .is_some_and(|rest| rest.starts_with('/'))
}

fn request_encoding(headers: &HeaderMap) -> Result<Option<CompressionEncoding>, Status> {
    match headers.get(GRPC_ENCODING).map(HeaderValue::as_bytes) {
        None | Some(b"identity") => Ok(None),
        Some(b"gzip") => Ok(Some(CompressionEncoding::Gzip)),
        Some(b"zstd") => Ok(Some(CompressionEncoding::Zstd)),
        Some(other) => {
            let mut status = Status::unimplemented(format!(
                "Content is compressed with `{}` which isn't supported",
                String::from_utf8_lossy(other)
            ));
            status.metadata_mut().insert(
                GRPC_ACCEPT_ENCODING,
                MetadataValue::from_static(ACCEPTED_ENCODINGS),
            );
            Err(status)
        }
    }
}

impl<P: Protocol> HyperService<Request<Incoming>> for Service<P> {
    type Response = Response<Reply<P>>;
    type Error = Infallible;
    type Future = Answer<P>;

    fn call(&self, request: Request<Incoming>) -> Answer<P> {
        if let Some(refusal) = self.refusal(&request) {
            return Answer::ready(refusal.into_http().map(Reply::Unary));
        }
        match request.uri().path() {
            path if path == P::SUBSCRIBE => Answer::ready(self.subscribe(request)),
            health::CHECK => {
                Answer::Unary(answered(health::Check(P::SERVICE), request, Coding::HEALTH))
            }
            health::WATCH => match self.watches.admit() {
                Some(watching) => Answer::watch(request, watching),
                None => Answer::ready(
                    Status::resource_exhausted(TOO_MANY_WATCHES)
                        .into_http()
                        .map(Reply::Unary),
                ),
            },
            _ => self.unary(request),
        }
    }
}

impl<P: Protocol> Clone for Service<P> {
    fn clone(&self) -> Self {
        Self {
            opener: self.opener.clone(),
            policy: self.policy.clone(),
            peer: self.peer,
            streams: self.streams.clone(),
            watches: self.watches.clone(),
        }
    }
}

type Responding = Pin<Box<dyn Future<Output = Response<tonic::body::Body>>>>;

/// A unary gRPC method a protocol serves beside its subscribe stream, returned from [`Protocol::unary`](crate::protocol::Protocol::unary).
pub struct Unary(Box<dyn FnOnce(Request<Incoming>, usize) -> Responding>);

impl Unary {
    /// Wraps a tonic unary service. Its requests are limited to [`Limits::message_bytes`](crate::protocol::Limits::message_bytes), and it accepts and sends gzip and zstd.
    pub fn new<R, S>(service: S) -> Self
    where
        R: Message + Default + Send + 'static,
        S: UnaryService<R> + 'static,
        S::Response: Message + Send + 'static,
    {
        Self(Box::new(move |request, message_bytes| {
            answered(service, request, Coding::protocol(message_bytes))
        }))
    }
}

fn answered<R, S>(service: S, request: Request<Incoming>, coding: Coding) -> Responding
where
    R: Message + Default + Send + 'static,
    S: UnaryService<R> + 'static,
    S::Response: Message + Send + 'static,
{
    let mut grpc = coding.grpc(ProstCodec::<S::Response, R>::default());
    Box::pin(async move {
        grpc.unary(service, request.map(tonic::body::Body::new))
            .await
    })
}

type CompressedBody = Box<dyn Body<Data = Bytes, Error = Infallible> + Unpin>;

#[expect(
    clippy::large_enum_variant,
    reason = "one Reply exists per response and none are stored in bulk"
)]
pub enum Reply<P: Protocol> {
    Subscribe(SubscribeBody<P>),
    Compressed(CompressedBody),
    Unary(tonic::body::Body),
}

impl<P: Protocol> Body for Reply<P> {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        match self.get_mut() {
            Self::Subscribe(body) => Pin::new(body)
                .poll_frame(cx)
                .map(|frame| frame.map(|frame| frame.map_err(|never| match never {}))),
            Self::Compressed(body) => Pin::new(body)
                .poll_frame(cx)
                .map(|frame| frame.map(|frame| frame.map_err(|never| match never {}))),
            Self::Unary(body) => Pin::new(body).poll_frame(cx),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Subscribe(body) => body.is_end_stream(),
            Self::Compressed(body) => body.is_end_stream(),
            Self::Unary(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Subscribe(body) => body.size_hint(),
            Self::Compressed(body) => body.size_hint(),
            Self::Unary(body) => body.size_hint(),
        }
    }
}

pub enum Answer<P: Protocol> {
    Ready(Option<Box<Response<Reply<P>>>>),
    Unary(Responding),
}

impl<P: Protocol> Answer<P> {
    fn ready(response: Response<Reply<P>>) -> Self {
        Self::Ready(Some(Box::new(response)))
    }

    fn watch(request: Request<Incoming>, watching: Watching) -> Self {
        let codec =
            ProstCodec::<health::HealthCheckResponse, health::HealthCheckRequest>::default();
        Self::Unary(Box::pin(async move {
            Coding::HEALTH
                .grpc(codec)
                .server_streaming(
                    health::Watch::new(P::SERVICE, watching),
                    request.map(tonic::body::Body::new),
                )
                .await
        }))
    }
}

impl<P: Protocol> Future for Answer<P> {
    type Output = Result<Response<Reply<P>>, Infallible>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.get_mut() {
            Self::Ready(response) => {
                Poll::Ready(Ok(*response.take().expect("polled after completion")))
            }
            Self::Unary(response) => response
                .as_mut()
                .poll(cx)
                .map(|response| Ok(response.map(Reply::Unary))),
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::{
            health::{HealthCheckRequest, HealthCheckResponse, WATCHES},
            *,
        },
        crate::{connection::Keepalive, http2::Served, testing::Echo},
        hydrant::{
            journal::{JournalConfig, Opened, Writer, open},
            shard::Shard,
        },
        std::time::{Duration, Instant},
        tokio::{
            net::TcpListener,
            sync::watch,
            task::{LocalSet, spawn_local},
            time::{sleep, timeout},
        },
        tonic::{Code, client, codegen::http::uri::PathAndQuery, transport::Channel},
    };

    const PATIENCE: Duration = Duration::from_secs(5);
    const MESSAGE_BYTES: usize = 4 << 20;
    const SERVING: i32 = 1;

    struct Rig {
        local: LocalSet,
        address: SocketAddr,
        _shard: Shard<<Echo as Protocol>::Router>,
        _writer: Writer<()>,
        _drain: watch::Sender<()>,
    }

    fn policy() -> ServicePolicy<()> {
        ServicePolicy {
            subscribers: Subscribers::default(),
            limits: (),
            message_bytes: MESSAGE_BYTES,
            token: None,
            quotas: Quotas::default(),
        }
    }

    async fn rig(policy: ServicePolicy<()>) -> Rig {
        let Opened {
            writer, mut ports, ..
        } = open::<()>(JournalConfig::default()).unwrap();
        let (shard, opener) = Shard::new(ports.remove(0), Default::default());
        let service = Service::<Echo>::new(opener, policy);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let drain = watch::channel(()).0;
        let drained = drain.subscribe();
        let local = LocalSet::new();
        local.spawn_local(async move {
            while let Ok((stream, peer)) = listener.accept().await {
                let streams = Streams::default();
                let service = service.clone().serving(Some(peer), streams.clone());
                let keepalive = Keepalive::default();
                spawn_local(Served::new(
                    stream,
                    service,
                    streams,
                    keepalive,
                    drained.clone(),
                ));
            }
        });
        Rig {
            local,
            address,
            _shard: shard,
            _writer: writer,
            _drain: drain,
        }
    }

    async fn connected(address: SocketAddr) -> client::Grpc<Channel> {
        let channel = Channel::from_shared(format!("http://{address}"))
            .unwrap()
            .connect()
            .await
            .unwrap();
        client::Grpc::new(channel)
    }

    fn asking(service: &str) -> tonic::Request<HealthCheckRequest> {
        tonic::Request::new(HealthCheckRequest {
            service: service.into(),
        })
    }

    fn codec() -> ProstCodec<HealthCheckRequest, HealthCheckResponse> {
        ProstCodec::default()
    }

    async fn check(
        client: &mut client::Grpc<Channel>,
        service: &str,
    ) -> Result<HealthCheckResponse, Status> {
        client.ready().await.unwrap();
        let path = PathAndQuery::from_static(health::CHECK);
        let answer = timeout(PATIENCE, client.unary(asking(service), path, codec()));
        answer
            .await
            .expect("the check was not answered")
            .map(tonic::Response::into_inner)
    }

    async fn watch(
        client: &mut client::Grpc<Channel>,
    ) -> Result<Streaming<HealthCheckResponse>, Status> {
        client.ready().await.unwrap();
        let path = PathAndQuery::from_static(health::WATCH);
        let opening = timeout(PATIENCE, client.server_streaming(asking(""), path, codec()));
        let mut watching = opening
            .await
            .expect("the watch was not answered")?
            .into_inner();
        let first = timeout(PATIENCE, watching.message()).await.unwrap()?;
        assert_eq!(first.map(|announced| announced.status), Some(SERVING));
        Ok(watching)
    }

    #[test]
    fn a_token_matches_only_the_same_bytes_of_the_same_length() {
        let secret = b"secret-token";
        let wrong: [&[u8]; 7] = [
            b"",
            b"s",
            b"secret-toke",
            b"secret-token!",
            b"Xecret-token",
            b"secret-tokeX",
            b"secret-tokensecret-token",
        ];

        assert!(same_bytes(secret, secret));
        assert!(same_bytes(b"", b""));
        assert!(!same_bytes(b"any", b""));
        for presented in wrong {
            assert!(!same_bytes(presented, secret), "{presented:?}");
        }
    }

    #[tokio::test]
    async fn a_health_check_is_refused_when_compressed_or_longer_than_four_kib() {
        let rig = rig(policy()).await;
        let address = rig.address;

        let (plain, long, compressed) = rig
            .local
            .run_until(async move {
                let mut client = connected(address).await;
                let plain = check(&mut client, "").await;
                let long = check(&mut client, &"s".repeat(HEALTH_REQUEST_BYTES)).await;
                let mut compressing = client.send_compressed(CompressionEncoding::Gzip);
                (plain, long, check(&mut compressing, "").await)
            })
            .await;

        assert_eq!(plain.unwrap().status, SERVING);
        assert_eq!(long.unwrap_err().code(), Code::OutOfRange);
        assert_eq!(compressed.unwrap_err().code(), Code::Unimplemented);
    }

    #[tokio::test]
    async fn a_connection_is_refused_a_health_watch_above_its_bound_until_one_of_its_watches_closes()
     {
        let rig = rig(policy()).await;
        let address = rig.address;

        rig.local
            .run_until(async move {
                let mut client = connected(address).await;
                let mut held = Vec::new();
                for _ in 0..WATCHES {
                    held.push(watch(&mut client).await.unwrap());
                }

                let refused = watch(&mut client).await.unwrap_err();
                assert_eq!(refused.code(), Code::ResourceExhausted);
                assert_eq!(refused.message(), TOO_MANY_WATCHES);
                assert!(watch(&mut connected(address).await).await.is_ok());
                assert_eq!(check(&mut client, "").await.unwrap().status, SERVING);

                held.pop();
                let started = Instant::now();
                while watch(&mut client).await.is_err() {
                    assert!(started.elapsed() < PATIENCE, "the watch was not released");
                    sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
    }
}
