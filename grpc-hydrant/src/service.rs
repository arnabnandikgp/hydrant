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
    http::{HeaderMap, HeaderValue, Request, Response, header::CONTENT_TYPE},
    http_body::{Body, Frame, SizeHint},
    hydrant::shard::Opener,
    hyper::{body::Incoming, service::Service as HyperService},
    prost::Message,
    std::{
        convert::Infallible,
        future::Future,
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
const PROTOCOL_SENDS: &[CompressionEncoding] =
    &[CompressionEncoding::Gzip, CompressionEncoding::Zstd];
const HEALTH_SENDS: &[CompressionEncoding] = &[];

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
}

impl<P: Protocol> Service<P> {
    pub fn new(opener: Opener<P::Router>, policy: ServicePolicy<P::Limits>) -> Self {
        Self {
            opener,
            policy,
            peer: None,
            streams: Streams::default(),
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
            ..self
        }
    }

    fn subscriber(&self, headers: &HeaderMap) -> Option<String> {
        headers
            .get(X_SUBSCRIPTION_ID)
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
        let authorized =
            presented.is_some_and(|value| value.as_bytes() == expected.as_encoded_bytes());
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
            Some(unary) => Answer::Unary((unary.0)(request)),
            None => Answer::ready(Status::unimplemented("").into_http().map(Reply::Unary)),
        }
    }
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
                Answer::Unary(answered(health::Check(P::SERVICE), request, HEALTH_SENDS))
            }
            health::WATCH => Answer::watch(request),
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
        }
    }
}

type Responding = Pin<Box<dyn Future<Output = Response<tonic::body::Body>>>>;

pub struct Unary(Box<dyn FnOnce(Request<Incoming>) -> Responding>);

impl Unary {
    pub fn new<R, S>(service: S) -> Self
    where
        R: Message + Default + Send + 'static,
        S: UnaryService<R> + 'static,
        S::Response: Message + Send + 'static,
    {
        Self(Box::new(move |request| {
            answered(service, request, PROTOCOL_SENDS)
        }))
    }
}

fn answered<R, S>(
    service: S,
    request: Request<Incoming>,
    sends: &'static [CompressionEncoding],
) -> Responding
where
    R: Message + Default + Send + 'static,
    S: UnaryService<R> + 'static,
    S::Response: Message + Send + 'static,
{
    let codec = ProstCodec::<S::Response, R>::default();
    let accepting = Grpc::new(codec)
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd);
    let mut grpc = sends
        .iter()
        .fold(accepting, |grpc, &encoding| grpc.send_compressed(encoding));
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

    fn watch(request: Request<Incoming>) -> Self {
        let codec =
            ProstCodec::<health::HealthCheckResponse, health::HealthCheckRequest>::default();
        Self::Unary(Box::pin(async move {
            Grpc::new(codec)
                .server_streaming(
                    health::Watch(P::SERVICE),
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
