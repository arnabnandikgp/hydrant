//! The trait a wire format implements to be served, and the types a subscribe request parses into.

pub use crate::service::Unary;
use {
    crate::{frames::Framing, metrics::Vocabulary},
    bytes::Bytes,
    hydrant::{
        journal::EventRef,
        shard::{Opener, Router},
    },
    tonic::Status,
};

/// The subscription type of the protocol's router: what one stream has selected.
pub type Subscription<P> = <<P as Protocol>::Router as Router>::Subscription;
/// The event header type the protocol's router routes.
pub type Meta<P> = <<P as Protocol>::Router as Router>::Meta;

const UNLIMITED_REQUEST_BYTES: usize = 4 << 10;

/// A wire format the server can serve: how a request becomes a subscription and how an event becomes a gRPC message.
///
/// Its functions are called on the shard threads. [`Events`](crate::Events) is the short implementation.
pub trait Protocol: Sized + 'static {
    /// Picks which streams receive which event. Each shard builds one with `default()`.
    type Router: Router<Subscription: Selects> + Default;
    /// The message a client sends on the subscribe stream.
    type Request: prost::Message + Default + 'static;
    /// The limits handed to [`parse`](Self::parse), taken from [`ServeConfig::limits`](crate::serve::ServeConfig::limits). `()` when the protocol has none.
    type Limits: Limits;

    /// The gRPC service name without slashes, as in `hydrant.Events`. A request to a method under it must carry the token when one is set, and the health service answers `SERVING` for it.
    const SERVICE: &'static str;
    /// The full path of the bidirectional subscribe method, as in `/hydrant.Events/Subscribe`.
    const SUBSCRIBE: &'static str;
    /// The name of the request message, for the `RESOURCE_EXHAUSTED` status that refuses a request longer than [`Limits::message_bytes`].
    const REQUEST: &'static str;
    /// The name of the request field that holds the position to replay from, for the text of a close status: `resubscribe with <FROM> <position>`.
    const FROM: &'static str;
    /// The name of the trailer that holds the position to resume from when the server closes a stream. It must be a valid lowercase HTTP header name.
    const RESUME_HEADER: &'static str;
    /// The word for events in the text of a gap status, as in `Dropped { lane: 1, events: 2 }`.
    const EVENTS: &'static str;
    /// The text of the `DATA_LOSS` status that closes a stream when the publisher stopped publishing.
    const PUBLISHER_GONE: &'static str;
    /// The text of the `INTERNAL` status that closes a stream whose session was overrun.
    const OVERRUN: &'static str;
    /// The help texts and the metric names that differ between protocols.
    const VOCABULARY: &'static Vocabulary;

    /// The subscription a stream holds before its first request. It must select no event.
    fn nothing() -> Subscription<Self>;
    /// Turns one request into what it asks for. An `Err` closes the stream with that status.
    ///
    /// When several subscribe requests are read at once, only the last subscription is applied.
    fn parse(request: Self::Request, limits: &Self::Limits) -> Result<Asked<Self>, Status>;
    /// Writes one event to `frames` for the stream that holds `subscription`. `mask` is what the router's `route` or `select` returned for this event and this subscription.
    fn record<F: Framing>(
        frames: &mut F,
        subscription: &Subscription<Self>,
        event: EventRef<'_, Meta<Self>>,
        mask: u64,
    );
    /// Writes one keepalive message to `frames`.
    fn ping<F: Framing>(frames: &mut F);
    /// The unary method served at `path`, or `None` to answer `UNIMPLEMENTED`. Called for every path that is neither [`SUBSCRIBE`](Self::SUBSCRIBE) nor a health method.
    fn unary(path: &str, opener: &Opener<Self::Router>) -> Option<Unary>;
}

/// The limits a protocol puts on what a client may send.
pub trait Limits: Clone + Default + Send + Sync + 'static {
    /// The largest request message accepted, in bytes, on the subscribe stream and on the unary methods. A longer one is refused with `RESOURCE_EXHAUSTED`. `()` allows 4 KiB.
    fn message_bytes(&self) -> usize;
}

impl Limits for () {
    fn message_bytes(&self) -> usize {
        UNLIMITED_REQUEST_BYTES
    }
}

/// What one request on the subscribe stream asks for.
pub enum Asked<P: Protocol> {
    /// Replace the stream's subscription.
    Subscribe(Subscribe<Subscription<P>>),
    /// Send this encoded message back on the stream and leave the subscription as it is.
    Reply(Bytes),
}

/// What the server asks of a subscription.
pub trait Selects {
    /// True when the subscription selects no event.
    fn is_empty(&self) -> bool;
    /// The same subscription for a stream that keeps its place: `from` is the position the stream first asked to replay from, 0 when it named none. Called when a request replaces the subscription of a stream that is already receiving.
    fn since(self, from: u64) -> Self;
}

/// A subscription and the position to replay it from.
#[derive(Debug)]
pub struct Subscribe<S> {
    /// What the stream selects.
    pub subscription: S,
    /// The position to replay from, or `None` for only the events that follow.
    ///
    /// Only the first request of a stream that asks for something can replay. On a later request of the same stream `from` is ignored, whatever it holds: that request replaces the subscription, replays nothing and leaves the stream at its place, and [`Selects::since`] hands the new subscription the position the stream first named. A client that wants a replay from another position opens a new stream.
    /// A position the journal no longer holds whole closes the stream with `OUT_OF_RANGE` and the position to use.
    pub from: Option<u64>,
}

impl<S: Selects> Subscribe<S> {
    fn since(&self) -> u64 {
        self.from.unwrap_or_default()
    }

    /// True when the subscription is empty and names no position. Such a request leaves a stream that has not subscribed yet as it is.
    pub fn asks_for_nothing(&self) -> bool {
        self.subscription.is_empty() && self.from.is_none()
    }

    pub(crate) fn superseding(self, earlier: Option<Self>) -> Self {
        match earlier {
            Some(earlier) if !earlier.asks_for_nothing() => Self {
                subscription: self.subscription.since(earlier.since()),
                from: earlier.from,
            },
            _ => self,
        }
    }
}
