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

pub type Subscription<P> = <<P as Protocol>::Router as Router>::Subscription;
pub type Meta<P> = <<P as Protocol>::Router as Router>::Meta;

const UNLIMITED_REQUEST_BYTES: usize = 4 << 10;

pub trait Protocol: Sized + 'static {
    type Router: Router<Subscription: Selects> + Default;
    type Request: prost::Message + Default + 'static;
    type Limits: Limits;

    const SERVICE: &'static str;
    const SUBSCRIBE: &'static str;
    const REQUEST: &'static str;
    const FROM: &'static str;
    const RESUME_HEADER: &'static str;
    const EVENTS: &'static str;
    const PUBLISHER_GONE: &'static str;
    const OVERRUN: &'static str;
    const VOCABULARY: &'static Vocabulary;

    fn nothing() -> Subscription<Self>;
    fn parse(request: Self::Request, limits: &Self::Limits) -> Result<Asked<Self>, Status>;
    fn record<F: Framing>(
        frames: &mut F,
        subscription: &Subscription<Self>,
        event: EventRef<'_, Meta<Self>>,
        mask: u64,
    );
    fn ping<F: Framing>(frames: &mut F);
    fn unary(path: &str, opener: &Opener<Self::Router>) -> Option<Unary>;
}

pub trait Limits: Clone + Default + Send + Sync + 'static {
    fn message_bytes(&self) -> usize;
}

impl Limits for () {
    fn message_bytes(&self) -> usize {
        UNLIMITED_REQUEST_BYTES
    }
}

pub enum Asked<P: Protocol> {
    Subscribe(Subscribe<Subscription<P>>),
    Reply(Bytes),
}

pub trait Selects {
    fn is_empty(&self) -> bool;
    fn since(self, from: u64) -> Self;
}

#[derive(Debug)]
pub struct Subscribe<S> {
    pub subscription: S,
    pub from: Option<u64>,
}

impl<S: Selects> Subscribe<S> {
    fn since(&self) -> u64 {
        self.from.unwrap_or_default()
    }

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
