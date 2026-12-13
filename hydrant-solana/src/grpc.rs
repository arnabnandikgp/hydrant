pub mod version;

use {
    crate::{
        account::AccountMeta,
        request::{self, Limits, Request},
        routes::Routes,
        subscription::Subscription,
        wire,
    },
    hydrant::{journal::EventRef, shard::Opener},
    hydrant_grpc::{
        frames::Framing,
        metrics::{Series, Vocabulary},
        protocol::{Asked, Protocol, Unary},
    },
    std::future::{Ready, ready},
    tonic::{Status, server::UnaryService},
    yellowstone_grpc_proto::geyser::{
        GetVersionRequest, GetVersionResponse, PingRequest, PongResponse,
        SubscribeReplayInfoRequest, SubscribeReplayInfoResponse, SubscribeRequest,
    },
};

const PING: &str = "/geyser.Geyser/Ping";
const REPLAY_INFO: &str = "/geyser.Geyser/SubscribeReplayInfo";
const GET_VERSION: &str = "/geyser.Geyser/GetVersion";
const NOT_ESTABLISHED: u64 = u64::MAX;

pub struct Yellowstone;

impl Protocol for Yellowstone {
    type Router = Routes;
    type Request = SubscribeRequest;
    type Limits = Limits;

    const SERVICE: &'static str = "geyser.Geyser";
    const SUBSCRIBE: &'static str = "/geyser.Geyser/Subscribe";
    const REQUEST: &'static str = "SubscribeRequest";
    const FROM: &'static str = "from_slot";
    const RESUME_HEADER: &'static str = "x-hydrant-resume-slot";
    const EVENTS: &'static str = "accounts";
    const PUBLISHER_GONE: &'static str =
        "the validator stopped publishing, updates after its last one may be lost";
    const OVERRUN: &'static str = "lagged to receive geyser messages";
    const VOCABULARY: &'static Vocabulary = &Vocabulary {
        events: "Account updates appended to the journal",
        event_bytes: "Account wire bytes appended to the journal",
        lost: Series {
            name: "hydrant_lost_accounts_total",
            help: "Accounts reported lost by the gap causes that count them",
        },
        oldest: Series {
            name: "hydrant_oldest_slot",
            help: "Oldest slot from which a replay is complete, 0 before the first update",
        },
        window: Series {
            name: "hydrant_retained_slots",
            help: "Newest slot seen minus the oldest complete slot, plus one",
        },
        discarded: Series {
            name: "hydrant_rejected_owner_updates_total",
            help: "Account updates dropped before the journal because their owner is rejected",
        },
        version: version::labelled,
    };

    fn nothing() -> Subscription {
        Subscription::nothing()
    }

    fn parse(request: SubscribeRequest, limits: &Limits) -> Result<Asked<Self>, Status> {
        Ok(match request::parse(request, limits)? {
            Request::Subscribe(subscribe) => Asked::Subscribe(subscribe),
            Request::Ping(id) => Asked::Reply(wire::pong(id)),
        })
    }

    fn record<F: Framing>(
        frames: &mut F,
        subscription: &Subscription,
        event: EventRef<'_, AccountMeta>,
        mask: u64,
    ) {
        subscription.frame(frames, mask, &event);
    }

    fn ping<F: Framing>(frames: &mut F) {
        frames.push_message(&wire::ping());
    }

    fn unary(path: &str, opener: &Opener<Routes>) -> Option<Unary> {
        match path {
            PING => Some(Unary::new(Pong)),
            REPLAY_INFO => Some(Unary::new(ReplayInfo {
                first_available: opener.complete_from().unwrap_or(NOT_ESTABLISHED),
            })),
            GET_VERSION => Some(Unary::new(Version)),
            _ => None,
        }
    }
}

struct Pong;

impl UnaryService<PingRequest> for Pong {
    type Response = PongResponse;
    type Future = Ready<Result<tonic::Response<PongResponse>, Status>>;

    fn call(&mut self, request: tonic::Request<PingRequest>) -> Self::Future {
        let count = request.get_ref().count;
        ready(Ok(tonic::Response::new(PongResponse { count })))
    }
}

struct Version;

impl UnaryService<GetVersionRequest> for Version {
    type Response = GetVersionResponse;
    type Future = Ready<Result<tonic::Response<GetVersionResponse>, Status>>;

    fn call(&mut self, _: tonic::Request<GetVersionRequest>) -> Self::Future {
        let version = version::json();
        ready(Ok(tonic::Response::new(GetVersionResponse { version })))
    }
}

struct ReplayInfo {
    first_available: u64,
}

impl UnaryService<SubscribeReplayInfoRequest> for ReplayInfo {
    type Response = SubscribeReplayInfoResponse;
    type Future = Ready<Result<tonic::Response<SubscribeReplayInfoResponse>, Status>>;

    fn call(&mut self, _: tonic::Request<SubscribeReplayInfoRequest>) -> Self::Future {
        let first_available = self.first_available;
        ready(Ok(tonic::Response::new(SubscribeReplayInfoResponse {
            first_available: Some(first_available),
        })))
    }
}
