use {
    futures_core::Stream,
    std::{
        future::{Ready, ready},
        pin::Pin,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
        task::{Context, Poll},
    },
    tonic::{
        Status,
        server::{ServerStreamingService, UnaryService},
    },
};

pub const CHECK: &str = "/grpc.health.v1.Health/Check";
pub const WATCH: &str = "/grpc.health.v1.Health/Watch";

const OVERALL: &str = "";
const SERVING: i32 = 1;
pub const WATCHES: usize = 4;

#[derive(Clone, Default)]
pub struct Watches(Arc<AtomicUsize>);

pub struct Watching(Watches);

impl Watches {
    pub fn admit(&self) -> Option<Watching> {
        let open = self.0.fetch_add(1, Relaxed);
        let watching = Watching(self.clone());
        (open < WATCHES).then_some(watching)
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        (self.0).0.fetch_sub(1, Relaxed);
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct HealthCheckRequest {
    #[prost(string, tag = "1")]
    pub service: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct HealthCheckResponse {
    #[prost(int32, tag = "1")]
    pub status: i32,
}

fn serving(service: &str, request: &HealthCheckRequest) -> Result<HealthCheckResponse, Status> {
    match request.service.as_str() {
        asked if asked == OVERALL || asked == service => {
            Ok(HealthCheckResponse { status: SERVING })
        }
        _ => Err(Status::not_found("service not registered")),
    }
}

pub struct Check(pub &'static str);

impl UnaryService<HealthCheckRequest> for Check {
    type Response = HealthCheckResponse;
    type Future = Ready<Result<tonic::Response<HealthCheckResponse>, Status>>;

    fn call(&mut self, request: tonic::Request<HealthCheckRequest>) -> Self::Future {
        ready(serving(self.0, request.get_ref()).map(tonic::Response::new))
    }
}

pub struct Watch {
    service: &'static str,
    watching: Option<Watching>,
}

impl Watch {
    pub fn new(service: &'static str, watching: Watching) -> Self {
        Self {
            service,
            watching: Some(watching),
        }
    }
}

impl ServerStreamingService<HealthCheckRequest> for Watch {
    type Response = HealthCheckResponse;
    type ResponseStream = Announced;
    type Future = Ready<Result<tonic::Response<Announced>, Status>>;

    fn call(&mut self, request: tonic::Request<HealthCheckRequest>) -> Self::Future {
        let announced = serving(self.service, request.get_ref()).map(|status| Announced {
            status: Some(status),
            _watching: self.watching.take(),
        });
        ready(announced.map(tonic::Response::new))
    }
}

pub struct Announced {
    status: Option<HealthCheckResponse>,
    _watching: Option<Watching>,
}

impl Stream for Announced {
    type Item = Result<HealthCheckResponse, Status>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.status.take() {
            Some(status) => Poll::Ready(Some(Ok(status))),
            None => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SERVICE: &str = "test.Echo";

    fn asking(service: &str) -> HealthCheckRequest {
        HealthCheckRequest {
            service: service.into(),
        }
    }

    #[test]
    fn a_connection_holds_a_bounded_number_of_watches_and_a_dropped_one_frees_its_place() {
        let watches = Watches::default();
        let mut held: Vec<Watching> = (0..WATCHES).map(|_| watches.admit().unwrap()).collect();

        assert!(watches.admit().is_none());
        assert!(Watches::default().admit().is_some());
        held.pop();

        assert!(watches.admit().is_some());
    }

    #[test]
    fn the_overall_and_protocol_services_are_serving_and_others_are_not_found() {
        for name in [OVERALL, SERVICE] {
            assert_eq!(serving(SERVICE, &asking(name)).unwrap().status, SERVING);
        }
        let unknown = serving(SERVICE, &asking("other")).unwrap_err();
        assert_eq!(unknown.code(), tonic::Code::NotFound);
        assert_eq!(unknown.message(), "service not registered");
    }
}
