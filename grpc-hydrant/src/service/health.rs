use {
    futures_core::Stream,
    std::{
        future::{Ready, ready},
        pin::Pin,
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

pub struct Watch(pub &'static str);

impl ServerStreamingService<HealthCheckRequest> for Watch {
    type Response = HealthCheckResponse;
    type ResponseStream = Announced;
    type Future = Ready<Result<tonic::Response<Announced>, Status>>;

    fn call(&mut self, request: tonic::Request<HealthCheckRequest>) -> Self::Future {
        let announced = serving(self.0, request.get_ref()).map(|status| Announced {
            status: Some(status),
        });
        ready(announced.map(tonic::Response::new))
    }
}

pub struct Announced {
    status: Option<HealthCheckResponse>,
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
    fn the_overall_and_protocol_services_are_serving_and_others_are_not_found() {
        for name in [OVERALL, SERVICE] {
            assert_eq!(serving(SERVICE, &asking(name)).unwrap().status, SERVING);
        }
        let unknown = serving(SERVICE, &asking("other")).unwrap_err();
        assert_eq!(unknown.code(), tonic::Code::NotFound);
        assert_eq!(unknown.message(), "service not registered");
    }
}
