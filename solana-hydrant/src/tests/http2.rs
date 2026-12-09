use {
    grpc_hydrant::{connection::Keepalive, http2::Served, streams::Streams},
    hyper::body::Incoming,
    std::{cell::Cell, convert::Infallible, rc::Rc},
    tokio::{net::TcpListener, sync::watch, task::LocalSet},
    tonic::{Code, Status, transport::Channel},
    yellowstone_grpc_proto::geyser::{PingRequest, geyser_client::GeyserClient},
};

const REFUSAL: &str = "served by a local service";

struct Refusing(Rc<Cell<usize>>);

impl hyper::service::Service<http::Request<Incoming>> for Refusing {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = std::future::Ready<Result<Self::Response, Infallible>>;

    fn call(&self, _: http::Request<Incoming>) -> Self::Future {
        self.0.set(self.0.get() + 1);
        std::future::ready(Ok(Status::unimplemented(REFUSAL).into_http()))
    }
}

#[tokio::test]
async fn the_service_runs_on_a_local_executor() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let calls = Rc::new(Cell::new(0));
    let local = LocalSet::new();
    let (_drain, drained) = watch::channel(());
    let service = Refusing(Rc::clone(&calls));
    local.spawn_local(async move {
        let stream = listener.accept().await.unwrap().0;
        Served::new(
            stream,
            service,
            Streams::default(),
            Keepalive::default(),
            drained,
        )
        .await;
    });

    let status = local
        .run_until(async move {
            let channel = Channel::from_shared(format!("http://{address}"))
                .unwrap()
                .connect()
                .await
                .unwrap();
            GeyserClient::new(channel)
                .ping(PingRequest { count: 1 })
                .await
                .unwrap_err()
        })
        .await;

    assert_eq!(status.code(), Code::Unimplemented);
    assert_eq!(status.message(), REFUSAL);
    assert_eq!(calls.get(), 1);
}
