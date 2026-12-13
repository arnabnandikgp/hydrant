use {
    super::{Peer, ShardConnections},
    crate::{
        connection::{Connection, Keepalive, Reset},
        http2::{Retiring, Served},
        protocol::Protocol,
        service::Service,
        streams::Streams,
        tls::{Certified, Handshake, Retire, Secured, UserTls, install},
    },
    hydrant::acceptor::Occupancy,
    std::{net::TcpStream as StdTcpStream, os::fd::AsRawFd, rc::Rc},
    tokio::{
        io::{AsyncRead, AsyncWrite},
        sync::watch,
    },
};

struct Retirement<P: Protocol> {
    service: Service<P>,
    retiring: Rc<Retiring>,
}

impl<P: Protocol> Retire for Retirement<P> {
    fn retire(&self) {
        self.service.drain();
        self.retiring.retire();
    }
}

impl<P: Protocol> ShardConnections<P> {
    pub(super) fn admit_secured(&mut self, stream: StdTcpStream, peer: Peer) {
        let Some(certified) = &mut self.policy.tls else {
            return self.admit_plain(stream, peer);
        };
        let config = certified.current();
        if let Some((handshake, occupancy, reset)) = self.admission.handshake(stream, config) {
            self.spawn_secured(handshake, occupancy, reset, peer);
        }
    }

    fn spawn_secured(
        &mut self,
        handshake: Handshake,
        occupancy: Occupancy,
        reset: Reset,
        peer: Peer,
    ) {
        let streams = Streams::default();
        let securing = Securing {
            service: self.connection_service(&streams, peer.address),
            streams,
            retiring: Rc::new(Retiring::new()),
            occupancy,
            reset,
            keepalive: self.policy.keepalive,
            drain: self.drain.subscribe(),
            records: self
                .policy
                .tls
                .as_ref()
                .map_or(0, Certified::aes_gcm_records),
        };
        self.tasks.spawn_local(async move {
            let _held = peer.held;
            if let Ok(secured) = handshake.await {
                securing.serve(secured).await;
            }
        });
    }
}

struct Securing<P: Protocol> {
    service: Service<P>,
    streams: Streams,
    retiring: Rc<Retiring>,
    occupancy: Occupancy,
    reset: Reset,
    keepalive: Keepalive,
    drain: watch::Receiver<()>,
    records: u64,
}

impl<P: Protocol> Securing<P> {
    async fn serve(self, secured: Secured) {
        let retirement = Rc::new(Retirement {
            service: self.service.clone(),
            retiring: Rc::clone(&self.retiring),
        });
        match secured {
            Secured::Kernel(negotiated) => {
                if let Ok(stream) =
                    install(negotiated, self.records, self.keepalive.timeout, retirement)
                {
                    self.served(stream).await;
                }
            }
            Secured::User(user) => {
                let stream = UserTls::new(user, self.records, retirement);
                self.served(stream).await;
            }
        }
    }

    fn served<S>(self, stream: S) -> Served<Connection<S>, Service<P>>
    where
        S: AsyncRead + AsyncWrite + AsRawFd + Unpin + 'static,
    {
        let connection = Connection::new(stream, self.keepalive.timeout)
            .counted(self.occupancy)
            .resettable(self.reset);
        Served::new(
            connection,
            self.service,
            self.streams,
            self.keepalive,
            self.drain,
        )
        .retirable(&self.retiring)
    }
}
