mod args;
mod export;
mod launch;
mod realtime;
mod ring;

use {
    crate::{
        account_event::{ACCOUNT_RING, AccountUpdate},
        grpc::Yellowstone,
    },
    grpc_hydrant::serve,
    hydrant::acceptor::Endpoint,
    std::net::{IpAddr, Ipv4Addr, SocketAddr},
};
pub use {
    args::Args,
    grpc_hydrant::serve::{ServeReport, Server, start},
    realtime::Realtime,
    ring::start_ring,
};

const SERVED_JOURNAL_BYTES: usize = 10 << 30;
const DEFAULT_LISTEN: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 10_000);

pub type ServeConfig = serve::ServeConfig<Yellowstone>;

pub fn defaults() -> ServeConfig {
    ServeConfig::new(
        vec![Endpoint::Tcp(DEFAULT_LISTEN)],
        ACCOUNT_RING.journal_config::<AccountUpdate>(),
    )
}
