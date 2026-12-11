mod door;
mod exporter;
mod ffi;
mod handshake;
mod port;
mod proof;
mod push;
mod reaper;
mod remote;
mod seats;
mod serving;
mod socket;
#[cfg(test)]
mod tests;
mod verbs;

pub use {
    exporter::{Binding, Exporter},
    remote::{Dialing, Remote},
};

/// The address the device tests reach their RDMA device through: `RDMA_HYDRANT_TEST_ADDR` when set, which picks the device that carries it, and otherwise loopback, which picks the first active RoCE v2 port with an IPv4 address.
#[cfg(test)]
fn test_address() -> std::net::IpAddr {
    const TEST_ADDR: &str = "RDMA_HYDRANT_TEST_ADDR";
    match std::env::var(TEST_ADDR) {
        Ok(address) => address.parse().expect("an IP address to test through"),
        Err(_) => std::net::Ipv4Addr::LOCALHOST.into(),
    }
}
