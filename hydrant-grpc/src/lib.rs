//! Serves a hydrant event stream to gRPC clients over HTTP/2.
//!
//! [`Server::serve`] serves the events directory of one [`hydrant::Event`] in the wire format of [`Events`] until SIGINT or SIGTERM. [`serve::start`] does the same for any wire format that implements [`protocol::Protocol`], with the settings of [`serve::ServeConfig`]. [`client::Client`] receives what [`Server`] sends.
//!
//! # Pieces
//!
//! - [`serve`]: the threads of a server. One pump thread reads the source into a journal, one acceptor thread hands connections to the shards, and each shard thread serves its connections on a current-thread runtime.
//! - [`protocol`]: the trait a wire format implements, and what a subscribe request parses into.
//! - [`frames`]: gRPC message framing. A payload of at least [`frames::HTTP2_FRAME_SIZE`] bytes that the journal holds in shared memory is sent by reference, not copied, unless the client negotiated compression.
//! - [`client`]: a tonic client for the wire format of [`Events`].
//! - [`metrics`]: the counters of a server and the Prometheus endpoint that exposes them.
//! - [`quota`]: limits on subscriptions per subscriber and connections per address.
//! - [`tls`]: the certificate settings.
//! - [`connection`], [`http2`], [`streams`]: one served connection. Apart from [`connection::Keepalive`] they are public for the workspace's own use.
//!
//! A stream starts with nothing selected, and each request on it replaces its subscription. When the server closes a stream, the status says why and the trailer named by [`protocol::Protocol::RESUME_HEADER`] holds the position to resume from. gzip and zstd are negotiated per stream. The standard `grpc.health.v1.Health` service answers for the whole server and for [`protocol::Protocol::SERVICE`].
//!
//! # Platforms
//!
//! Plain TCP and Unix sockets are served on Linux and macOS. TLS needs Linux: TLS 1.3 records are encrypted by the kernel (the `tls` module), TLS 1.2 by rustls in user space. On other platforms [`serve::start`] refuses a configuration that sets [`serve::ServeConfig::tls`] with [`std::io::ErrorKind::Unsupported`], and `tls::prepare` and `tls::Certified` are not compiled. The hydrant ring carries events only on Linux, so elsewhere a server that reads a ring accepts subscribers and has no event to send them.
//!
//! # Features
//!
//! - `fixtures`: off by default. On Linux it compiles `tls::fixtures`, the test certificate under `tests/fixtures/tls` and a client configuration that trusts it, for the tests of crates that serve through this one. The server key is in the repository, so nothing outside a test may enable it.
//!
//! # Example
//!
//! ```no_run
//! use {
//!     hydrant_grpc::{Server, client::Client},
//!     hydrant::{
//!         Event,
//!         wincode::{SchemaRead, SchemaWrite},
//!     },
//!     std::{error::Error, path::Path},
//! };
//!
//! #[derive(Clone, Copy, PartialEq, SchemaRead, SchemaWrite)]
//! #[wincode(crate = "hydrant::wincode")]
//! struct Message {
//!     id: u64,
//! }
//!
//! impl Event for Message {
//!     const STREAM: &str = "grpc.messages";
//!     const MAX_PAYLOAD: usize = 1024;
//!
//!     fn position(&self) -> u64 {
//!         self.id
//!     }
//! }
//!
//! // serves what a `Publisher<Message>` writes to /tmp/events, until SIGINT or SIGTERM
//! fn serve() -> Result<(), Box<dyn Error>> {
//!     Server::<Message>::serve(Path::new("/tmp/events"), "127.0.0.1:9000".parse()?)?;
//!     Ok(())
//! }
//!
//! // prints every message published after the subscription
//! async fn receive() -> Result<(), Box<dyn Error>> {
//!     let mut client = Client::<Message>::connect("http://127.0.0.1:9000").await?;
//!     let mut updates = client.subscribe(None).await?;
//!     while let Some(update) = updates.next().await? {
//!         println!("{} {}", update.header.id, update.payload.escape_ascii());
//!     }
//!     Ok(())
//! }
//! # fn main() {}
//! ```
//!
//! The crate's `README.md` has the proto of the default wire format and the outline of a custom one. `INVARIANTS.md` at the repository root lists every operation of this crate that could panic and what keeps it from panicking.

#![warn(missing_docs)]

mod admission;
pub mod client;
mod compress;
pub mod connection;
mod drain;
mod events;
pub mod frames;
pub mod http2;
mod log;
pub mod metrics;
pub mod protocol;
pub mod quota;
pub mod serve;
mod server;
mod service;
mod start_gate;
pub mod streams;
#[cfg(test)]
mod testing;
pub mod tls;

pub use {
    events::Events,
    serve::ServeReport,
    server::{ServeError, Server},
};
