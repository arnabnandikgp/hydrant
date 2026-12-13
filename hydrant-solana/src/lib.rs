//! A daemon that serves a Solana validator's account updates from outside the validator, and the library its publisher and its readers use.
//!
//! The validator writes each update once into a shared-memory ring. The daemon reads the ring into a journal of fixed memory and serves the journal over Yellowstone gRPC to clients anywhere, and through shared memory to programs on the validator's machine.
//! It serves account updates at processed commitment. It does not serve slots, transactions or blocks.
//!
//! # Pieces
//!
//! - [`AccountPublisher`], in [`account_event`]: the validator's side. It publishes an [`AccountHeader`] and the account data into the ring.
//! - `run`: the daemon, which the `hydrant-solana` binary calls with its arguments. It reads the ring, or a capture file, and serves gRPC, the shared journal and, with the `rdma` feature, the shared journal over RDMA.
//! - [`Receiver`], in [`client`]: a reader on the daemon's machine. It attaches to the directory the daemon shares and yields each [`Account`]. Over a `Remote` of `hydrant-rdma` the same receiver reads on another machine.
//! - [`AccountMeta`] and [`SCHEMA`]: the record type and the schema tag of the daemon's journal, which a reader built on `hydrant` or `hydrant-rdma` names.
//!
//! # Features
//!
//! - `server`, on by default: the daemon, that is `run`, the binary and the gRPC server, with their dependencies on tokio, tonic and `hydrant-grpc`.
//!   Without it the crate is the publisher and the reader alone, for a program that only publishes or only reads.
//! - `rdma`, off by default: `--rdma-listen`, which exports the shared journal to readers on other machines through `hydrant-rdma`. It turns `server` on and links `libibverbs.so.1`. Without it the daemon refuses the flag.
//!
//! # Platforms
//!
//! Linux is the platform the daemon serves a validator on. Elsewhere the crate builds and the daemon serves a capture file over gRPC, but the event system does nothing, so a publish reaches no reader, and the shared journal does not exist, so [`Receiver::attach`] fails with an `Unsupported` I/O error.
//!
//! # Example
//!
//! A program on the daemon's machine prints every account update. The daemon was started with `--share-dir /tmp/share`.
//!
//! ```no_run
//! use hydrant_solana::{Received, Receiver};
//!
//! fn main() -> Result<(), hydrant_solana::AttachError> {
//!     let mut receiver = Receiver::attach_when_serving("/tmp/share".as_ref())?;
//!     loop {
//!         match receiver.next() {
//!             Received::Account(account) => {
//!                 println!("{} {} {}", account.pubkey, account.slot, account.data.len())
//!             }
//!             Received::Idle => receiver.park(),
//!             Received::Ended => return Ok(()),
//!             missed => eprintln!("{missed:?}"),
//!         }
//!     }
//! }
//! ```
//!
//! # Further reading
//!
//! - `hydrant-solana/README.md`: measurements against the geyser plugin, a quick start, and reading over gRPC, from the same machine and from another machine.
//! - `hydrant-solana/docs/`: `running.md` for flags, TLS, journal sizing and metrics, `grpc.md` for what the gRPC server supports, `architecture.md` for how the daemon works.
//! - `INVARIANTS.md` at the repository root: every operation that could panic outside tests, and why it cannot.
//! - `hydrant-solana/examples/`: `publish.rs` stands in for a validator, `grpc.rs` and `ring.rs` are complete readers, and `rdma.rs` reads the journal from another machine, and shows as library code the exporter `--rdma-listen` runs.
#![warn(missing_docs)]

mod account;
#[cfg(feature = "server")]
mod account_assembly;
pub mod account_event;
#[cfg(feature = "server")]
mod capture;
#[cfg(feature = "server")]
mod capture_source;
#[cfg(feature = "server")]
mod cli;
pub mod client;
#[cfg(feature = "server")]
mod filter;
#[cfg(feature = "server")]
mod grpc;
#[cfg(feature = "server")]
mod pipeline;
#[cfg(feature = "server")]
mod rejecting;
#[cfg(feature = "server")]
mod request;
#[cfg(feature = "server")]
mod routes;
#[cfg(feature = "server")]
mod serve;
#[cfg(feature = "server")]
mod subscription;
mod suffix;
#[cfg(all(test, feature = "server"))]
mod tests;
// the tests that reach it are those of the server and the Linux ones of the client
#[cfg(all(test, any(feature = "server", target_os = "linux")))]
mod testing;
#[cfg(feature = "server")]
mod wire;

/// Internals re-exported for the workspace's own benches. Not a public interface: anything here may change without notice.
#[cfg(feature = "server")]
pub use cli::run;

#[cfg(feature = "server")]
#[doc(hidden)]
pub mod bench {
    pub use crate::{
        account::AccountMeta,
        account_assembly::AccountLanes,
        capture::{CaptureReader, CaptureRecord},
        capture_source::{CaptureLanes, CaptureSource, open_reader},
        filter::{AccountFilter, DataSlice, Memcmp},
        pipeline::{PipelineConfig, run as run_pipeline},
        routes::Routes,
        serve::Args,
        subscription::Subscription,
        wire::{filter_name, framed},
    };
    pub use hydrant_grpc::frames::Head;
}

pub use account::{AccountMeta, SCHEMA};
pub use account_event::{AccountHeader, AccountPublisher};
pub use client::{Account, AttachError, Cause, Incomplete, NO_COMPLETE_REPLAY, Received, Receiver};
