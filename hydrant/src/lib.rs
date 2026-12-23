//! Streams events from one process to many readers through shared memory.
//!
//! A publisher thread copies an event, a fixed-size header and a payload of bytes, into a shared-memory ring and returns without waiting for any reader. One pump thread reads the ring, puts the events of every publishing thread in one order and appends them to a journal. Readers follow the journal: ports in the pump's own process, followers that map it from other processes of the same machine, and, through the `hydrant-grpc` and `hydrant-rdma` crates, clients on other machines. A reader that missed events is told so, with the position to resume from, and never receives a damaged or reordered stream without a record that says where.
//!
//! # The pieces
//!
//! - [`Event`] is the header type of a stream. [`Publisher`] publishes it with a payload, [`Receiver`] receives it in one process and [`Subscriber`] receives it from a journal another process shares. They are the whole interface for a program that only publishes and receives.
//! - [`ring`] is the shared-memory queue between the publishers and the pump. Each publishing thread writes its own lane, and the reader assembles the cells of each update, orders the lanes and reports every loss as a gap. A [`RingPlan`] sizes it.
//! - [`journal`] is the log the pump writes: records in sequence, each an event or a gap, kept within a byte budget and evicted oldest first. Its bell wakes the followers that sleep on it. It can be replayed from a position while it still holds every event from there on.
//! - [`pump`] is the thread that moves a [`pump::Source`], the ring's reader or any other, into a journal.
//! - `shard` and `acceptor`, behind the `tokio` feature, serve one journal port to many network sessions on a single-threaded runtime and spread accepted connections over such shards.
//! - [`racy`] copies out of memory that another process may be writing, [`pin`] pins a thread to a CPU, and [`shutdown`] carries a stop request from a signal or a caller to the threads that poll it.
//!
//! # Platforms
//!
//! The ring is the event system of `agave-event-system`, which exists on Linux only. Elsewhere the crate builds and publishing succeeds, but every publish is discarded and no reader ever finds a stream: a [`Receiver`] stays idle. [`ring::SUPPORTED`] is the constant that says which. Sharing a journal with other processes needs `memfd` and futexes, so off Linux [`Pumped::shared`] fails with `ConfigError::Share` and [`Subscriber::attach`] with `AttachError::Io`, both of kind `Unsupported`. A journal private to one process, its writer, ports and shards work on every Unix. The crate is built for 64-bit `x86_64` and `aarch64` and does not compile for another processor.
//!
//! # Example
//!
//! One event type, published and received. The two halves usually run in two processes that name the same events directory, as `examples/ring` does.
//!
//! ```no_run
//! use hydrant::{
//!     Event, Publisher, Received, Receiver,
//!     wincode::{SchemaRead, SchemaWrite},
//! };
//! use std::path::Path;
//!
//! #[derive(Clone, Copy, PartialEq, SchemaRead, SchemaWrite)]
//! #[wincode(crate = "hydrant::wincode")]
//! struct Message {
//!     id: u64,
//! }
//!
//! impl Event for Message {
//!     const STREAM: &str = "ring.messages";
//!     const MAX_PAYLOAD: usize = 1024;
//!
//!     fn position(&self) -> u64 {
//!         self.id
//!     }
//! }
//!
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let events = Path::new("/tmp/events");
//!     let mut publisher = Publisher::<Message>::create(events)?;
//!     let mut receiver = Receiver::<Message>::open(events)?;
//!     publisher.publish(&Message { id: 1 }, b"message 1")?;
//!     loop {
//!         match receiver.next() {
//!             Received::Event { header, payload } => {
//!                 println!("{} {}", header.id, payload.escape_ascii());
//!                 return Ok(());
//!             }
//!             Received::Gap { cause, resume } => eprintln!("missed {cause:?}, resume at {resume}"),
//!             Received::Lapped { resume } => eprintln!("lapped, resume at {resume:?}"),
//!             Received::Idle => receiver.park(),
//!             Received::Ended => return Ok(()),
//!         }
//!     }
//! }
//! ```
//!
//! # Further reading
//!
//! - [`README.md`](https://github.com/loocapro/hydrant/blob/main/README.md) has the measurements and the runnable examples, [`hydrant/README.md`](https://github.com/loocapro/hydrant/blob/main/hydrant/README.md) has the diagrams of the shared ring, and each of `hydrant-solana`, `hydrant-grpc` and `hydrant-rdma` has a README of its own.
//! - [`INVARIANTS.md`](https://github.com/loocapro/hydrant/blob/main/INVARIANTS.md) lists every operation that could panic outside tests and what keeps it from panicking. The `# Panics` sections of this documentation name the panics that are deliberate.
//! - `UPSTREAM.md` lists the patched crates the workspace builds against.

#![warn(missing_docs)]

#[cfg(feature = "tokio")]
pub mod acceptor;
mod event;
#[cfg(feature = "hop-timing")]
pub mod hop;
pub mod journal;
pub mod pin;
pub mod pump;
pub mod racy;
pub mod ring;
#[cfg(feature = "tokio")]
pub mod shard;
pub mod shutdown;

pub use {
    agave_event_system::wincode,
    event::{Event, Publisher, Pumped, Received, Receiver, StartError, Subscriber, source},
    ring::RingPlan,
};
