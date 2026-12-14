//! Follow a hydrant journal on another machine.
//!
//! An [`Exporter`] runs next to the process that shares a journal. It follows the journal and pushes every event into a ring in each reader's memory with one-sided RDMA writes. A [`Remote`] is the reader's end: a [`hydrant::journal::Source`] that polls that ring the way a same-machine follower polls its mapping, and never sends a request across the network. A [`hydrant::Subscriber`] over a `Remote` receives typed events with the same calls as on the same machine.
//!
//! # Pieces
//!
//! - [`Exporter`], made by [`Exporter::bind`] or the [`Binding`] builder, serves any number of readers from one thread in [`Exporter::serve`]. A [`Stop`] stops it, at once or once its readers took the end of their journal, or closes its listener alone, from another thread, [`Counters`] reads what it counted as a [`Snapshot`], and [`Pace`] says whether its serving thread spins or sleeps when idle.
//! - [`Remote`], made by [`Remote::connect`] or the [`Dialing`] builder, is one reader. [`Remote::seek_to`] moves it to a slot the journal still holds.
//! - [`Secret`] is the shared secret both ends prove in the handshake when they are given one.
//! - [`ConnectError`] and [`SeekError`] say why a reader did not connect or did not move.
//! - [`landing`] holds the ring, the frames and the fan-out behind both ends. It is public for this workspace's own use.
//!
//! # Platform support
//!
//! Linux only. It needs an RDMA NIC that speaks RoCE v2 on both machines, and `libibverbs.so.1`, which it opens at run time, when [`Binding::bind`] binds or [`Dialing::connect`] first looks for a device. A binary that holds the crate builds and starts without the library; those calls then return an error of kind [`NotFound`](std::io::ErrorKind::NotFound) that names it.
//!
//! On every other platform the same items exist, so a caller compiles unchanged, and nothing can be exported or read: the builders accept their settings and ignore them, [`Binding::bind`] returns an error of kind [`Unsupported`](std::io::ErrorKind::Unsupported), and [`Dialing::connect`] returns the same error inside [`ConnectError::Io`]. No [`Exporter`] and no [`Remote`] is ever made there.
//!
//! The crate has no cargo features.
//!
//! # Example
//!
//! Share a journal with `Pumped::shared` and export it on the address of the RDMA interface, then receive it on another machine. `Message` is a `#[repr(C)]` [`hydrant::Event`] that is also `Plain`.
//!
//! ```no_run
//! use {
//!     hydrant::{
//!         Event, Pumped, Received, Subscriber,
//!         journal::Plain,
//!         wincode::{SchemaRead, SchemaWrite},
//!     },
//!     hydrant_rdma::{Exporter, Pace, Remote},
//!     std::{error::Error, path::Path},
//! };
//!
//! #[derive(Clone, Copy, PartialEq, SchemaRead, SchemaWrite)]
//! #[wincode(crate = "hydrant::wincode")]
//! #[repr(C)]
//! struct Message {
//!     id: u64,
//! }
//!
//! impl Event for Message {
//!     const STREAM: &str = "rdma.messages";
//!     const MAX_PAYLOAD: usize = 1024;
//!
//!     fn position(&self) -> u64 {
//!         self.id
//!     }
//! }
//!
//! // SAFETY: a repr(C) struct of one integer holds no pointer and is valid for every bit pattern
//! unsafe impl Plain for Message {}
//!
//! fn export() -> Result<(), Box<dyn Error>> {
//!     let share = Path::new("/tmp/share");
//!     let _pumped = Pumped::shared::<Message>(Path::new("/tmp/events"), share)?;
//!     Exporter::<Message>::bind(share, "192.168.1.5:9100")?.serve(Pace::Spinning)?;
//!     Ok(())
//! }
//!
//! fn receive() -> Result<(), Box<dyn Error>> {
//!     let mut subscriber = Subscriber::over(Remote::<Message>::connect("192.168.1.5:9100")?);
//!     loop {
//!         match subscriber.next() {
//!             Received::Event { header, payload } => println!("{} {}", header.id, payload.len()),
//!             Received::Gap { cause, resume } => eprintln!("missed {cause:?}, resume at {resume}"),
//!             Received::Lapped { resume } => eprintln!("lapped, resume at {resume:?}"),
//!             Received::Idle => subscriber.park(),
//!             Received::Ended => return Ok(()),
//!         }
//!     }
//! }
//!
//! fn main() -> Result<(), Box<dyn Error>> {
//!     match std::env::args().nth(1).as_deref() {
//!         Some("export") => export(),
//!         _ => receive(),
//!     }
//! }
//! ```
//!
//! # Security
//!
//! Without a [`Secret`], anyone who can reach the exporter's port can attach and read the whole stream. With one, each end proves it holds the secret before the exporter spends any RDMA resource on the reader. The events are never encrypted on the wire, and the reader trusts the exporter it connects to, which writes straight into the reader's memory. [`Secret`], [`landing::Key`] and [`Remote::connect_trusting`] say what each protects and what it does not.
//!
//! # More
//!
//! The crate's `README.md` describes how the exporter and the reader work, what was measured and the security of the handshake at length. `INVARIANTS.md` at the root of the repository lists every operation of this crate that could panic and why it cannot.

#![warn(missing_docs)]

mod control;
mod error;
pub mod landing;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "linux")]
mod mac;
mod pace;
mod secret;
#[cfg(not(target_os = "linux"))]
mod stub;
#[cfg(test)]
mod testing;

#[cfg(target_os = "linux")]
pub use linux::{Binding, Dialing, Exporter, Remote};
#[cfg(not(target_os = "linux"))]
pub use stub::{Binding, Dialing, Exporter, Remote};
pub use {
    control::{Counters, Snapshot, Stop},
    error::{ConnectError, SeekError},
    pace::Pace,
    secret::Secret,
};
