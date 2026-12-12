//! The shared-memory ring between the publishers and the pump, and the reader that turns its cells into journal records.
//!
//! The ring is a stream of `agave-event-system`: a queue of fixed-size cells with one lane for each publishing thread and one subscriber slot, which hydrant's reader holds. A [`Lane`] cuts an update into cells and stamps each with its [`Origin`]. The [`Reader`] copies each cell out of the shared memory, assembles the cells of an update in a draft of the journal, merges the lanes by publish time in [`Lanes`], and reports every publish it did not receive as a gap. A [`RingPlan`] sizes the ring, and [`live`] makes the reader a source for a pump.
//!
//! [`Publisher`](crate::Publisher) and [`Receiver`](crate::Receiver) cover the common case. The items here are for an event with a cell layout of its own, which implements [`Publishable`] and [`Assembled`] itself, and for tools that replay captured cells.
//!
//! The event system works on Linux only. Elsewhere publishing discards and no stream is ever found.

mod assembly;
mod attach;
mod cell;
mod chunks;
mod clock;
mod dirs;
mod envelope;
mod frontier;
#[cfg(feature = "fuzzing")]
pub mod fuzzing;
mod lane;
mod lanes;
mod ledger;
mod plan;
mod publishable;
mod published;
pub(crate) mod reader;
mod reader_lock;
mod slot_claim;
mod source;
#[cfg(any(test, feature = "fuzzing"))]
pub mod toy;
pub(crate) mod watcher;

pub use {
    attach::ConnectError,
    cell::{Cell, Origin},
    chunks::encode_chunks,
    clock::SweepClock,
    dirs::RingDirs,
    lane::{Lane, Stream},
    lanes::{Delivery, Lanes},
    plan::RingPlan,
    publishable::{Assembled, Publishable},
    published::{PublishError, PublishedStream},
    reader::{Reader, Step},
    source::{Ring, live, live_with},
};
pub(crate) use {
    envelope::Envelope,
    watcher::{StreamWatcher, Watch},
};
