//! The log a pump writes and every reader follows.
//!
//! A journal is a sequence of records. Each is an event, with metadata of type `M`, a position and a payload of bytes, or a gap that says events were lost. One [`Writer`] appends them, and the journal has three kinds of reader:
//!
//! - a [`Port`], in the writer's process, reads records in place;
//! - a [`Follower`], in another process, maps the journal read-only and copies each record out before it trusts it (Linux only);
//! - an [`Observer`] reads the counters.
//!
//! The records live in segments inside a byte budget. When the budget is full the oldest segment is evicted, whoever still reads it: a reader that was behind is answered `Lapped` and goes on at the oldest record kept.
//!
//! # Terms
//!
//! - The sequence of a record is its index in the journal. Sequences only grow, and a segment closed before it is full leaves the rest of its sequences unused.
//! - The head is one past the sequence of the last record published to readers, and the tail is the sequence of the oldest record kept. The writer publishes the head with every record while its pump keeps up with the source or a port is parked, and once every 16 records and at the end of every sweep while the pump is behind. A publish is one store of the head while no reader sleeps: a reader that is about to sleep for the first time arms the writer, which from then on follows each store with a memory barrier and a look for sleepers, until a long run of publishes has woken nobody.
//! - The position of an event is its place in replay order, given by its publisher. The horizon of a record is the highest position appended up to it.
//! - The replay floor, `complete_from`, is the lowest position a replay can start from without missing an event the journal no longer holds or never received. It rises with every eviction and every loss, and at [`NO_COMPLETE_REPLAY`] no replay is complete.

mod area;
mod arm;
mod bell;
mod config;
mod draft;
mod follower;
mod futex;
mod header;
mod large;
mod layout;
mod observer;
mod port;
mod record;
mod region;
mod segment;
mod share;
mod source;
mod stats;
mod wake;
mod writer;

#[cfg(feature = "fuzzing")]
pub use follower::fuzzing;
#[cfg(test)]
pub(crate) use follower::memory::{Memory, Op};
pub(crate) use stats::CAUSES;
use {
    bell::Bell,
    crossbeam_utils::CachePadded,
    header::Control,
    layout::Layout,
    region::Backing,
    std::{
        marker::PhantomData,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Relaxed},
        },
    },
    wake::PortSlot,
};
pub use {
    config::{ConfigError, JournalConfig, Share},
    draft::{Draft, FrameMut, Room, Sealed},
    follower::{AttachError, Copied, Followed, Follower, Next, Parked, Plain, Schema, Why},
    observer::Observer,
    port::{Cursor, Incomplete, Lookup, Port, Read, Watched},
    record::{Cause, Ended, EventRef, KindRef, Large, Lost, Meta, PayloadRef, RecordRef},
    source::Source,
    stats::{PortStats, PumpStats},
    writer::{SweepStats, Writer},
};
use {record::Record, stats::PumpCells};

/// The size in bytes of a record whose metadata is at most 80 bytes with an alignment of at most 8: two cache lines.
pub const RECORD_BYTES: usize = 128;
pub(crate) const SEGMENTS_TARGET: usize = 256;
pub(crate) const INLINE_RESERVATION_MAX: usize = 16 * 1024;
pub(crate) const PIN_SLOTS: usize = 2;
pub(crate) const HEAD_BATCH: usize = 16;
pub(crate) const WAKE_FANOUT: usize = 4;
pub(crate) const MIN_SEGMENT_BYTES: usize = 16 * INLINE_RESERVATION_MAX;
pub(crate) const LARGEST_SEGMENT_BYTES: usize = 1 << 31;
pub(crate) const LARGEST_UPDATES_RESIDENT: usize = 4;

/// The size in bytes of a record with metadata `M`, a multiple of 64. A follower attaches only to a journal whose records have the size of its own.
pub const fn record_bytes<M>() -> usize {
    size_of::<Record<M>>()
}
/// The replay floor at which no replay is complete: one past the largest position, which no position reaches.
pub const NO_COMPLETE_REPLAY: u64 = u64::MAX;

const PORTS_PER_WORD: usize = 64;
const CLOSED: u64 = 1 << 63;
const SEQ_MASK: u64 = !CLOSED;
const DEFAULT_BUDGET: usize = 1 << 30;
const ADDRESSABLE_BYTES: u64 = isize::MAX as u64;
pub(crate) const DRAFT_SLACK: usize = INLINE_RESERVATION_MAX;

static JOURNALS: AtomicU64 = AtomicU64::new(0);

/// The ends of one journal, as [`open`] returns them. The journal's memory is released when all of them have dropped.
///
/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[non_exhaustive]
pub struct Opened<M: Meta> {
    /// The writer, which a [`Pump`](crate::pump::Pump) takes.
    pub writer: Writer<M>,
    /// The reading ports, as many as [`JournalConfig::ports`] asked for.
    pub ports: Vec<Port<M>>,
    /// The view of the counters. It can be cloned.
    pub observer: Observer<M>,
}

/// Opens a journal and, when the config shares it, publishes it in the share's directory as two links, `journal` and `bell`, that name the memory of this process.
///
/// # Errors
///
/// - [`ConfigError::TooManyPorts`], [`ConfigError::BudgetTooSmall`] and [`ConfigError::BudgetTooLarge`] for a budget and ports that do not fit each other or the machine.
/// - [`ConfigError::SharedWithoutLargestUpdate`] and [`ConfigError::SharedWithoutOpenDrafts`] for a shared config built without [`JournalConfig::shared_at`].
/// - [`ConfigError::Share`] when the memory cannot be mapped or the links cannot be made. Off Linux a shared journal always fails with it, of kind `Unsupported`.
pub fn open<M: Meta>(config: JournalConfig) -> Result<Opened<M>, ConfigError> {
    let layout = Layout::for_config::<M>(&config)?;
    let backing = match config.share {
        Some(_) => Backing::Shared,
        None => Backing::Private,
    };
    let bell = Bell::new(
        backing,
        layout.control.generation,
        arm::InProcess::initial(),
    )
    .map_err(ConfigError::Share)?;
    let mut opened = assemble(layout, config.ports, bell);
    if let Some(share) = &config.share {
        opened
            .writer
            .share_at(&share.dir)
            .map_err(ConfigError::Share)?;
    }
    Ok(opened)
}

#[cfg(any(test, feature = "fuzzing"))]
pub(crate) fn open_tiny<M: Meta>(segment_bytes: usize, pool: usize, ports: usize) -> Opened<M> {
    let layout = Layout::build::<M>(segment_bytes, pool, ports, layout::Site::PRIVATE);
    private(layout.expect("a private region"), ports)
}

#[cfg(test)]
pub(crate) fn open_tiny_slotted<M: Meta>(
    segment_bytes: usize,
    pool: usize,
    ports: usize,
    octaves: area::Octaves,
) -> Opened<M> {
    let site = layout::Site {
        octaves: Some(octaves),
        ..layout::Site::PRIVATE
    };
    let layout = Layout::build::<M>(segment_bytes, pool, ports, site);
    private(layout.expect("a private region"), ports)
}

/// A journal whose large area has `open_drafts` slots in the octave of its largest draft and no more, as on a machine without memory.
#[cfg(test)]
pub(crate) fn open_tiny_with_slots<M: Meta>(
    segment_bytes: usize,
    pool: usize,
    largest_draft: usize,
    open_drafts: usize,
) -> Opened<M> {
    let octaves = area::Octaves::sized(0, largest_draft, open_drafts).expect("a small area");
    open_tiny_slotted(segment_bytes, pool, 1, octaves)
}

#[cfg(any(test, feature = "fuzzing"))]
fn private<M: Meta>(layout: Layout, ports: usize) -> Opened<M> {
    let bell = Bell::new(
        Backing::Private,
        layout.control.generation,
        arm::InProcess::initial(),
    )
    .expect("a private bell");
    assemble(layout, ports, bell)
}

fn assemble<M: Meta>(layout: Layout, ports: usize, bell: Bell) -> Opened<M> {
    let journal = Arc::new(Journal::new(layout, ports, bell));
    Opened {
        writer: Writer::new(Arc::clone(&journal)),
        ports: (0..ports)
            .map(|index| Port::new(Arc::clone(&journal), index))
            .collect(),
        observer: Observer { journal },
    }
}

#[repr(C)]
pub(crate) struct Journal<M> {
    layout: CachePadded<Layout>,
    control: Control,
    bell: Bell,
    parked: Box<[CachePadded<AtomicU64>]>,
    /// Whether a port may be asleep, as `arm` names it. The followers have a word of their own in the bell, which they can write and the ports do not trust.
    armed: CachePadded<AtomicU64>,
    /// Set by a test that runs on one thread, where no barrier is needed, to have the arming go on as if the writer had crossed one.
    #[cfg(test)]
    feigned_barrier: std::sync::atomic::AtomicBool,
    slots: Box<[CachePadded<PortSlot>]>,
    stats: CachePadded<PumpCells>,
    id: u64,
    meta: PhantomData<fn() -> M>,
}

impl<M> Journal<M> {
    fn new(layout: Layout, ports: usize, bell: Bell) -> Self {
        let words = ports.div_ceil(PORTS_PER_WORD).max(1);
        let control = layout.control;
        Self {
            layout: CachePadded::new(layout),
            control,
            bell,
            parked: (0..words)
                .map(|_| CachePadded::new(AtomicU64::new(0)))
                .collect(),
            armed: CachePadded::new(AtomicU64::new(arm::InProcess::initial())),
            #[cfg(test)]
            feigned_barrier: std::sync::atomic::AtomicBool::new(false),
            slots: (0..ports)
                .map(|_| CachePadded::new(PortSlot::default()))
                .collect(),
            stats: CachePadded::new(PumpCells::default()),
            id: JOURNALS.fetch_add(1, Relaxed),
            meta: PhantomData,
        }
    }
}

impl<M> arm::Barrier for Journal<M> {
    fn cross(&self) -> bool {
        #[cfg(test)]
        if self.feigned_barrier.load(Relaxed) {
            return true;
        }
        arm::Barrier::cross(&arm::InProcess)
    }
}

#[cfg(test)]
impl<M> Journal<M> {
    /// Leaves the journal unarmed with a barrier that is only said to be crossed: for a test whose writer and readers are one thread.
    pub(crate) fn unarm_on_one_thread(&self) {
        self.feigned_barrier.store(true, Relaxed);
        self.armed.store(arm::UNARMED, Relaxed);
        self.bell.armed().store(arm::UNARMED, Relaxed);
    }

    pub(crate) fn ports_arming(&self) -> u64 {
        arm::state(self.armed.load(Relaxed))
    }
}

impl<M> Drop for Journal<M> {
    fn drop(&mut self) {
        for segment in &self.layout.pool {
            // SAFETY: the journal is being dropped, so no writer, port or pin remains and every buffer its segments hold is ours to release
            unsafe { segment.release_large() };
        }
    }
}

#[cfg(test)]
mod tests;
