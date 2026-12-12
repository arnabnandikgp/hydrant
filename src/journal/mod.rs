mod area;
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

pub const RECORD_BYTES: usize = 128;
pub(crate) const SEGMENTS_TARGET: usize = 256;
pub(crate) const INLINE_RESERVATION_MAX: usize = 16 * 1024;
pub(crate) const PIN_SLOTS: usize = 2;
pub(crate) const HEAD_BATCH: usize = 16;
pub(crate) const WAKE_FANOUT: usize = 4;
pub(crate) const MIN_SEGMENT_BYTES: usize = 16 * INLINE_RESERVATION_MAX;
pub(crate) const LARGEST_SEGMENT_BYTES: usize = 1 << 31;
pub(crate) const LARGEST_UPDATES_RESIDENT: usize = 4;

pub const fn record_bytes<M>() -> usize {
    size_of::<Record<M>>()
}
const PORTS_PER_WORD: usize = 64;
const CLOSED: u64 = 1 << 63;
const SEQ_MASK: u64 = !CLOSED;
const DEFAULT_BUDGET: usize = 1 << 30;
const ADDRESSABLE_BYTES: u64 = isize::MAX as u64;
pub(crate) const DRAFT_SLACK: usize = INLINE_RESERVATION_MAX;

static JOURNALS: AtomicU64 = AtomicU64::new(0);

/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[non_exhaustive]
pub struct Opened<M: Meta> {
    pub writer: Writer<M>,
    pub ports: Vec<Port<M>>,
    pub observer: Observer<M>,
}

pub fn open<M: Meta>(config: JournalConfig) -> Result<Opened<M>, ConfigError> {
    let layout = Layout::for_config::<M>(&config)?;
    let backing = match config.share {
        Some(_) => Backing::Shared,
        None => Backing::Private,
    };
    let bell = Bell::new(backing, layout.control.generation).map_err(ConfigError::Share)?;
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
    let bell = Bell::new(Backing::Private, layout.control.generation).expect("a private bell");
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
            slots: (0..ports)
                .map(|_| CachePadded::new(PortSlot::default()))
                .collect(),
            stats: CachePadded::new(PumpCells::default()),
            id: JOURNALS.fetch_add(1, Relaxed),
            meta: PhantomData,
        }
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
