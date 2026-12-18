use {
    super::record::Cause,
    std::sync::atomic::{AtomicU64, Ordering::Relaxed},
};

pub const CAUSES: usize = Cause::KINDS;

/// The counters of a journal's writer, as of the end of its last sweep when read through an [`Observer`](super::Observer). Each but `retained` and `horizon` is a total since the journal was opened.
///
/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PumpStats {
    /// Events appended.
    pub appended: u64,
    /// Bytes of payload of those events, as stored.
    pub bytes: u64,
    /// Events the publishers lost, as far as they were counted: the sum over the `Dropped` and `MissedBeforeAttach` gaps. It saturates.
    pub lost_events: u64,
    /// Gap records appended, by [`Cause::index`].
    pub gaps: [u64; CAUSES],
    /// Sweeps the pump ended.
    pub sweeps: u64,
    /// Cells the source read from its ring, as it counted them last.
    pub cells: u64,
    /// Cells the ring refused from its publishers because it was full, as the source counted them last.
    pub rejected_cells: u64,
    /// Bytes the journal holds now: its segments in use, whole, and the buffers of large payloads.
    pub retained: u64,
    /// The highest position appended. A reconnect of the publisher sets it to the resume of its gap.
    pub horizon: u64,
}

/// The counters of what a shard (`hydrant::shard::Shard`) served from one port, which the shard publishes at every poll. A port that is read directly leaves them at 0.
///
/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PortStats {
    /// Events the shard read from the port and handed to its router, whether or not a session matched.
    pub routed: u64,
    /// Times the shard itself was lapped by the journal.
    pub overruns: u64,
    /// Gap records the shard read.
    pub gaps: u64,
    /// Sessions closed as lagged: a record queued for the session was evicted before the session pulled it.
    pub lagged: u64,
    /// Sessions evicted as stalled.
    pub evicted: u64,
}

#[derive(Default)]
pub(in crate::journal) struct PumpCells {
    appended: AtomicU64,
    bytes: AtomicU64,
    lost_events: AtomicU64,
    gaps: [AtomicU64; CAUSES],
    sweeps: AtomicU64,
    cells: AtomicU64,
    rejected_cells: AtomicU64,
    retained: AtomicU64,
    horizon: AtomicU64,
}

#[derive(Default)]
pub(in crate::journal) struct PortCells {
    routed: AtomicU64,
    overruns: AtomicU64,
    gaps: AtomicU64,
    lagged: AtomicU64,
    evicted: AtomicU64,
}

impl PumpCells {
    pub(super) fn store(&self, stats: &PumpStats) {
        self.appended.store(stats.appended, Relaxed);
        self.bytes.store(stats.bytes, Relaxed);
        self.lost_events.store(stats.lost_events, Relaxed);
        for (cell, gaps) in self.gaps.iter().zip(stats.gaps) {
            cell.store(gaps, Relaxed);
        }
        self.sweeps.store(stats.sweeps, Relaxed);
        self.cells.store(stats.cells, Relaxed);
        self.rejected_cells.store(stats.rejected_cells, Relaxed);
        self.retained.store(stats.retained, Relaxed);
        self.horizon.store(stats.horizon, Relaxed);
    }

    /// Stores the counters every sweep moves. The others are stored by `store`, which the writer calls after a sweep that moved one of them.
    #[inline(always)]
    pub(super) fn store_swept(&self, stats: &PumpStats) {
        self.appended.store(stats.appended, Relaxed);
        self.bytes.store(stats.bytes, Relaxed);
        self.sweeps.store(stats.sweeps, Relaxed);
        self.retained.store(stats.retained, Relaxed);
        self.horizon.store(stats.horizon, Relaxed);
    }

    pub(super) fn load(&self) -> PumpStats {
        PumpStats {
            appended: self.appended.load(Relaxed),
            bytes: self.bytes.load(Relaxed),
            lost_events: self.lost_events.load(Relaxed),
            gaps: self.gaps.each_ref().map(|cell| cell.load(Relaxed)),
            sweeps: self.sweeps.load(Relaxed),
            cells: self.cells.load(Relaxed),
            rejected_cells: self.rejected_cells.load(Relaxed),
            retained: self.retained.load(Relaxed),
            horizon: self.horizon.load(Relaxed),
        }
    }
}

impl PortCells {
    #[cfg(feature = "tokio")]
    pub(super) fn store(&self, stats: PortStats) {
        self.routed.store(stats.routed, Relaxed);
        self.overruns.store(stats.overruns, Relaxed);
        self.gaps.store(stats.gaps, Relaxed);
        self.lagged.store(stats.lagged, Relaxed);
        self.evicted.store(stats.evicted, Relaxed);
    }

    pub(super) fn load(&self) -> PortStats {
        PortStats {
            routed: self.routed.load(Relaxed),
            overruns: self.overruns.load(Relaxed),
            gaps: self.gaps.load(Relaxed),
            lagged: self.lagged.load(Relaxed),
            evicted: self.evicted.load(Relaxed),
        }
    }
}
