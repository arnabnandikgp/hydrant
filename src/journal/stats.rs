use {
    super::record::Cause,
    std::sync::atomic::{AtomicU64, Ordering::Relaxed},
};

pub const CAUSES: usize = Cause::KINDS;

/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PumpStats {
    pub appended: u64,
    pub bytes: u64,
    pub lost_events: u64,
    pub gaps: [u64; CAUSES],
    pub sweeps: u64,
    pub cells: u64,
    pub rejected_cells: u64,
    pub retained: u64,
    pub horizon: u64,
}

/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PortStats {
    pub delivered: u64,
    pub overruns: u64,
    pub gaps: u64,
    pub lagged: u64,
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
    delivered: AtomicU64,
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
        self.delivered.store(stats.delivered, Relaxed);
        self.overruns.store(stats.overruns, Relaxed);
        self.gaps.store(stats.gaps, Relaxed);
        self.lagged.store(stats.lagged, Relaxed);
        self.evicted.store(stats.evicted, Relaxed);
    }

    pub(super) fn load(&self) -> PortStats {
        PortStats {
            delivered: self.delivered.load(Relaxed),
            overruns: self.overruns.load(Relaxed),
            gaps: self.gaps.load(Relaxed),
            lagged: self.lagged.load(Relaxed),
            evicted: self.evicted.load(Relaxed),
        }
    }
}
