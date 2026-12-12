use {
    super::{CLOSED, Ended, Journal, PortStats, PumpStats, SEQ_MASK},
    std::sync::{Arc, atomic::Ordering::Acquire},
};

/// A view of a journal's counters, for metrics. It reads atomics the writer and the shards store, so two calls are not one snapshot.
pub struct Observer<M> {
    pub(super) journal: Arc<Journal<M>>,
}

impl<M> Clone for Observer<M> {
    fn clone(&self) -> Self {
        Self {
            journal: Arc::clone(&self.journal),
        }
    }
}

impl<M> Observer<M> {
    /// One past the sequence of the last record published to readers.
    pub fn head(&self) -> u64 {
        self.journal.control.head.load(Acquire) & SEQ_MASK
    }

    /// The sequence of the oldest record the journal keeps.
    pub fn tail(&self) -> u64 {
        self.journal.control.tail.load(Acquire)
    }

    /// The replay floor: the lowest position a replay is complete from, `None` until the first event or the first loss sets one, and [`NO_COMPLETE_REPLAY`](super::NO_COMPLETE_REPLAY) when no replay is.
    pub fn complete_from(&self) -> Option<u64> {
        self.journal.control.complete_from()
    }

    /// How the journal ended, or `None` while its writer is open.
    pub fn ended(&self) -> Option<Ended> {
        let closed = self.journal.control.head.load(Acquire) & CLOSED != 0;
        closed.then(|| self.journal.control.ended())
    }

    /// The highest position appended, as of the end of the last sweep.
    pub fn horizon(&self) -> u64 {
        self.pump().horizon
    }

    /// Bytes the journal holds, as of the end of the last sweep: its segments in use, whole, and the buffers of large payloads.
    pub fn retained_bytes(&self) -> usize {
        self.pump().retained as usize
    }

    /// The sequences between the tail and the head, which is at least the number of records kept: a segment closed early leaves sequences unused.
    ///
    /// The head is loaded before the tail, so an eviction between the two leaves a tail above it: nothing the head covers is retained then.
    pub fn retained_records(&self) -> u64 {
        self.head().saturating_sub(self.tail())
    }

    /// The writer's counters, as of the end of the last sweep.
    pub fn pump(&self) -> PumpStats {
        self.journal.stats.load()
    }

    /// The counters a shard published for the port of this index, or `None` for an index the journal has no port at.
    pub fn port(&self, index: usize) -> Option<PortStats> {
        self.journal.slots.get(index).map(|slot| slot.stats.load())
    }

    /// Sessions closed as lagged, over every port.
    pub fn lagged_closes(&self) -> u64 {
        self.journal
            .slots
            .iter()
            .map(|slot| slot.stats.load().lagged)
            .sum()
    }

    /// Sessions evicted as stalled, over every port.
    pub fn evicted_closes(&self) -> u64 {
        self.journal
            .slots
            .iter()
            .map(|slot| slot.stats.load().evicted)
            .sum()
    }
}
