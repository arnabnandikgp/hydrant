use {
    super::{CLOSED, Ended, Journal, PortStats, PumpStats, SEQ_MASK},
    std::sync::{Arc, atomic::Ordering::Acquire},
};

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
    pub fn head(&self) -> u64 {
        self.journal.control.head.load(Acquire) & SEQ_MASK
    }

    pub fn tail(&self) -> u64 {
        self.journal.control.tail.load(Acquire)
    }

    pub fn complete_from(&self) -> Option<u64> {
        self.journal.control.complete_from()
    }

    pub fn ended(&self) -> Option<Ended> {
        let closed = self.journal.control.head.load(Acquire) & CLOSED != 0;
        closed.then(|| self.journal.control.ended())
    }

    pub fn horizon(&self) -> u64 {
        self.pump().horizon
    }

    pub fn retained_bytes(&self) -> usize {
        self.pump().retained as usize
    }

    /// The head is loaded before the tail, so an eviction between the two leaves a tail above it: nothing the head covers is retained then.
    pub fn retained_records(&self) -> u64 {
        self.head().saturating_sub(self.tail())
    }

    pub fn pump(&self) -> PumpStats {
        self.journal.stats.load()
    }

    pub fn port(&self, index: usize) -> Option<PortStats> {
        self.journal.slots.get(index).map(|slot| slot.stats.load())
    }

    pub fn lagged_closes(&self) -> u64 {
        self.journal
            .slots
            .iter()
            .map(|slot| slot.stats.load().lagged)
            .sum()
    }

    pub fn evicted_closes(&self) -> u64 {
        self.journal
            .slots
            .iter()
            .map(|slot| slot.stats.load().evicted)
            .sum()
    }
}
