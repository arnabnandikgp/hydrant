use {
    super::{Draining, Writer},
    crate::journal::record::Meta,
    std::{sync::atomic::Ordering::Release, thread},
};

impl<M: Meta> Writer<M> {
    pub(super) fn held(&self) -> usize {
        (self.older.len() + 1) * self.journal.layout.segment_bytes
            + self.large_live
            + self.large_draining
            + self.large.held_bytes()
    }

    pub(super) fn over_budget(&self, incoming: usize) -> bool {
        self.held() + incoming > self.journal.layout.live_bytes_limit()
    }

    pub(super) fn make_room(&mut self, incoming: usize) {
        while self.over_budget(incoming) && self.shed_one() {}
    }

    fn shed_one(&mut self) -> bool {
        if self.large.release_largest() {
            return true;
        }
        if self.older.is_empty() {
            return false;
        }
        self.evict_oldest();
        true
    }

    fn evict_oldest(&mut self) {
        let old = self.older.pop_front().expect("a sealed segment");
        self.raise_complete_from(old.last_horizon + 1);
        let layout = &self.journal.layout;
        self.journal
            .control
            .tail
            .store((old.number + 1) << layout.shift, Release);
        layout.heads[old.slot()].evict();
        self.large_live -= old.large;
        self.large_draining += old.large;
        self.draining.push(Draining {
            slot: old.slot,
            last_large: old.last_large,
            large: old.large,
        });
        self.reap();
    }

    pub(super) fn reap(&mut self) {
        let pool = &self.journal.layout.pool;
        let mut index = 0;
        while index < self.draining.len() {
            let slot = self.draining[index].slot as usize;
            if !pool[slot].is_unpinned() || self.drafts[slot].open > 0 {
                index += 1;
                continue;
            }
            let reaped = self.draining.swap_remove(index);
            let returns = &self.journal.layout.returns;
            // SAFETY: `number == EVICTED` was stored SeqCst, `readers == 0` was then loaded SeqCst, and the segment has no open drafts
            unsafe { pool[slot].release_chain::<M>(reaped.last_large, returns) };
            self.journal.layout.heads[slot].reset();
            self.large_draining -= reaped.large;
            self.free.push(slot);
        }
    }

    pub(super) fn take_free(&mut self) -> usize {
        loop {
            self.reap();
            if let Some(slot) = self.free.pop() {
                return slot;
            }
            if !self.abandon_stale_drafts() {
                thread::yield_now();
            }
        }
    }

    fn abandon_stale_drafts(&mut self) -> bool {
        let pool = &self.journal.layout.pool;
        let stale = self
            .draining
            .iter()
            .map(|draining| draining.slot as usize)
            .find(|slot| pool[*slot].is_unpinned() && self.drafts[*slot].open > 0);
        let Some(slot) = stale else { return false };
        self.drafts[slot].epoch += 1;
        self.drafts[slot].open = 0;
        true
    }

    pub(super) fn retained(&self) -> usize {
        let segments = self.older.len() + self.open.iter().len() + self.draining.len();
        segments * self.journal.layout.segment_bytes
            + self.large_live
            + self.large_draining
            + self.large.held_bytes()
    }
}
