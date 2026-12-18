use {
    super::{Journal, PORTS_PER_WORD, WAKE_FANOUT, stats::PortCells},
    atomic_waker::AtomicWaker,
    std::sync::atomic::{
        AtomicU64,
        Ordering::{Acquire, Relaxed, Release},
    },
};

// a live relay word never holds its own port bit, so all ones cannot be a member set
pub(super) const DEAD: u64 = u64::MAX;

#[derive(Default)]
pub(crate) struct PortSlot {
    pub(super) waker: AtomicWaker,
    pub(super) relay: AtomicU64,
    pub(super) stats: PortCells,
}

fn take_lowest(bits: u64, count: usize) -> u64 {
    let mut rest = bits;
    let mut taken = 0;
    for _ in 0..count {
        let bit = rest.isolate_lowest_one();
        taken |= bit;
        rest &= !bit;
    }
    taken
}

impl<M> Journal<M> {
    #[inline]
    pub(super) fn any_parked(&self) -> bool {
        self.parked.iter().any(|word| word.load(Relaxed) != 0)
    }

    /// Wakes the parked ports, and says whether one was parked.
    pub(super) fn wake_parked(&self) -> bool {
        let mut any = false;
        for (word, parked) in self.parked.iter().enumerate() {
            if parked.load(Relaxed) != 0 {
                self.wake_set(word, parked.swap(0, Acquire));
                any = true;
            }
        }
        any
    }

    pub(super) fn wake_all(&self) {
        self.slots.iter().for_each(|slot| slot.waker.wake());
    }

    pub(super) fn relay(&self, port: usize) {
        let slot = &self.slots[port];
        if slot.relay.load(Acquire) != 0 {
            self.wake_set(port / PORTS_PER_WORD, slot.relay.swap(0, Acquire));
        }
    }

    pub(super) fn retire(&self, port: usize) {
        let members = self.slots[port].relay.swap(DEAD, Acquire);
        if members != 0 {
            self.wake_set(port / PORTS_PER_WORD, members);
        }
    }

    fn wake_set(&self, word: usize, bits: u64) {
        let count = bits.count_ones() as usize;
        if count <= WAKE_FANOUT {
            self.wake_each(word, bits);
            return;
        }
        let mut rest = bits;
        for group in 0..WAKE_FANOUT {
            let size = count / WAKE_FANOUT + usize::from(group < count % WAKE_FANOUT);
            let members = take_lowest(rest, size);
            rest &= !members;
            self.relay_to_leader(word, members);
        }
    }

    fn relay_to_leader(&self, word: usize, members: u64) {
        let leader = members.isolate_lowest_one();
        let slot = &self.slots[self.port_of(word, leader)];
        let rest = members & !leader;
        if rest != 0 && slot.relay.fetch_or(rest, Release) == DEAD {
            self.wake_set(word, rest);
            return;
        }
        slot.waker.wake();
    }

    fn wake_each(&self, word: usize, mut bits: u64) {
        while bits != 0 {
            let bit = bits.isolate_lowest_one();
            self.slots[self.port_of(word, bit)].waker.wake();
            bits &= !bit;
        }
    }

    fn port_of(&self, word: usize, bit: u64) -> usize {
        word * PORTS_PER_WORD + bit.trailing_zeros() as usize
    }
}

#[cfg(test)]
mod tests;
