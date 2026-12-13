use {
    super::{
        Follower,
        geometry::{HEAD_AT, TAIL_AT},
        transport::{Spare, Transport},
    },
    crate::journal::{Incomplete, Plain, SEQ_MASK},
};

const ATTEMPTS: usize = 64;
const HORIZON_BYTES: usize = size_of::<u64>();

impl<M: Plain, T: Transport> Follower<M, T> {
    /// Events with a position below the slot asked for may still follow, and the caller skips them.
    ///
    /// A follower whose journal could not be read stays gone: it refuses every seek, with no floor.
    pub fn seek(&mut self, position: u64) -> Result<(), Incomplete> {
        if self.lost() || self.complete_from().is_none() || self.head() == 0 {
            return Err(Incomplete {
                complete_from: None,
            });
        }
        let next = self.settle(position).ok_or_else(|| self.incomplete())?;
        match self.complete_from() {
            Some(floor) if Incomplete::refuses(floor, position) => Err(self.incomplete()),
            _ => {
                self.cursor = next;
                Ok(())
            }
        }
    }

    fn incomplete(&self) -> Incomplete {
        Incomplete {
            complete_from: self.complete_from(),
        }
    }

    fn settle(&mut self, position: u64) -> Option<u64> {
        for _ in 0..ATTEMPTS {
            if let Some(next) = self.first_reaching(position) {
                return Some(next);
            }
            if self.lost() {
                break;
            }
        }
        None
    }

    fn first_reaching(&mut self, position: u64) -> Option<u64> {
        let head = self.word(HEAD_AT) & SEQ_MASK;
        let tail = self.word(TAIL_AT);
        let shift = self.geometry.shift;
        if tail >= head {
            // the writer stores a head at or above a tail before the tail, so a tail above the head is a head read before an eviction: both are read again
            return (tail == head).then_some(head);
        }
        let (tail_number, last_number) = (tail >> shift, (head - 1) >> shift);
        let number = self.last_starting_below(position, tail_number, last_number);
        let slot = self.slot_of(number)?;
        let count = match number == head >> shift {
            true => head & self.geometry.mask(),
            false => self.sealed(slot),
        };
        if count > self.geometry.capacity() || !self.holds(slot, number) {
            return None;
        }
        let index = self.first_horizon_reaching(slot, number, count, position)?;
        let starts_late = index == 0 && count > 0 && number != tail_number;
        if starts_late && self.horizon_at(slot, number, 0)? >= position {
            return None;
        }
        Some(match index {
            index if index < count => (number << shift) | index,
            _ if number < last_number => (number + 1) << shift,
            _ => head,
        })
    }

    fn last_starting_below(&self, position: u64, tail_number: u64, last_number: u64) -> u64 {
        let (mut low, mut high) = (tail_number, last_number);
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            if self.word(self.geometry.horizon_entry(mid)) < position {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        low
    }

    fn first_horizon_reaching(
        &mut self,
        slot: usize,
        number: u64,
        count: u64,
        position: u64,
    ) -> Option<u64> {
        let (mut low, mut high) = (0, count);
        while low < high {
            let mid = low + (high - low) / 2;
            if self.horizon_at(slot, number, mid)? >= position {
                high = mid;
            } else {
                low = mid + 1;
            }
        }
        Some(low)
    }

    fn horizon_at(&mut self, slot: usize, number: u64, index: u64) -> Option<u64> {
        let geometry = &self.geometry;
        let at = geometry.segment_at(slot) + index * geometry.record_bytes;
        let mut horizon = [0; HORIZON_BYTES];
        let mut spare = Spare::of_initialised(&mut horizon);
        if self.transport.copy(at, &mut spare).is_err() || !spare.is_full() {
            self.lose();
            return None;
        }
        std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
        self.holds(slot, number)
            .then(|| u64::from_le_bytes(horizon))
    }
}
