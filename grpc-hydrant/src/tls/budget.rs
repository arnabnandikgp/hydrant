use super::crypto_info::Cipher;

const PAGE_SHIFT: u32 = 12;
const RECORDS_LEFT_OPEN_PER_WRITE: u64 = 2;
const DRAIN_HEADROOM_SHIFT: u32 = 2;

#[derive(Debug, PartialEq, Eq)]
pub enum Counted {
    Within,
    Retiring,
    Exhausted,
}

pub struct RecordBudget {
    estimate: u64,
    threshold: u64,
    limit: u64,
}

impl RecordBudget {
    pub fn new(cipher: Cipher, aes_gcm_limit: u64) -> Self {
        let limit = match cipher {
            Cipher::Aes128Gcm | Cipher::Aes256Gcm => aes_gcm_limit,
            Cipher::Chacha20Poly1305 => u64::MAX,
        };
        Self {
            estimate: 0,
            threshold: limit - (limit >> DRAIN_HEADROOM_SHIFT),
            limit,
        }
    }

    pub fn needs_count(&self) -> bool {
        self.estimate >= self.threshold
    }

    pub fn wrote(&mut self, bytes: usize, slices: usize) {
        self.estimate += ((bytes >> PAGE_SHIFT) + slices) as u64 + RECORDS_LEFT_OPEN_PER_WRITE;
    }

    pub fn counted(&mut self, sent: u64) -> Counted {
        self.estimate = sent;
        if sent >= self.limit {
            return Counted::Exhausted;
        }
        if sent < self.threshold {
            return Counted::Within;
        }
        self.threshold = self.limit;
        Counted::Retiring
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TINY: u64 = 12;
    const RETIRING: u64 = 9;
    const FULL_RECORD: usize = 16 << 10;
    const FOUR_FULL_AND_ONE_LEFT_OPEN: u64 = 5;
    const SIXTY_FOUR_SLICES_CUT_IN_PAIRS_AND_ONE_LEFT_OPEN: u64 = 33;

    #[test]
    fn a_write_counts_at_least_every_record_the_kernel_can_cut_from_it() {
        let mut budget = RecordBudget::new(Cipher::Aes128Gcm, u64::MAX);
        budget.wrote(4 * FULL_RECORD, 1);
        assert!(budget.estimate >= FOUR_FULL_AND_ONE_LEFT_OPEN);

        let mut tiny_slices = RecordBudget::new(Cipher::Aes128Gcm, u64::MAX);
        tiny_slices.wrote(64 * 9, 64);
        assert!(tiny_slices.estimate >= SIXTY_FOUR_SLICES_CUT_IN_PAIRS_AND_ONE_LEFT_OPEN);
    }

    #[test]
    fn an_aes_gcm_connection_retires_once_at_three_quarters_and_is_exhausted_at_the_limit() {
        let mut budget = RecordBudget::new(Cipher::Aes256Gcm, TINY);
        budget.wrote(0, 1);
        budget.wrote(0, 1);
        assert!(!budget.needs_count());

        budget.wrote(0, 4);
        assert!(budget.needs_count());
        assert_eq!(budget.counted(RETIRING - 1), Counted::Within);
        assert!(!budget.needs_count());

        budget.wrote(0, 1);
        assert!(budget.needs_count());
        assert_eq!(budget.counted(RETIRING), Counted::Retiring);
        assert!(!budget.needs_count());

        assert_eq!(budget.counted(TINY - 1), Counted::Within);
        assert_eq!(budget.counted(TINY), Counted::Exhausted);
    }

    #[test]
    fn chacha20_connections_are_never_counted() {
        let mut budget = RecordBudget::new(Cipher::Chacha20Poly1305, TINY);
        budget.wrote(1 << 40, 1 << 20);

        assert!(!budget.needs_count());
    }
}
