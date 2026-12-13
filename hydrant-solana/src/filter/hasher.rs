use std::{
    collections::{HashMap, HashSet, hash_map::RandomState},
    hash::{BuildHasher, Hasher},
    sync::OnceLock,
};

const BLOCK: usize = 2 * size_of::<u64>();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Seed(u64, u64);

impl Seed {
    #[cfg(test)]
    pub const ZERO: Self = Self(0, 0);

    pub fn of_process() -> Self {
        static SEED: OnceLock<Seed> = OnceLock::new();
        *SEED.get_or_init(|| {
            let random = RandomState::new();
            Self(random.hash_one(0_u64), random.hash_one(1_u64))
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Keyed(Seed);

impl Keyed {
    #[cfg(test)]
    pub fn with_seed(seed: Seed) -> Self {
        Self(seed)
    }
}

impl Default for Keyed {
    fn default() -> Self {
        Self(Seed::of_process())
    }
}

impl BuildHasher for Keyed {
    type Hasher = Fold;

    fn build_hasher(&self) -> Fold {
        Fold {
            state: self.0.0,
            seed: self.0,
        }
    }
}

pub struct Fold {
    state: u64,
    seed: Seed,
}

impl Fold {
    fn absorb(&mut self, low: u64, high: u64) {
        self.state = folded_multiply(self.state ^ low ^ self.seed.0, high ^ self.seed.1);
    }
}

fn folded_multiply(left: u64, right: u64) -> u64 {
    let product = u128::from(left) * u128::from(right);
    (product as u64) ^ (product >> u64::BITS) as u64
}

fn word(bytes: &[u8]) -> u64 {
    let mut padded = [0; size_of::<u64>()];
    padded[..bytes.len()].copy_from_slice(bytes);
    u64::from_le_bytes(padded)
}

impl Hasher for Fold {
    fn finish(&self) -> u64 {
        self.state
    }

    fn write(&mut self, bytes: &[u8]) {
        for block in bytes.chunks(BLOCK) {
            let (low, high) = block.split_at(block.len().min(size_of::<u64>()));
            self.absorb(word(low), word(high));
        }
    }

    fn write_u8(&mut self, value: u8) {
        self.absorb(u64::from(value), 0);
    }

    fn write_u32(&mut self, value: u32) {
        self.absorb(u64::from(value), 0);
    }

    fn write_usize(&mut self, length: usize) {
        self.absorb(length as u64, 0);
    }
}

pub type KeyMap<K, V> = HashMap<K, V, Keyed>;
pub type KeySet<K> = HashSet<K, Keyed>;

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(key: &[u8]) -> u64 {
        Keyed::default().hash_one(key)
    }

    #[test]
    fn keys_that_differ_only_in_trailing_zero_bytes_hash_differently() {
        let hashes: HashSet<u64> = (0..=3 * BLOCK)
            .map(|length| hash(&vec![0; length]))
            .collect();
        assert_eq!(hashes.len(), 3 * BLOCK + 1);
        assert_ne!(hash(&[7]), hash(&[7, 0]));
        assert_ne!(
            hash(&[7; BLOCK]),
            hash(&[[7; BLOCK].as_slice(), &[0]].concat())
        );
    }

    #[test]
    fn equal_keys_hash_equally_under_one_seed() {
        assert_eq!(hash(&[1, 2, 3]), hash(&[1, 2, 3]));
    }
}
