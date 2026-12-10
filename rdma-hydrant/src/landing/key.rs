use std::hash::{BuildHasher, RandomState};

const MARK: u64 = 1 << 63;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Key(u64);

impl Key {
    pub fn random() -> Self {
        Self(random_word() | MARK)
    }

    pub fn from_bits(bits: u64) -> Option<Self> {
        (bits & MARK != 0).then_some(Self(bits))
    }

    pub fn bits(self) -> u64 {
        self.0
    }

    pub(super) fn seal(self, seq: u64) -> u64 {
        seq ^ self.0
    }
}

pub(crate) fn random_word() -> u64 {
    RandomState::new().hash_one(MARK)
}
