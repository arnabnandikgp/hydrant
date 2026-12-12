use std::hash::{BuildHasher, RandomState};

const MARK: u64 = 1 << 63;
const LOW: u64 = MARK - 1;
const STRIDE: u64 = 0x9E37_79B9_7F4A_7C15;
const MIXERS: [u64; 2] = [0xBF58_476D_1CE4_E5B9, 0x94D0_49BB_1331_11EB];
const SHIFTS: [u32; 3] = [30, 27, 31];

/// The 64-bit key of one exporter's stream, drawn when the exporter starts to serve and given to each reader in the handshake.
///
/// The two seals of every frame and its checksum are derived from the key and the frame's sequence, so a reader takes bytes in its ring for a frame only when they were written under its stream's key, for the sequence it expects next. The key keeps frames apart and tells a whole frame from a half-landed one. It does not authenticate them: a seal can be undone to the key by whoever knows the frame's sequence, and the key then gives seals and checksums.
///
/// The top bit of a key is always set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Key(u64);

impl Key {
    /// A fresh key from the standard library's `RandomState`, which the operating system seeds. It is not drawn from a cryptographic generator.
    pub fn random() -> Self {
        Self(random_word() | MARK)
    }

    /// The key with these bits, or `None` when the top bit is clear, which it is in no key.
    pub fn from_bits(bits: u64) -> Option<Self> {
        (bits & MARK != 0).then_some(Self(bits))
    }

    /// The key as a word, with its top bit set.
    pub fn bits(self) -> u64 {
        self.0
    }

    /// The word that seals both ends of frame `seq`: the mark over a mix of the key and the sequence.
    ///
    /// Every step is one-to-one on the 63 bits under the mark, so under one key two sequences below `1 << 63` never share a seal. The mark is always set, so a word the reader cleared to zero is never a seal. The mix keeps the key itself off the wire but is no secret: whoever sees one seal and knows its sequence can undo it.
    pub(super) fn seal(self, seq: u64) -> u64 {
        let mut word = seq.wrapping_mul(STRIDE).wrapping_add(self.0) & LOW;
        word ^= word >> SHIFTS[0];
        word = word.wrapping_mul(MIXERS[0]) & LOW;
        word ^= word >> SHIFTS[1];
        word = word.wrapping_mul(MIXERS[1]) & LOW;
        word ^= word >> SHIFTS[2];
        word | MARK
    }
}

pub(crate) fn random_word() -> u64 {
    RandomState::new().hash_one(MARK)
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEYS: [u64; 4] = [MARK | MIXERS[0], u64::MAX, MARK | 1, MARK | STRIDE];
    const SEQS: [u64; 8] = [0, 1, 2, 63, 64, 1 << 32, LOW - 1, LOW];
    const RUN: u64 = if cfg!(miri) { 1 << 7 } else { 1 << 12 };
    const NEWTON_STEPS: usize = 6;

    fn inverse(odd: u64) -> u64 {
        (0..NEWTON_STEPS).fold(odd, |inverse, _| {
            inverse.wrapping_mul(2u64.wrapping_sub(odd.wrapping_mul(inverse)))
        })
    }

    fn unshifted(word: u64, shift: u32) -> u64 {
        let once = word ^ (word >> shift);
        once ^ (once >> (2 * shift))
    }

    fn unsealed(key: Key, seal: u64) -> u64 {
        let mut word = unshifted(seal & LOW, SHIFTS[2]);
        word = word.wrapping_mul(inverse(MIXERS[1])) & LOW;
        word = unshifted(word, SHIFTS[1]);
        word = word.wrapping_mul(inverse(MIXERS[0])) & LOW;
        word = unshifted(word, SHIFTS[0]);
        word.wrapping_sub(key.bits()).wrapping_mul(inverse(STRIDE)) & LOW
    }

    fn sequences() -> impl Iterator<Item = u64> {
        SEQS.into_iter()
            .chain(0..RUN)
            .chain((0..RUN).map(|step| step.wrapping_mul(STRIDE) & LOW))
    }

    #[test]
    fn every_seal_carries_the_mark_and_is_undone_to_the_one_sequence_it_sealed() {
        for key in KEYS.map(|bits| Key::from_bits(bits).unwrap()) {
            for seq in sequences() {
                let seal = key.seal(seq);

                assert_ne!(seal & MARK, 0, "key {key:?} seq {seq}");
                assert_eq!(unsealed(key, seal), seq, "key {key:?} seq {seq}");
            }
        }
    }

    #[test]
    fn no_seal_is_the_key_or_the_key_with_its_sequence_folded_in() {
        for key in KEYS.map(|bits| Key::from_bits(bits).unwrap()) {
            for seq in sequences() {
                assert_ne!(key.seal(seq), key.bits() ^ seq, "key {key:?} seq {seq}");
            }
            assert_ne!(key.seal(0), key.bits());
        }
    }

    #[test]
    fn neighbouring_sequences_differ_in_about_half_the_bits_of_their_seals() {
        let key = Key::from_bits(KEYS[3]).unwrap();
        let flipped: u32 = (0..RUN)
            .map(|seq| (key.seal(seq) ^ key.seal(seq + 1)).count_ones())
            .sum();
        let mean = f64::from(flipped) / RUN as f64;

        assert!((28.0..35.0).contains(&mean), "{mean}");
    }
}
