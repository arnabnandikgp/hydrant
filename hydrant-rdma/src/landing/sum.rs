//! The checksum that tells a frame whose every byte has landed from one with a write still on its way.

use {
    super::{
        Key,
        frame::{LINE, WORD},
    },
    std::{array, hint::black_box},
};

pub(super) const WORDS: usize = LINE / WORD;
pub(super) const SUM_WORD: usize = WORDS - 2;
const LANES: usize = WORDS / 2;
const STRIDE: u64 = 0x9E37_79B9_7F4A_7C15;
const MIXERS: [u64; 2] = [0xBF58_476D_1CE4_E5B9, 0x94D0_49BB_1331_11EB];
const SHIFTS: [u32; 3] = [30, 27, 31];

/// What a key makes every sum of its stream start from and mask with.
///
/// Both halves come from the key, so an event's author, who does not hold it, cannot choose bytes that zero a product and hide the word beside them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Seed {
    starts: [u64; LANES],
    masks: [u64; LANES],
}

impl Seed {
    pub(super) fn of(key: Key) -> Self {
        let mut state = key.bits();
        let mut next = || {
            state = state.wrapping_add(STRIDE);
            mixed(state)
        };
        Self {
            starts: array::from_fn(|_| next()),
            masks: array::from_fn(|_| next()),
        }
    }

    pub(super) fn sum(&self) -> Sum {
        Sum {
            lanes: self.starts,
            masks: self.masks,
            lines: 0,
        }
    }

    /// The sum of a whole frame held in plain memory.
    pub(super) fn sum_of(&self, frame: &[u8]) -> u64 {
        let (lines, _) = frame.as_chunks::<LINE>();
        let Some((last, earlier)) = lines.split_last() else {
            return 0;
        };
        let mut sum = self.sum();
        earlier.iter().for_each(|line| sum.line(words(line)));
        sum.close(words(last))
    }
}

/// A running 64-bit sum over the lines of one frame, four lanes wide so a long frame costs one multiply for every 16 bytes with four of them in flight.
///
/// It is a check against stale bytes, not a proof of origin: a frame whose middle has not landed still holds what the ring held before, and the sum of that differs from the one the exporter stored except once in about `2^64` tries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Sum {
    lanes: [u64; LANES],
    masks: [u64; LANES],
    lines: u64,
}

impl Sum {
    pub(super) fn line(&mut self, words: [u64; WORDS]) {
        for (lane, pair) in words.as_chunks::<2>().0.iter().enumerate() {
            self.lanes[lane] = folded(pair[0] ^ self.masks[lane], pair[1] ^ self.lanes[lane]);
        }
        self.lines += 1;
    }

    /// Sums whole lines held in plain memory, in order, as `line` does one at a time.
    ///
    /// Each lane is handed back through `black_box`. Without it the compiler sees four sums stored side by side and keeps them in vector registers through the loop, so every multiply waits for its lane to cross to a general register and back: the loop then takes four times as long for the same sum.
    pub(super) fn lines(&mut self, lines: &[[u8; LINE]]) {
        let mut sum = *self;
        lines.iter().for_each(|line| sum.line(words(line)));
        *self = Self {
            lanes: sum.lanes.map(black_box),
            ..sum
        };
    }

    /// Closes the sum over the frame's last line, whose word for the sum itself counts as zero.
    pub(super) fn close(mut self, mut last: [u64; WORDS]) -> u64 {
        last[SUM_WORD] = 0;
        self.line(last);
        let [first, second, third, fourth] = self.lanes;
        let low = folded(first ^ self.masks[1], second ^ self.masks[0]);
        let high = folded(third ^ self.masks[3], fourth ^ self.masks[2]);
        folded(low ^ self.lines, high ^ self.masks[0])
    }
}

pub(super) fn words(line: &[u8; LINE]) -> [u64; WORDS] {
    let (words, _) = line.as_chunks::<WORD>();
    array::from_fn(|word| u64::from_le_bytes(words[word]))
}

fn folded(left: u64, right: u64) -> u64 {
    let wide = u128::from(left) * u128::from(right);
    wide as u64 ^ (wide >> u64::BITS) as u64
}

fn mixed(mut word: u64) -> u64 {
    word ^= word >> SHIFTS[0];
    word = word.wrapping_mul(MIXERS[0]);
    word ^= word >> SHIFTS[1];
    word = word.wrapping_mul(MIXERS[1]);
    word ^ (word >> SHIFTS[2])
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: u64 = 0x8123_4567_89AB_CDEF;
    const OTHER_KEY: u64 = KEY ^ 1;
    const LINES: [usize; 5] = [1, 2, 3, 8, 33];
    const BITS: usize = u8::BITS as usize;
    const DRAWN_LENGTHS: u64 = if cfg!(miri) { 4 } else { 64 };
    const LONGEST_DRAWN: usize = 300;
    const SUM_AT: usize = LINE - 2 * WORD;
    /// Miri flips every 251st bit.
    const BIT_STEP: usize = if cfg!(miri) { 251 } else { 1 };
    const PINNED: [(usize, u64); 3] = [
        (1, 0x43B9_1D7A_B9A2_3D9E),
        (2, 0xB309_52BC_3270_C44E),
        (33, 0xB6BD_260C_2FD5_D8B1),
    ];

    fn seed(bits: u64) -> Seed {
        Seed::of(Key::from_bits(bits).unwrap())
    }

    fn frame(lines: usize) -> Vec<u8> {
        let mut state = lines as u64;
        (0..lines * LINE)
            .map(|_| {
                state = state.wrapping_add(STRIDE);
                mixed(state) as u8
            })
            .collect()
    }

    #[test]
    fn a_frame_of_any_length_fed_line_by_line_sums_to_what_it_sums_to_whole() {
        let seed = seed(KEY);
        let drawn = (1..=DRAWN_LENGTHS).map(|draw| 1 + mixed(draw) as usize % LONGEST_DRAWN);
        for lines in LINES.into_iter().chain(drawn) {
            let frame = frame(lines);
            let (all, _) = frame.as_chunks::<LINE>();
            let (last, earlier) = all.split_last().unwrap();
            let mut sum = seed.sum();
            earlier.iter().for_each(|line| sum.line(words(line)));

            assert_eq!(sum.close(words(last)), seed.sum_of(&frame), "{lines}");
        }
    }

    #[test]
    fn lines_fed_in_runs_of_any_length_sum_to_what_they_sum_to_whole() {
        let seed = seed(KEY);
        let drawn = (1..=DRAWN_LENGTHS).map(|draw| 1 + mixed(draw) as usize % LONGEST_DRAWN);
        for lines in LINES.into_iter().chain(drawn) {
            let frame = frame(lines);
            let (all, _) = frame.as_chunks::<LINE>();
            let (last, mut earlier) = all.split_last().unwrap();
            let mut sum = seed.sum();
            let mut draw = lines as u64;
            while !earlier.is_empty() {
                draw = mixed(draw);
                let (run, rest) = earlier.split_at(draw as usize % (earlier.len() + 1));
                sum.lines(run);
                earlier = rest;
            }

            assert_eq!(sum.close(words(last)), seed.sum_of(&frame), "{lines}");
        }
    }

    #[test]
    fn any_single_bit_changed_outside_the_sum_word_changes_the_sum() {
        let seed = seed(KEY);
        for lines in LINES {
            let mut frame = frame(lines);
            let whole = seed.sum_of(&frame);
            let sum_word = frame.len() - LINE + SUM_AT..frame.len() - WORD;
            for bit in (0..frame.len() * BITS).step_by(BIT_STEP) {
                frame[bit / BITS] ^= 1 << (bit % BITS);
                let changed = seed.sum_of(&frame) != whole;
                frame[bit / BITS] ^= 1 << (bit % BITS);

                assert_eq!(changed, !sum_word.contains(&(bit / BITS)), "{lines}: {bit}");
            }
        }
    }

    #[test]
    fn a_line_left_as_it_was_zeroed_or_swapped_with_another_changes_the_sum() {
        let seed = seed(KEY);
        let (fresh, stale) = (frame(LINES[3]), frame(LINES[3] + 1));
        let whole = seed.sum_of(&fresh);
        for line in 0..LINES[3] {
            let at = line * LINE..(line + 1) * LINE;
            let mut left = fresh.clone();
            left[at.clone()].copy_from_slice(&stale[at.clone()]);
            let mut zeroed = fresh.clone();
            zeroed[at.clone()].fill(0);
            let mut swapped = fresh.clone();
            let other = (line + 1) % LINES[3] * LINE;
            swapped.copy_within(other..other + LINE, at.start);
            swapped[other..][..LINE].copy_from_slice(&fresh[at]);

            assert_ne!(seed.sum_of(&left), whole, "{line}");
            assert_ne!(seed.sum_of(&zeroed), whole, "{line}");
            assert_ne!(seed.sum_of(&swapped), whole, "{line}");
        }
    }

    #[test]
    fn swapping_any_two_lines_changes_the_sum() {
        let seed = seed(KEY);
        let fresh = frame(LINES[3]);
        let whole = seed.sum_of(&fresh);
        for (one, other) in (0..LINES[3]).flat_map(|one| (0..one).map(move |other| (one, other))) {
            let mut swapped = fresh.clone();
            let (low, high) = swapped.split_at_mut(one * LINE);
            low[other * LINE..][..LINE].swap_with_slice(&mut high[..LINE]);

            assert_ne!(seed.sum_of(&swapped), whole, "{one} and {other}");
        }
    }

    #[test]
    fn zero_lines_added_to_a_frame_or_to_nothing_but_zeroes_change_the_sum() {
        let seed = seed(KEY);
        for lines in LINES {
            let mut padded = frame(lines);
            padded.resize((lines + 1) * LINE, 0);
            let zeroes = vec![0; (lines + 1) * LINE];

            assert_ne!(
                seed.sum_of(&padded),
                seed.sum_of(&padded[..lines * LINE]),
                "{lines}"
            );
            assert_ne!(
                seed.sum_of(&zeroes),
                seed.sum_of(&zeroes[..lines * LINE]),
                "{lines}"
            );
        }
    }

    #[test]
    fn a_frame_cut_short_or_summed_under_another_key_sums_differently() {
        let frame = frame(LINES[4]);
        let sums: Vec<u64> = (1..=LINES[4])
            .map(|lines| seed(KEY).sum_of(&frame[..lines * LINE]))
            .collect();
        let mut distinct = sums.clone();
        distinct.sort_unstable();
        distinct.dedup();

        assert_eq!(distinct.len(), sums.len());
        assert_ne!(seed(OTHER_KEY).sum_of(&frame), seed(KEY).sum_of(&frame));
    }

    #[test]
    fn the_sum_of_a_fixed_frame_under_a_fixed_key_is_the_one_both_ends_of_the_wire_were_built_with()
    {
        let sums = PINNED.map(|(lines, _)| (lines, seed(KEY).sum_of(&frame(lines))));

        assert_eq!(sums, PINNED);
    }
}
