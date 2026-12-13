use std::hint;

pub(crate) const DIGEST: usize = 32;
const BLOCK: usize = 64;
const WORD: usize = size_of::<u32>();
const STATE: usize = 8;
const SCHEDULE: usize = 64;
const LENGTH: usize = size_of::<u64>();
const BITS_PER_BYTE: u64 = u8::BITS as u64;
const END_OF_MESSAGE: u8 = 0x80;
const INNER_PAD: u8 = 0x36;
const OUTER_PAD: u8 = 0x5c;
const BIG_SIGMA_0: [u32; 3] = [2, 13, 22];
const BIG_SIGMA_1: [u32; 3] = [6, 11, 25];
const SMALL_SIGMA_0: [u32; 3] = [7, 18, 3];
const SMALL_SIGMA_1: [u32; 3] = [17, 19, 10];
const SCHEDULE_TAPS: [usize; 4] = [2, 7, 15, 16];
const INITIAL: [u32; STATE] = [
    0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
];
const ROUND_CONSTANTS: [u32; SCHEDULE] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

pub(crate) type Digest = [u8; DIGEST];

struct Sha256 {
    state: [u32; STATE],
    block: [u8; BLOCK],
    filled: usize,
    length: u64,
}

impl Sha256 {
    fn new() -> Self {
        Self {
            state: INITIAL,
            block: [0; BLOCK],
            filled: 0,
            length: 0,
        }
    }

    fn update(&mut self, mut bytes: &[u8]) {
        self.length = self.length.wrapping_add(bytes.len() as u64);
        while !bytes.is_empty() {
            let taken = (BLOCK - self.filled).min(bytes.len());
            self.block[self.filled..][..taken].copy_from_slice(&bytes[..taken]);
            self.filled += taken;
            bytes = &bytes[taken..];
            if self.filled == BLOCK {
                compress(&mut self.state, &self.block);
                self.filled = 0;
            }
        }
    }

    fn finish(mut self) -> Digest {
        let bits = self.length.wrapping_mul(BITS_PER_BYTE);
        self.update(&[END_OF_MESSAGE]);
        while self.filled != BLOCK - LENGTH {
            self.update(&[0]);
        }
        self.update(&bits.to_be_bytes());
        let mut digest = [0; DIGEST];
        let (words, _) = digest.as_chunks_mut::<WORD>();
        for (bytes, word) in words.iter_mut().zip(self.state) {
            *bytes = word.to_be_bytes();
        }
        digest
    }
}

fn compress(state: &mut [u32; STATE], block: &[u8; BLOCK]) {
    let mut schedule = [0; SCHEDULE];
    let (words, _) = block.as_chunks::<WORD>();
    for (word, bytes) in schedule.iter_mut().zip(words) {
        *word = u32::from_be_bytes(*bytes);
    }
    let [near, middle, far, farthest] = SCHEDULE_TAPS;
    for at in words.len()..SCHEDULE {
        schedule[at] = small_sigma(schedule[at - near], SMALL_SIGMA_1)
            .wrapping_add(schedule[at - middle])
            .wrapping_add(small_sigma(schedule[at - far], SMALL_SIGMA_0))
            .wrapping_add(schedule[at - farthest]);
    }
    let mut working = *state;
    for (constant, word) in ROUND_CONSTANTS.into_iter().zip(schedule) {
        working = round(working, constant.wrapping_add(word));
    }
    for (kept, worked) in state.iter_mut().zip(working) {
        *kept = kept.wrapping_add(worked);
    }
}

fn round([a, b, c, d, e, f, g, h]: [u32; STATE], constant_and_word: u32) -> [u32; STATE] {
    let choice = (e & f) ^ (!e & g);
    let majority = (a & b) ^ (a & c) ^ (b & c);
    let first = h
        .wrapping_add(big_sigma(e, BIG_SIGMA_1))
        .wrapping_add(choice)
        .wrapping_add(constant_and_word);
    let second = big_sigma(a, BIG_SIGMA_0).wrapping_add(majority);
    [
        first.wrapping_add(second),
        a,
        b,
        c,
        d.wrapping_add(first),
        e,
        f,
        g,
    ]
}

fn big_sigma(x: u32, [first, second, third]: [u32; 3]) -> u32 {
    x.rotate_right(first) ^ x.rotate_right(second) ^ x.rotate_right(third)
}

fn small_sigma(x: u32, [first, second, shift]: [u32; 3]) -> u32 {
    x.rotate_right(first) ^ x.rotate_right(second) ^ (x >> shift)
}

fn sha256(bytes: &[u8]) -> Digest {
    let mut hash = Sha256::new();
    hash.update(bytes);
    hash.finish()
}

pub(crate) fn hmac(key: &[u8], parts: &[&[u8]]) -> Digest {
    let key = block_key(key);
    let mut inner = Sha256::new();
    inner.update(&key.map(|byte| byte ^ INNER_PAD));
    for part in parts {
        inner.update(part);
    }
    let mut outer = Sha256::new();
    outer.update(&key.map(|byte| byte ^ OUTER_PAD));
    outer.update(&inner.finish());
    outer.finish()
}

fn block_key(key: &[u8]) -> [u8; BLOCK] {
    let mut block = [0; BLOCK];
    match key.len() > BLOCK {
        true => block[..DIGEST].copy_from_slice(&sha256(key)),
        false => block[..key.len()].copy_from_slice(key),
    }
    block
}

pub(crate) fn same(left: &Digest, right: &Digest) -> bool {
    let differs = left
        .iter()
        .zip(right)
        .fold(0, |differs, (left, right)| differs | (left ^ right));
    hint::black_box(differs) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEX_RADIX: u32 = 16;
    const RFC_4231_KEY_BYTES: usize = 20;
    const RFC_4231_CASE_3_DATA_BYTES: usize = 50;

    fn hex(text: &str) -> Digest {
        let mut digest = [0; DIGEST];
        for (byte, pair) in digest.iter_mut().zip(text.as_bytes().as_chunks::<2>().0) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair).unwrap(), HEX_RADIX).unwrap();
        }
        digest
    }

    #[test]
    fn sha256_matches_the_fips_180_4_examples() {
        let examples = [
            (
                &b"abc"[..],
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                &b""[..],
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
            (
                &b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"[..],
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ),
        ];
        for (message, digest) in examples {
            assert_eq!(sha256(message), hex(digest));
        }
    }

    #[test]
    fn hmac_sha256_matches_rfc_4231_cases_1_to_3() {
        let cases = [
            (
                vec![0x0b; RFC_4231_KEY_BYTES],
                b"Hi There".to_vec(),
                "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7",
            ),
            (
                b"Jefe".to_vec(),
                b"what do ya want for nothing?".to_vec(),
                "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843",
            ),
            (
                vec![0xaa; RFC_4231_KEY_BYTES],
                vec![0xdd; RFC_4231_CASE_3_DATA_BYTES],
                "773ea91e36800e46854db8ebd09181a72959098b3ef8c122d9635514ced565fe",
            ),
        ];
        for (key, data, mac) in cases {
            assert_eq!(hmac(&key, &[&data]), hex(mac));
        }
    }

    #[test]
    fn a_message_split_into_parts_macs_as_one() {
        let whole = hmac(b"Jefe", &[b"what do ya want for nothing?"]);

        assert_eq!(
            hmac(b"Jefe", &[b"what do ya", b" want ", b"for nothing?"]),
            whole
        );
    }

    #[test]
    fn digests_are_the_same_only_when_every_byte_is() {
        let digest = sha256(b"abc");
        let mut other = digest;
        other[DIGEST - 1] ^= 1;

        assert!(same(&digest, &digest));
        assert!(!same(&digest, &other));
    }
}
