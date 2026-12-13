const TOKEN_ACCOUNT_BYTES: usize = 165;
const MINT_BYTES: usize = 82;
const PROGRAM_STATE_BYTES: usize = 1_000;
const POOL_STATE_BYTES: usize = 10_000;
pub const HUGE_BYTES: usize = 1_000_000;

const DRAWS: u64 = 10_000;
const SHARES: [(u64, usize); 5] = [
    (7_000, TOKEN_ACCOUNT_BYTES),
    (2_000, MINT_BYTES),
    (800, PROGRAM_STATE_BYTES),
    (190, POOL_STATE_BYTES),
    (10, HUGE_BYTES),
];
const _: () = assert!(SHARES[0].0 + SHARES[1].0 + SHARES[2].0 + SHARES[3].0 + SHARES[4].0 == DRAWS);

const SEED: u64 = 0x5EED_ACC0;
const GOLDEN: u64 = 0x9E37_79B9_7F4A_7C15;
const MIX_A: u64 = 0xBF58_476D_1CE4_E5B9;
const MIX_B: u64 = 0x94D0_49BB_1331_11EB;

pub struct Mix {
    state: u64,
}

impl Mix {
    pub fn new() -> Self {
        Self { state: SEED }
    }

    pub fn next_len(&mut self) -> usize {
        let mut draw = self.splitmix() % DRAWS;
        for (share, len) in SHARES {
            if draw < share {
                return len;
            }
            draw -= share;
        }
        unreachable!("the shares sum to the draw range")
    }

    fn splitmix(&mut self) -> u64 {
        self.state = self.state.wrapping_add(GOLDEN);
        let mut mixed = self.state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(MIX_A);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(MIX_B);
        mixed ^ (mixed >> 31)
    }
}
