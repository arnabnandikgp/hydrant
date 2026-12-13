use {
    super::support::{self, Update},
    crate::{
        account_event::AccountHeader,
        filter::{AccountFilter, DataSlice, Lamports, Memcmp, TxnSignature, hasher::KeySet},
        subscription::Subscription,
        wire,
    },
    hydrant::shard::Match,
    solana_pubkey::Pubkey,
    std::{collections::hash_map::RandomState, hash::BuildHasher, sync::Arc},
};

pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub fn below(&mut self, bound: usize) -> usize {
        (self.next() >> 11) as usize % bound
    }

    pub fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

pub fn run_seed() -> u64 {
    RandomState::new().hash_one(0_u8)
}

pub struct World {
    pub pubkeys: Vec<Pubkey>,
    pub owners: Vec<Pubkey>,
    pub datas: Vec<Vec<u8>>,
    pub lamports: Vec<u64>,
}

impl World {
    pub fn of_capture(updates: &[Update]) -> Self {
        Self {
            pubkeys: updates.iter().map(|u| u.header.pubkey).collect(),
            owners: updates.iter().map(|u| u.header.owner).collect(),
            datas: updates.iter().map(|u| u.data().to_vec()).collect(),
            lamports: updates.iter().map(|u| u.header.lamports).collect(),
        }
    }
}

const MAX_MEMCMP_OFFSET: usize = 40;
const MAX_MEMCMP_LEN: usize = 8;
const MAX_LISTED: usize = 4;
const MAX_FILTERS_PER_SUBSCRIPTION: usize = 3;

fn listed(rng: &mut Rng, pool: &[Pubkey]) -> KeySet<Pubkey> {
    (0..=rng.below(MAX_LISTED))
        .map(|_| *rng.pick(pool))
        .collect()
}

fn random_memcmp(rng: &mut Rng, world: &World) -> Memcmp {
    let data = rng.pick(&world.datas);
    let offset = rng.below(MAX_MEMCMP_OFFSET.min(data.len() + 2));
    let len = rng.below(MAX_MEMCMP_LEN + 1);
    let mut bytes = data
        .get(offset..offset + len)
        .map_or_else(|| vec![rng.next() as u8; len], <[u8]>::to_vec);
    if rng.chance(25) && !bytes.is_empty() {
        let at = rng.below(bytes.len());
        bytes[at] ^= 1;
    }
    Memcmp { offset, bytes }
}

pub fn random_filter(rng: &mut Rng, world: &World, name: usize) -> AccountFilter {
    let mut filter = AccountFilter::unconstrained(wire::filter_name(&format!("f{name}")));
    if rng.chance(25) {
        filter.pubkeys = listed(rng, &world.pubkeys);
    }
    if rng.chance(25) {
        filter.owners = listed(rng, &world.owners);
    }
    if rng.chance(35) {
        filter.criteria.memcmp = (0..=rng.below(2))
            .map(|_| random_memcmp(rng, world))
            .collect();
    }
    if rng.chance(25) {
        filter.criteria.datasize = Some(match rng.chance(80) {
            true => rng.pick(&world.datas).len(),
            false => rng.below(300),
        });
    }
    filter.criteria.token_account = rng.chance(5);
    if rng.chance(15) {
        let bound = *rng.pick(&world.lamports);
        filter.criteria.lamports.push(match rng.below(4) {
            0 => Lamports::Eq(bound),
            1 => Lamports::Ne(bound),
            2 => Lamports::Lt(bound),
            _ => Lamports::Gt(bound),
        });
    }
    filter.criteria.signature = match rng.below(5) {
        0 => TxnSignature::Required,
        1 => TxnSignature::Forbidden,
        _ => TxnSignature::Any,
    };
    filter
}

pub fn random_subscription(rng: &mut Rng, world: &World) -> Subscription {
    let filters = (0..=rng.below(MAX_FILTERS_PER_SUBSCRIPTION))
        .map(|name| Arc::new(random_filter(rng, world, name)))
        .collect();
    Subscription::new(filters, DataSlice::whole())
}

pub fn sorted(mut matches: Vec<Match>) -> Vec<(usize, u32, u64)> {
    let mut found: Vec<_> = matches
        .drain(..)
        .map(|found| (found.key.index(), found.key.generation(), found.mask))
        .collect();
    found.sort_unstable();
    found
}

pub fn random_update(rng: &mut Rng, world: &World) -> Update {
    let header = AccountHeader {
        pubkey: *rng.pick(&world.pubkeys),
        owner: *rng.pick(&world.owners),
        lamports: *rng.pick(&world.lamports),
        txn_signature: rng.chance(50).then(|| [7; 64].into()),
        ..support::header_for(1, 0, 0)
    };
    Update::new(header, rng.pick(&world.datas))
}
