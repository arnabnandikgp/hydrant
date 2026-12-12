//! Measures what routing costs per update against offering every update to every subscription, and the cost of fan-out, of filter names and of live delivery.
use {
    bytes::Bytes,
    grpc_hydrant::protocol::Selects,
    hydrant::{
        journal::{EventRef, JournalConfig, Opened, PayloadRef, SweepStats, open},
        shard::{Match, Pulled, Router, SessionHandle, SessionKey, Shard, Sink},
    },
    solana_hydrant::{
        account_event::AccountHeader,
        bench::{
            AccountFilter, AccountMeta, DataSlice, Head, Memcmp, Routes, Subscription, filter_name,
            framed,
        },
    },
    solana_pubkey::Pubkey,
    std::{
        future::Future,
        hint::black_box,
        pin::Pin,
        sync::Arc,
        task::{Context, Waker},
        time::{Duration, Instant},
    },
};

type Shape = (&'static str, fn(usize) -> Subscription);
type FilterShape = (&'static str, fn(usize) -> AccountFilter);

const UPDATES: usize = 4096;
const ROUNDS: usize = 200;
const SESSIONS: usize = 100;
const HOST_SHARD_SESSIONS: usize = 333;
const SMALL_SHARD_SESSIONS: usize = 16;
const BURST: usize = 80;
const BURSTS: usize = 64;
const BURST_ROUNDS: usize = 60;
const HOT_POOL: u64 = 6_000;
const HOT_SHARE_PERCENT: u64 = 50;
const MINTS: u64 = 16;
const TOKEN_LEN: usize = 165;
const POOL_BASE: usize = 10_000;
const MINT_BASE: usize = 3_000;
const OTHER_OWNER_BASE: usize = 2_000;
const MIX_PERIOD: usize = 20;
const SLICES: [(usize, usize); 2] = [(0, 32), (64, 72)];
const LIST_SIZES: [usize; 6] = [10, 30, 100, 300, 1_000, 3_000];
const DATASIZES: [usize; 4] = [TOKEN_LEN, 82, 752, 3_762];
const OWNER_SLOTS: [usize; 8] = [TOKEN, TOKEN22, SYSTEM, VOTE, AMM, TOKEN, SYSTEM, TOKEN];
const TOKEN: usize = 1_000;
const TOKEN22: usize = 1_001;
const SYSTEM: usize = 1_002;
const VOTE: usize = 1_003;
const AMM: usize = 1_004;
const NAMED_FILTERS: [usize; 6] = [1, 64, 65, 200, 1_000, 4_000];
const NAME_ROUNDS: usize = 20;
const NAME_DELIVERIES: usize = 4_096;
const LIVE_DELIVERIES: usize = 1 << 20;
const LIVE_BATCH: usize = 64;
const LIVE_ROUNDS: usize = 7;
const LIVE_FILTERS: [usize; 3] = [1, 16, 64];
const FLOOR_SLOT: u64 = 2;

struct Update {
    meta: AccountMeta,
    position: u64,
    wire: Vec<u8>,
}

impl Update {
    fn new(header: AccountHeader, data: Vec<u8>) -> Self {
        let (meta, wire) = framed(&header, &data);
        Self {
            meta,
            position: header.slot,
            wire,
        }
    }

    fn event(&self) -> EventRef<'_, AccountMeta> {
        EventRef {
            meta: &self.meta,
            position: self.position,
            payload: PayloadRef::Inline(&self.wire),
        }
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

#[derive(Clone, Copy)]
enum Client {
    Firehose,
    Owner(usize),
    Pubkeys(usize),
    MintOfToken(usize),
    Datasize(usize),
    Sliced((usize, usize)),
}

impl Client {
    fn of(index: usize) -> Self {
        let (slot, round) = (index % MIX_PERIOD, index / MIX_PERIOD);
        match slot {
            0 | 10 => Self::Firehose,
            1..=8 => Self::Owner(OWNER_SLOTS[slot - 1]),
            9 | 11..=15 => Self::Pubkeys(LIST_SIZES[(slot + round) % LIST_SIZES.len()]),
            16 | 17 => Self::MintOfToken(index),
            18 => Self::Datasize(DATASIZES[round % DATASIZES.len()]),
            _ => Self::Sliced(SLICES[round % SLICES.len()]),
        }
    }

    fn is_firehose(self) -> bool {
        matches!(self, Self::Firehose)
    }

    fn subscription(self, seed: usize) -> Subscription {
        let mut filter = AccountFilter::unconstrained(Bytes::new());
        let mut slice = DataSlice::whole();
        match self {
            Self::Firehose => {}
            Self::Owner(owner) => {
                filter.owners.insert(key(owner));
            }
            Self::Pubkeys(size) => {
                filter.pubkeys = (0..size)
                    .map(|n| key(POOL_BASE + (seed * 131 + n * 7) % HOT_POOL as usize))
                    .collect();
            }
            Self::MintOfToken(index) => {
                filter.criteria.memcmp.push(Memcmp {
                    offset: 0,
                    bytes: key(MINT_BASE + index % MINTS as usize).to_bytes().to_vec(),
                });
                filter.criteria.datasize = Some(TOKEN_LEN);
            }
            Self::Datasize(size) => filter.criteria.datasize = Some(size),
            Self::Sliced((start, end)) => {
                filter.owners.insert(key(TOKEN));
                slice = DataSlice::from_ranges(std::iter::once(start..end).collect());
            }
        }
        Subscription::new(vec![Arc::new(filter)], slice)
    }
}

struct Fanout {
    sessions: usize,
    burst_micros: f64,
    offers_per_burst: f64,
    nanos_per_offer: f64,
    woken_for_nothing: f64,
}

fn main() {
    report_fanout();

    let updates = updates();
    println!("ns per update, {UPDATES} updates, {ROUNDS} rounds");
    println!(
        "{:<22}{:>6}{:>12}{:>14}{:>12}",
        "filters", "subs", "routed", "offer-to-all", "matches"
    );
    let shapes: [Shape; 3] = [
        ("one pubkey each", watching_pubkey),
        ("one of 64 owners", watching_owner),
        ("memcmp, scan list", scanning),
    ];
    for (label, build) in shapes {
        for count in [1, 16, 1000] {
            let subscriptions: Vec<_> = (0..count).map(build).collect();
            let (routed_cost, matched) = routed(&subscriptions, &updates);
            let everyone = offered_to_everyone(&subscriptions, &updates);
            println!("{label:<22}{count:>6}{routed_cost:>12.1}{everyone:>14.1}{matched:>12}");
        }
    }
    report_names(&updates);
    report_live_delivery();
}

struct Counted(u64);

impl Sink<Routes> for Counted {
    fn is_full(&self) -> bool {
        false
    }

    fn record(&mut self, _: &Subscription, event: EventRef<'_, AccountMeta>, mask: u64) {
        self.0 += black_box(event.position ^ mask);
    }
}

fn report_live_delivery() {
    println!(
        "\nlive delivery of one session through a shard, ns per record pulled (best of {LIVE_ROUNDS})"
    );
    println!(
        "{:<22}{:>8}{:>14}{:>16}",
        "filters", "count", "opened live", "after from_slot"
    );
    for count in LIVE_FILTERS {
        let subscription = || named_subscription(count, naming_everything);
        let live = best_pulled(|| (subscription(), None));
        let floored = best_pulled(|| (subscription().since(FLOOR_SLOT), Some(FLOOR_SLOT)));
        println!(
            "{:<22}{count:>8}{live:>14.2}{floored:>16.2}",
            "all of them match"
        );
    }
}

fn best_pulled(opening: impl Fn() -> (Subscription, Option<u64>)) -> f64 {
    (0..LIVE_ROUNDS)
        .map(|_| {
            let (subscription, from) = opening();
            pulled_live(subscription, from)
        })
        .fold(f64::INFINITY, f64::min)
}

fn pulled_live(subscription: Subscription, from: Option<u64>) -> f64 {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open::<AccountMeta>(JournalConfig::default()).unwrap();
    let (mut shard, opener) = Shard::new(ports.remove(0), Routes::default());
    let mut cx = Context::from_waker(Waker::noop());
    let mut sink = Counted(0);
    let at = |slot| Update::new(header_at(slot), vec![0; TOKEN_LEN]);
    for slot in FLOOR_SLOT - 1..=FLOOR_SLOT {
        let earlier = at(slot);
        writer.put(&earlier.wire, earlier.meta, earlier.position);
    }
    writer.end_sweep(SweepStats::default());
    let _ = Pin::new(&mut shard).poll(&mut cx);
    let mut session: SessionHandle<Routes> = opener.open(subscription, from).unwrap();
    assert_eq!(session.pull(&mut cx, &mut sink), Pulled::Idle);
    let update = at(FLOOR_SLOT);
    let mut pulling = Duration::ZERO;
    for _ in 0..LIVE_DELIVERIES / LIVE_BATCH {
        for _ in 0..LIVE_BATCH {
            writer.put(&update.wire, update.meta, update.position);
        }
        writer.end_sweep(SweepStats::default());
        let _ = Pin::new(&mut shard).poll(&mut cx);
        let started = Instant::now();
        while session.pull(&mut cx, &mut sink) != Pulled::Idle {}
        pulling += started.elapsed();
    }
    black_box(sink.0);
    pulling.as_nanos() as f64 / LIVE_DELIVERIES as f64
}

fn header_at(slot: u64) -> AccountHeader {
    AccountHeader {
        published_at_ns: 0,
        slot,
        bank_id: 0,
        write_version: 0,
        pubkey: key(0),
        owner: key(TOKEN),
        lamports: 1,
        executable: false,
        rent_epoch: 0,
        txn_signature: None,
    }
}

fn report_fanout() {
    let bursts = bursts();
    println!("\nfan-out: {BURST} records per burst, thread CPU per burst");
    println!(
        "{:<26}{:>9}{:>14}{:>12}{:>12}{:>16}",
        "shard", "sessions", "us/burst", "offers", "ns/offer", "woken for none"
    );
    let shards = [
        ("333 sessions, mix", HOST_SHARD_SESSIONS, true),
        ("100 sessions, mix", SESSIONS, true),
        ("100 sessions, no firehose", SESSIONS, false),
        ("16 sessions, no firehose", SMALL_SHARD_SESSIONS, false),
    ];
    for (label, count, with_firehose) in shards {
        let subscriptions = client_mix(count, with_firehose);
        print_fanout(label, fanout(&subscriptions, &bursts));
    }
}

fn updates() -> Vec<Update> {
    (0..UPDATES)
        .map(|index| {
            let header = AccountHeader {
                published_at_ns: 0,
                slot: 1,
                bank_id: 0,
                write_version: index as u64,
                pubkey: key(index),
                owner: key(index % 64),
                lamports: 1,
                executable: false,
                rent_epoch: 0,
                txn_signature: None,
            };
            Update::new(header, vec![index as u8; 128])
        })
        .collect()
}

fn watching_pubkey(index: usize) -> Subscription {
    let mut filter = AccountFilter::unconstrained(Bytes::new());
    filter.pubkeys.insert(key(index * 7));
    subscription(filter)
}

fn watching_owner(index: usize) -> Subscription {
    let mut filter = AccountFilter::unconstrained(Bytes::new());
    filter.owners.insert(key(index % 64));
    subscription(filter)
}

fn scanning(index: usize) -> Subscription {
    let mut filter = AccountFilter::unconstrained(Bytes::new());
    filter.criteria.memcmp.push(Memcmp {
        offset: 0,
        bytes: vec![index as u8],
    });
    subscription(filter)
}

fn routed(subscriptions: &[Subscription], updates: &[Update]) -> (f64, usize) {
    let mut routes = Routes::default();
    subscriptions
        .iter()
        .enumerate()
        .for_each(|(id, subscription)| routes.insert(SessionKey::new(id as u32, 0), subscription));
    let mut hits: Vec<Match> = Vec::new();
    let mut matched = 0;
    let started = Instant::now();
    for _ in 0..ROUNDS {
        for update in updates {
            hits.clear();
            routes.route(black_box(update.event()), &mut hits);
            matched += hits.len();
        }
    }
    (nanos_per_update(started.elapsed()), matched / ROUNDS)
}

fn offered_to_everyone(subscriptions: &[Subscription], updates: &[Update]) -> f64 {
    let started = Instant::now();
    for _ in 0..ROUNDS {
        for update in updates {
            for subscription in subscriptions {
                black_box(Routes::select(subscription, black_box(update.event())));
            }
        }
    }
    nanos_per_update(started.elapsed())
}

fn report_names(updates: &[Update]) {
    println!("\nfilter names of one delivered update, ns per update");
    println!(
        "{:<22}{:>8}{:>12}{:>12}",
        "filters", "count", "ns/update", "name bytes"
    );
    let shapes: [FilterShape; 2] = [
        ("one of them matches", naming_one_pubkey),
        ("all of them match", naming_everything),
    ];
    for (label, build) in shapes {
        for count in NAMED_FILTERS {
            let subscription = named_subscription(count, build);
            let matching = &updates[..count.min(updates.len())];
            let (cost, bytes) = named_cost(&subscription, matching);
            println!("{label:<22}{count:>8}{cost:>12.1}{bytes:>12.1}");
        }
    }
}

fn bursts() -> Vec<Vec<Update>> {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    (0..BURSTS)
        .map(|burst| {
            (0..BURST)
                .map(|n| account(&mut rng, burst * BURST + n))
                .collect()
        })
        .collect()
}

fn client_mix(count: usize, with_firehose: bool) -> Vec<Subscription> {
    (0..)
        .map(|index| (index, Client::of(index)))
        .filter(|(_, client)| with_firehose || !client.is_firehose())
        .take(count)
        .map(|(index, client)| client.subscription(index))
        .collect()
}

fn print_fanout(label: &str, result: Fanout) {
    println!(
        "{label:<26}{:>9}{:>14.1}{:>12.1}{:>12.1}{:>16.2}",
        result.sessions,
        result.burst_micros,
        result.offers_per_burst,
        result.nanos_per_offer,
        result.woken_for_nothing
    );
}

fn fanout(subscriptions: &[Subscription], bursts: &[Vec<Update>]) -> Fanout {
    let mut routes = Routes::default();
    subscriptions
        .iter()
        .enumerate()
        .for_each(|(id, subscription)| routes.insert(SessionKey::new(id as u32, 0), subscription));
    let mut hits: Vec<Match> = Vec::new();
    let (mut offers, mut empty, mut cpu) = (0, 0, Duration::ZERO);
    for _ in 0..BURST_ROUNDS {
        for burst in bursts {
            let started = thread_cpu();
            for update in burst {
                hits.clear();
                routes.route(black_box(update.event()), &mut hits);
                black_box(&hits);
                offers += hits.len();
                empty += usize::from(hits.is_empty());
            }
            cpu += thread_cpu() - started;
        }
    }
    let counted = (BURST_ROUNDS * bursts.len()) as f64;
    Fanout {
        sessions: subscriptions.len(),
        burst_micros: cpu.as_secs_f64() * 1e6 / counted,
        offers_per_burst: offers as f64 / counted,
        nanos_per_offer: cpu.as_nanos() as f64 / offers.max(1) as f64,
        woken_for_nothing: empty as f64 / counted,
    }
}

fn key(index: usize) -> Pubkey {
    let mut bytes = [0; 32];
    bytes[..8].copy_from_slice(&(index as u64).to_le_bytes());
    Pubkey::new_from_array(bytes)
}

fn subscription(filter: AccountFilter) -> Subscription {
    Subscription::new(vec![Arc::new(filter)], DataSlice::whole())
}

fn nanos_per_update(elapsed: Duration) -> f64 {
    elapsed.as_nanos() as f64 / (ROUNDS * UPDATES) as f64
}

fn naming_one_pubkey(index: usize) -> AccountFilter {
    let mut filter = AccountFilter::unconstrained(filter_name(&format!("f{index}")));
    filter.pubkeys.insert(key(index));
    filter
}

fn naming_everything(index: usize) -> AccountFilter {
    AccountFilter::unconstrained(filter_name(&format!("f{index}")))
}

fn named_subscription(count: usize, build: fn(usize) -> AccountFilter) -> Subscription {
    let filters = (0..count).map(|index| Arc::new(build(index))).collect();
    Subscription::new(filters, DataSlice::whole())
}

// kept out of line so the loop it times is laid out the same whatever else `main` measures
#[inline(never)]
fn named_cost(subscription: &Subscription, updates: &[Update]) -> (f64, f64) {
    let masks: Vec<u64> = updates
        .iter()
        .map(|update| subscription.mask_for(&update.event()))
        .collect();
    let mut out = Vec::new();
    let mut written = 0;
    let started = Instant::now();
    for _ in 0..NAME_ROUNDS {
        for (update, mask) in updates.iter().zip(&masks).cycle().take(NAME_DELIVERIES) {
            out.clear();
            let event = update.event();
            let names = subscription.names(black_box(*mask), &event);
            written += names.len();
            names.put(&mut out);
            black_box(&out);
        }
    }
    let delivered = (NAME_ROUNDS * NAME_DELIVERIES) as f64;
    (
        started.elapsed().as_nanos() as f64 / delivered,
        written as f64 / delivered,
    )
}

fn account(rng: &mut Rng, index: usize) -> Update {
    let (owner, length) = match rng.below(100) {
        0..=34 => (TOKEN, TOKEN_LEN),
        35..=39 => (TOKEN22, TOKEN_LEN + 5),
        40..=59 => (SYSTEM, 0),
        60..=69 => (VOTE, 3_762),
        70..=79 => (AMM, 752),
        _ => (
            OTHER_OWNER_BASE + rng.below(500) as usize,
            100 + rng.below(200) as usize,
        ),
    };
    let hot = rng.below(100) < HOT_SHARE_PERCENT;
    let pubkey = match hot {
        true => key(POOL_BASE + rng.below(HOT_POOL) as usize),
        false => key(1_000_000 + index),
    };
    let mut data = vec![(index % 251) as u8; length];
    if owner == TOKEN && length >= TOKEN_LEN {
        let reach = rng.below(MINTS) + 1;
        let mint = rng.below(reach) as usize;
        data[..32].copy_from_slice(&key(MINT_BASE + mint).to_bytes());
        data[108] = 1;
    }
    let header = AccountHeader {
        published_at_ns: 0,
        slot: 1,
        bank_id: 0,
        write_version: index as u64,
        pubkey,
        owner: key(owner),
        lamports: 1,
        executable: false,
        rent_epoch: 0,
        txn_signature: None,
    };
    Update::new(header, data)
}

fn thread_cpu() -> Duration {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is a valid timespec and the clock id is a constant.
    unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut now) };
    Duration::new(now.tv_sec as u64, now.tv_nsec as u32)
}
