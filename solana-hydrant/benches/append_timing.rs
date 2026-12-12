//! Times the journaling of a capture's accounts: through the lanes, and appended with the prefix and suffix encoded beforehand or by the seal hook.
#[path = "support/mod.rs"]
mod support;

use {
    clap::Parser,
    hydrant::{
        journal::{JournalConfig, Opened, Sealed, SweepStats, Writer, open},
        ring::{Assembled, Delivery, Publishable, SweepClock},
    },
    solana_hydrant::{
        account_event::{AccountHeader, AccountUpdate, CHUNK_CAPACITY},
        bench::{AccountMeta, CaptureLanes, CaptureRecord, framed, open_reader},
    },
    std::{
        alloc::{GlobalAlloc, Layout, System},
        num::ParseIntError,
        path::{Path, PathBuf},
        str::FromStr,
        sync::atomic::{AtomicU64, Ordering::Relaxed},
        time::{Duration, Instant},
    },
};

const BATCH: usize = 1_024;
const OFFSET_NS: i64 = 1_700_000_000_000_000_000;

static ALLOCATIONS: AtomicU64 = AtomicU64::new(0);

struct Counting;

// SAFETY: every method forwards to `System` unchanged and only counts allocations
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        // SAFETY: the caller upholds the `GlobalAlloc::alloc` contract
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Relaxed);
        // SAFETY: the caller upholds the `GlobalAlloc::alloc_zeroed` contract
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the caller upholds the `GlobalAlloc::dealloc` contract
        unsafe { System.dealloc(pointer, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

struct Account {
    header: AccountHeader,
    data: Vec<u8>,
    meta: AccountMeta,
    prefix: Vec<u8>,
    suffix: Vec<u8>,
}

#[derive(Clone, Copy, PartialEq)]
enum Path_ {
    Encoded,
    Sealing,
}

const LANE_PASSES: usize = 12;

struct Timing {
    appended: usize,
    mean: u128,
    p50: u128,
    p99: u128,
    max: u128,
}

impl Timing {
    fn of(batches: &[(Duration, usize)]) -> Option<Self> {
        let mut sorted: Vec<u128> = batches
            .iter()
            .map(|(took, count)| took.as_nanos() / *count as u128)
            .collect();
        sorted.sort();
        let max = *sorted.last()?;
        let at = |q: f64| sorted[((sorted.len() - 1) as f64 * q) as usize];
        let total: Duration = batches.iter().map(|(took, _)| *took).sum();
        let appended: usize = batches.iter().map(|(_, count)| count).sum();
        Some(Self {
            appended,
            mean: total.as_nanos() / appended as u128,
            p50: at(0.5),
            p99: at(0.99),
            max,
        })
    }
}

#[derive(Clone, Copy)]
enum Size {
    Exactly(usize),
    AtMost(usize),
}

impl FromStr for Size {
    type Err = ParseIntError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text.strip_prefix('=') {
            Some(exact) => exact.parse().map(Self::Exactly),
            None => text.parse().map(Self::AtMost),
        }
    }
}

#[derive(Parser)]
struct Cli {
    capture: PathBuf,
    budget_mib: usize,
    #[arg(default_value_t = 1)]
    passes: usize,
    size: Option<Size>,
}

fn main() {
    let Cli {
        capture,
        budget_mib,
        passes,
        size,
    } = support::parse();
    let mut accounts = assembled(&capture);
    match size {
        Some(Size::Exactly(size)) => {
            accounts.truncate(accounts.len().min(4096));
            for account in &mut accounts {
                account.data.resize(size, 0xA5);
                let (meta, wire) = framed(&account.header, &account.data);
                account.prefix = wire[..meta.prefix_len()].to_vec();
                account.suffix = meta.suffix(&wire).to_vec();
                account.meta = meta;
            }
        }
        Some(Size::AtMost(limit)) => accounts.retain(|account| account.data.len() <= limit),
        None => {}
    }
    println!(
        "{} accounts, mean data {:.0} B",
        accounts.len(),
        accounts.iter().map(|a| a.data.len()).sum::<usize>() as f64 / accounts.len() as f64
    );
    through_the_lanes(&capture, budget_mib);
    for (label, path) in [
        (
            "journal path (prefix and suffix pre-encoded)",
            Path_::Encoded,
        ),
        (
            "journal path with the seal hook encoding them",
            Path_::Sealing,
        ),
    ] {
        run(&accounts, budget_mib, passes, label, path);
    }
}

fn assembled(path: &Path) -> Vec<Account> {
    let Opened { mut writer, .. } = open::<AccountMeta>(JournalConfig::default()).unwrap();
    let mut lanes = CaptureLanes::default();
    let mut accounts = Vec::new();
    for record in open_reader(path).unwrap() {
        let record = record.unwrap();
        lanes.accept(record.lane as usize, record.decode(), &mut writer);
        for delivery in lanes.drain() {
            if let Delivery::Update { output, .. } = &delivery {
                let wire = writer.wire(output);
                let data = output.meta().data(wire).to_vec();
                if let Some(header) = AccountHeader::from_wire(wire, output.position(), 1) {
                    let meta = *output.meta();
                    let (prefix, suffix) = (
                        wire[..meta.prefix_len()].to_vec(),
                        meta.suffix(wire).to_vec(),
                    );
                    accounts.push(Account {
                        header,
                        data,
                        meta,
                        prefix,
                        suffix,
                    });
                }
            }
            delivery.commit(&mut writer);
        }
    }
    accounts
}

fn through_the_lanes(path: &Path, budget_mib: usize) {
    let records: Vec<CaptureRecord> = open_reader(path).unwrap().map(Result::unwrap).collect();
    let Opened {
        mut writer,
        observer,
        ..
    } = open::<AccountMeta>(
        JournalConfig::default()
            .with_budget(budget_mib << 20)
            .with_ports(1),
    )
    .unwrap();
    let (mut decode_only, mut assembled_in_place, mut appended) = (Duration::MAX, Duration::MAX, 0);
    let mut allocations = 0;
    for _ in 0..LANE_PASSES {
        let warm = observer.tail() > 0;
        let started = Instant::now();
        let mut cells = 0;
        for record in &records {
            cells += usize::from(std::hint::black_box(record.decode()).is_ok());
        }
        let decoding = started.elapsed();
        let mut lanes = CaptureLanes::default();
        let before = ALLOCATIONS.load(Relaxed);
        let started = Instant::now();
        let mut committed = 0;
        for record in &records {
            lanes.accept(record.lane as usize, record.decode(), &mut writer);
            for delivery in lanes.drain() {
                committed += usize::from(matches!(delivery, Delivery::Update { .. }));
                delivery.commit(&mut writer);
            }
        }
        lanes.finish(&mut writer);
        for delivery in lanes.drain() {
            committed += usize::from(matches!(delivery, Delivery::Update { .. }));
            delivery.commit(&mut writer);
        }
        writer.end_sweep(SweepStats::default());
        let through = started.elapsed();
        if warm {
            decode_only = decode_only.min(decoding);
            assembled_in_place = assembled_in_place.min(through);
            appended = committed;
            allocations = ALLOCATIONS.load(Relaxed) - before;
            std::hint::black_box(cells);
        }
    }
    if appended == 0 {
        println!(
            "through the lanes: budget {budget_mib} MiB: the journal never evicted in {LANE_PASSES} passes, so no pass was warm; lower the budget"
        );
        return;
    }
    println!(
        "through the lanes, ring decode subtracted: {:.1} ns per account ({appended} accounts per pass, {} cells; decode alone {:.1} ns per cell) | allocations {} ({:.3} per account)",
        assembled_in_place.saturating_sub(decode_only).as_nanos() as f64 / appended as f64,
        records.len(),
        decode_only.as_nanos() as f64 / records.len() as f64,
        allocations,
        allocations as f64 / appended as f64,
    );
}

fn run(accounts: &[Account], budget_mib: usize, passes: usize, label: &str, path: Path_) {
    let Opened {
        mut writer,
        observer,
        ..
    } = open(
        JournalConfig::default()
            .with_budget(budget_mib << 20)
            .with_ports(1),
    )
    .unwrap();
    let clock = SweepClock::with_offset(OFFSET_NS);
    let schedule: Vec<&Account> = (0..passes).flat_map(|_| accounts.iter()).collect();
    let mut batches = Vec::with_capacity(schedule.len() / BATCH + 1);
    let (mut allocations, mut stamp) = (0, 1);
    for batch in schedule.chunks(BATCH) {
        let warm = observer.tail() > 0;
        let before = ALLOCATIONS.load(Relaxed);
        let started = Instant::now();
        for account in batch {
            stamp += 1;
            append(&mut writer, account, &clock, stamp, path);
        }
        writer.end_sweep(SweepStats::default());
        if warm {
            batches.push((started.elapsed(), batch.len()));
            allocations += ALLOCATIONS.load(Relaxed) - before;
        }
    }
    let Some(timing) = Timing::of(&batches) else {
        println!(
            "{label}: budget {budget_mib} MiB: the journal never evicted in {passes} passes, so no batch was warm; lower the budget or raise the passes"
        );
        return;
    };
    println!(
        "{label}: budget {budget_mib} MiB: appends {} mean {} ns | per-append over {BATCH}-append batches p50 {} ns p99 {} ns max {} ns | allocations {} ({:.4} per append) | tail {}",
        timing.appended,
        timing.mean,
        timing.p50,
        timing.p99,
        timing.max,
        allocations,
        allocations as f64 / timing.appended as f64,
        observer.tail()
    );
}

fn append(
    writer: &mut Writer<AccountMeta>,
    account: &Account,
    clock: &SweepClock,
    stamp: u64,
    path: Path_,
) {
    let chunks = AccountUpdate::chunks_for(account.data.len());
    let reserved = match chunks {
        1 => account.data.len(),
        chunks => chunks * CHUNK_CAPACITY,
    };
    let mut draft = writer.draft(AccountUpdate::room(reserved));
    for chunk in account.data.chunks(CHUNK_CAPACITY) {
        writer.write(&mut draft, chunk);
    }
    let mut frame = writer.frame(&mut draft);
    let meta = match path {
        Path_::Encoded => {
            frame.put_prefix(&account.prefix);
            frame.put_suffix(&account.suffix);
            account.meta
        }
        Path_::Sealing => {
            let header = AccountHeader {
                published_at_ns: stamp,
                ..account.header
            };
            <AccountUpdate as Assembled>::seal(&header, &mut frame, clock)
        }
    };
    writer.commit(Sealed::new(draft, meta, account.header.slot));
}
