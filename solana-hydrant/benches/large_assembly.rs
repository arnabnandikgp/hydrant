//! Times the assembly of one 10 MiB account update into the journal against a copy of the same bytes.
use {
    hydrant::{
        journal::{JournalConfig, Opened, Sealed, SweepStats, Writer, open},
        ring::{Assembled, Cell, Delivery, Origin, Publishable, SweepClock, encode_chunks},
    },
    solana_hydrant::{
        account_event::{AccountHeader, AccountUpdate, CHUNK_CAPACITY},
        bench::{AccountLanes, AccountMeta},
    },
    solana_pubkey::Pubkey,
    std::{
        hint::black_box,
        time::{Duration, Instant},
    },
};

const UPDATE_BYTES: usize = 10 << 20;
const WARM_UP: usize = 12;
const ROUNDS: usize = 24;
const BUDGET: usize = 64 << 20;
const PASS_RATIO: f64 = 1.2;

fn main() {
    let data: Vec<u8> = (0..UPDATE_BYTES).map(|index| (index % 251) as u8).collect();
    let cells = encode_chunks::<AccountUpdate>(&header(), &data, Origin::default(), 0);
    let padded: Vec<Vec<u8>> = cells
        .iter()
        .map(|cell| {
            let mut padded = vec![0u8; AccountUpdate::CELL_SIZE];
            padded[..cell.len()].copy_from_slice(cell);
            padded
        })
        .collect();
    let Opened {
        mut writer,
        observer,
        ..
    } = open::<AccountMeta>(JournalConfig::default().with_budget(BUDGET).with_ports(1)).unwrap();

    let mut assemble = || {
        let mut lanes = AccountLanes::default();
        for cell in &padded {
            lanes.accept(0, Cell::decode(cell), &mut writer);
        }
        lanes.idle();
        let mut assembled = 0;
        for delivery in lanes.drain() {
            assembled += usize::from(matches!(delivery, Delivery::Update { .. }));
            delivery.commit(&mut writer);
        }
        writer.end_sweep(SweepStats::default());
        assembled
    };
    for _ in 0..WARM_UP {
        assert_eq!(assemble(), 1);
    }
    let (assembling, assembly_faults) = best(ROUNDS, &mut assemble);

    let (decoding, _) = best(ROUNDS, || {
        padded
            .iter()
            .filter(|cell| Cell::<AccountUpdate>::decode(cell).is_ok())
            .count()
    });

    let clock = SweepClock::wall();
    let direct = |writer: &mut Writer<AccountMeta>| {
        let mut draft = writer.draft(AccountUpdate::room(
            AccountUpdate::chunks_for(UPDATE_BYTES) * CHUNK_CAPACITY,
        ));
        for chunk in data.chunks(CHUNK_CAPACITY) {
            writer.write(&mut draft, chunk);
        }
        let meta =
            <AccountUpdate as Assembled>::seal(&header(), &mut writer.frame(&mut draft), &clock);
        writer.commit(Sealed::new(draft, meta, 7));
        writer.end_sweep(SweepStats::default());
    };
    for _ in 0..WARM_UP {
        direct(&mut writer);
    }
    let (drafting, drafting_faults) = best(ROUNDS, || direct(&mut writer));

    let mut targets: Vec<Vec<u8>> = (0..BUDGET / UPDATE_BYTES)
        .map(|_| {
            let mut target = vec![0u8; UPDATE_BYTES];
            target.copy_from_slice(&data);
            target
        })
        .collect();
    let mut next = 0;
    let (copying, _) = best(ROUNDS, || {
        next = (next + 1) % targets.len();
        targets[next].copy_from_slice(black_box(&data));
        targets[next][UPDATE_BYTES / 2]
    });

    let (chunked, _) = best(ROUNDS, || {
        next = (next + 1) % targets.len();
        for (to, from) in targets[next]
            .chunks_mut(CHUNK_CAPACITY)
            .zip(black_box(&data).chunks(CHUNK_CAPACITY))
        {
            to.copy_from_slice(from);
        }
        targets[next][UPDATE_BYTES / 2]
    });
    let ratio = drafting.as_secs_f64() / copying.as_secs_f64();
    println!(
        "10 MiB update, {} cells, warm ({WARM_UP} rounds first): draft, write per chunk, seal, commit {:.0} us | the same through the lanes {:.0} us (ring decode {:.0} us of it) | memcpy of 10 MiB into one of {} buffers that rotate like the journal's {:.0} us",
        padded.len(),
        drafting.as_secs_f64() * 1e6,
        assembling.as_secs_f64() * 1e6,
        decoding.as_secs_f64() * 1e6,
        targets.len(),
        copying.as_secs_f64() * 1e6
    );
    println!(
        "the same copy in {CHUNK_CAPACITY} B pieces without any journal code {:.0} us",
        chunked.as_secs_f64() * 1e6
    );
    println!(
        "minor page faults over {ROUNDS} warm rounds: writer path {drafting_faults}, lanes path {assembly_faults} (pass: 0, meaningful on Linux only): {}",
        if drafting_faults == 0 {
            "met"
        } else {
            "NOT met"
        }
    );
    println!(
        "writer path / memcpy: {ratio:.2} (pass: at most {PASS_RATIO}): {}",
        if ratio <= PASS_RATIO {
            "met"
        } else {
            "NOT met"
        }
    );
    println!(
        "journal retained {:.1} MiB, appended {}",
        observer.retained_bytes() as f64 / (1 << 20) as f64,
        observer.pump().appended
    );
}

fn header() -> AccountHeader {
    AccountHeader {
        published_at_ns: 0,
        slot: 7,
        bank_id: 1,
        write_version: 1,
        pubkey: Pubkey::new_from_array([1; 32]),
        owner: Pubkey::new_from_array([2; 32]),
        lamports: 1,
        executable: false,
        rent_epoch: 0,
        txn_signature: None,
    }
}

fn best<T>(rounds: usize, mut once: impl FnMut() -> T) -> (Duration, i64) {
    let mut fastest = Duration::MAX;
    let mut faults = 0;
    for _ in 0..rounds {
        let before = minor_faults();
        let started = Instant::now();
        black_box(once());
        let took = started.elapsed();
        faults += minor_faults() - before;
        fastest = fastest.min(took);
    }
    (fastest, faults)
}

fn minor_faults() -> i64 {
    // SAFETY: getrusage writes a plain-old-data struct we own
    let usage = unsafe {
        let mut usage = std::mem::zeroed::<libc::rusage>();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    usage.ru_minflt
}
