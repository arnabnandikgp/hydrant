use {
    clap::Parser,
    hydrant::journal::{Ended, JournalConfig, Opened, Port, Read, SweepStats, Writer, open},
    std::{
        sync::{Arc, Barrier},
        thread,
        time::Instant,
    },
};

const DEFAULT_RECORDS: u64 = 4_000_000;
const RUNS: usize = 5;
const READER_COUNTS: [usize; 3] = [1, 4, 8];
const CATCH_UP_BUDGET: usize = 2 << 30;
const LIVE_BUDGET: usize = 64 << 20;
const WARM_RECORDS: u64 = 3_000_000;

#[derive(Clone, Copy)]
struct Blob;

enum Phase {
    CatchUp,
    Live,
}

impl Phase {
    fn budget(&self) -> usize {
        match self {
            Self::CatchUp => CATCH_UP_BUDGET,
            Self::Live => LIVE_BUDGET,
        }
    }
}

#[derive(Parser)]
struct Args {
    /// Records per run
    #[arg(default_value_t = DEFAULT_RECORDS)]
    records: u64,
}

fn main() {
    let Args { records } = Args::parse();
    for (label, phase) in [("catch-up", Phase::CatchUp), ("live tip", Phase::Live)] {
        for readers in READER_COUNTS {
            println!(
                "{label} readers={readers}: {:.2} ns/record (median of {RUNS}, {records} records)",
                median(&phase, readers, records)
            );
        }
    }
}

fn median(phase: &Phase, readers: usize, records: u64) -> f64 {
    let mut runs: Vec<f64> = (0..RUNS).map(|_| run(readers, records, phase)).collect();
    runs.sort_by(f64::total_cmp);
    runs[RUNS / 2]
}

fn run(readers: usize, records: u64, phase: &Phase) -> f64 {
    let Opened {
        mut writer,
        ports,
        observer,
        ..
    } = open::<Blob>(
        JournalConfig::default()
            .with_budget(phase.budget())
            .with_ports(readers),
    )
    .unwrap();
    let barrier = Arc::new(Barrier::new(readers + 1));
    let threads: Vec<_> = ports
        .into_iter()
        .map(|port| {
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || consume(port, barrier))
        })
        .collect();
    let started = match phase {
        Phase::CatchUp => {
            append(&mut writer, records);
            writer.close(Ended::SourceExhausted);
            barrier.wait();
            Instant::now()
        }
        Phase::Live => {
            append(&mut writer, WARM_RECORDS);
            barrier.wait();
            let started = Instant::now();
            append(&mut writer, records);
            writer.close(Ended::SourceExhausted);
            started
        }
    };
    threads.into_iter().for_each(|thread| {
        std::hint::black_box(thread.join().unwrap());
    });
    let elapsed = started.elapsed();
    drop(observer);
    elapsed.as_nanos() as f64 / records as f64
}

fn consume(mut port: Port<Blob>, barrier: Arc<Barrier>) -> u64 {
    let mut cursor = port.start();
    barrier.wait();
    let mut checksum = 0u64;
    loop {
        match port.read(&mut cursor) {
            Read::Record(record) => checksum = checksum.wrapping_add(record.seq()),
            Read::Idle | Read::Lapped { .. } => std::hint::spin_loop(),
            Read::Ended(_) => return checksum,
        }
    }
}

fn append(writer: &mut Writer<Blob>, records: u64) {
    for position in 0..records {
        writer.put(&[], Blob, position);
    }
    writer.end_sweep(SweepStats::default());
}
