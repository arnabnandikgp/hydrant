use {
    hydrant::{
        journal::{EventRef, JournalConfig, Lookup, Opened, Port, RECORD_BYTES, SweepStats, open},
        shard::{Match, Pulled, Router, SessionKey, Shard, Sink},
    },
    std::{
        future::Future,
        hint::black_box,
        pin::Pin,
        task::{Context, Waker},
        time::{Duration, Instant},
    },
};

const RECORDS: u64 = 20_000_000;
const BATCHES: [u64; 3] = [1, 32, 1024];
const EVERYONE: u64 = 1;
const BUDGET: usize = 64 << 20;

#[derive(Clone, Copy)]
struct Tick(u64);

#[derive(Default)]
struct Everyone(Vec<SessionKey>);

impl Router for Everyone {
    type Meta = Tick;
    type Subscription = ();

    fn insert(&mut self, key: SessionKey, _: &()) {
        self.0.push(key);
    }

    fn remove(&mut self, key: SessionKey, _: &()) {
        self.0.retain(|held| *held != key);
    }

    fn route(&mut self, _: EventRef<'_, Tick>, matches: &mut Vec<Match>) {
        matches.extend(self.0.iter().map(|key| Match {
            key: *key,
            mask: EVERYONE,
        }));
    }

    fn select(_: &(), _: EventRef<'_, Tick>) -> u64 {
        EVERYONE
    }
}

struct Counting(u64);

impl Sink<Everyone> for Counting {
    fn is_full(&self) -> bool {
        false
    }

    fn record(&mut self, _: &(), event: EventRef<'_, Tick>, mask: u64) {
        self.0 += black_box(event.meta.0 ^ mask);
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Consume {
    Nothing,
    ShardAndBody,
}

const SLOT_RECORDS: u64 = 2_000_000;
const SLOT_READS: u64 = 1_000_000;
const SLOT_ROUNDS: usize = 7;
const SLOT_BUDGET: usize = 1 << 30;
const SLOT_STREAMS: [usize; 4] = [1, 2, 3, 4];

fn main() {
    println!("lookups round-robin over streams that sit in different segments (2 pin slots)");
    let (mut port, stride) = slot_port();
    for streams in SLOT_STREAMS {
        println!(
            "  {streams} streams: {:.2} ns/lookup (best of {SLOT_ROUNDS})",
            best_lookups(&mut port, streams, stride)
        );
    }
    println!(
        "per delivery, one session, same thread, {RECORDS} records (best of 5, append cost subtracted)"
    );
    for batch in BATCHES {
        let appended = best_of(5, batch, Consume::Nothing);
        let delivered = best_of(5, batch, Consume::ShardAndBody);
        let ns = (delivered.saturating_sub(appended)).as_nanos() as f64 / RECORDS as f64;
        println!(
            "batch {batch:>5}: {ns:.2} ns/delivery (shard route + entry push + body pull + lookup + sink)"
        );
    }
}

fn slot_port() -> (Port<Tick>, u64) {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open::<Tick>(JournalConfig {
        budget: SLOT_BUDGET,
        ports: 1,
        ..JournalConfig::default()
    })
    .unwrap();
    writer.put(&[], Tick(0), 0);
    writer.end_sweep(SweepStats::default());
    let seqs_per_segment = (observer.retained_bytes() / RECORD_BYTES) as u64;
    for position in 1..SLOT_RECORDS {
        writer.put(&[], Tick(position), position);
    }
    writer.end_sweep(SweepStats::default());
    (ports.remove(0), seqs_per_segment)
}

fn best_lookups(port: &mut Port<Tick>, streams: usize, stride: u64) -> f64 {
    (0..SLOT_ROUNDS)
        .map(|_| lookups_across(port, streams, stride))
        .fold(f64::MAX, f64::min)
}

fn best_of(rounds: usize, batch: u64, consume: Consume) -> Duration {
    (0..rounds).map(|_| run(batch, consume)).min().unwrap()
}

fn lookups_across(port: &mut Port<Tick>, streams: usize, stride: u64) -> f64 {
    let mut next: Vec<u64> = (0..streams as u64).map(|stream| stream * stride).collect();
    let started = Instant::now();
    let mut found = 0u64;
    for turn in 0..SLOT_READS {
        let stream = (turn % streams as u64) as usize;
        if let Lookup::Found(record) = port.lookup(next[stream]) {
            found += record.seq() & 1;
            next[stream] += 1;
        }
    }
    black_box(found);
    started.elapsed().as_nanos() as f64 / SLOT_READS as f64
}

fn run(batch: u64, consume: Consume) -> Duration {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open::<Tick>(JournalConfig {
        budget: BUDGET,
        ports: 1,
        ..JournalConfig::default()
    })
    .unwrap();
    let (mut shard, opener) = Shard::new(ports.remove(0), Everyone::default());
    let mut session = opener.open((), None).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    let mut sink = Counting(0);
    let started = Instant::now();
    for first in (0..RECORDS).step_by(batch as usize) {
        for position in first..first + batch {
            writer.put(&[], Tick(position), position);
        }
        writer.end_sweep(SweepStats::default());
        if consume == Consume::ShardAndBody {
            let _ = Pin::new(&mut shard).poll(&mut cx);
            while !matches!(session.pull(&mut cx, &mut sink), Pulled::Idle) {}
        }
    }
    let elapsed = started.elapsed();
    black_box(sink.0);
    elapsed
}
