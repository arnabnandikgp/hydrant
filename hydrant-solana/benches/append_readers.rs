//! Times journal appends of a capture's updates while reader threads read the journal in one of four ways.
#[path = "support/mod.rs"]
mod support;

use {
    clap::{Parser, ValueEnum},
    hydrant::{
        journal::{JournalConfig, Observer, Opened, Port, Read, SweepStats, Writer, open},
        pin,
        ring::Delivery,
    },
    hydrant_solana::bench::{AccountMeta, CaptureLanes, open_reader},
    std::{
        fmt::{self, Display},
        path::{Path, PathBuf},
        sync::{Arc, Barrier},
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
};

const APPEND_BATCH: usize = 64;

#[derive(Clone, Copy, PartialEq, clap::ValueEnum)]
enum Mode {
    Full,
    Head,
    Sleep,
    Drain,
}

impl Display for Mode {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let name = self.to_possible_value().expect("every mode is listed");
        out.write_str(name.get_name())
    }
}

struct Consumed {
    records: u64,
    elapsed: Duration,
}

struct Update {
    meta: AccountMeta,
    position: u64,
    wire: Vec<u8>,
}

#[derive(Parser)]
struct Cli {
    capture: PathBuf,
    passes: usize,
    readers: usize,
    #[arg(value_enum)]
    mode: Mode,
    budget_mib: usize,
    writer_cpu: usize,
    #[arg(value_delimiter = ',', required = true)]
    reader_cpus: Vec<usize>,
}

fn main() {
    let Cli {
        capture,
        passes,
        readers,
        mode,
        budget_mib,
        writer_cpu,
        reader_cpus,
    } = support::parse();
    pin::current_thread(Some(writer_cpu));
    let mut updates = updates(&capture, passes).into_iter();

    let Opened {
        mut writer,
        ports,
        observer,
        ..
    } = open(
        JournalConfig::default()
            .with_budget(budget_mib << 20)
            .with_ports(readers),
    )
    .unwrap();
    append(&mut writer, &updates.next().unwrap());
    if mode == Mode::Drain {
        updates
            .by_ref()
            .for_each(|update| append(&mut writer, &update));
    }
    let barrier = Arc::new(Barrier::new(readers + 1));
    let spawned: Vec<_> = ports
        .into_iter()
        .enumerate()
        .map(|(index, port)| {
            spawn(
                port,
                &observer,
                &barrier,
                mode,
                reader_cpus[index % reader_cpus.len()],
            )
        })
        .collect();
    barrier.wait();
    let timed = updates.as_slice();
    let mut times = Vec::with_capacity(timed.len().div_ceil(APPEND_BATCH));
    let started = Instant::now();
    for batch in timed.chunks(APPEND_BATCH) {
        times.push(append_batch(&mut writer, batch));
    }
    writer.end_sweep(SweepStats::default());
    drop(writer);
    let elapsed = started.elapsed();
    let consumed: Vec<Consumed> = spawned.into_iter().map(|r| r.join().unwrap()).collect();
    report(&mut times, timed.len(), elapsed, &consumed, (readers, mode));
}

fn updates(capture: &Path, passes: usize) -> Vec<Update> {
    let Opened { mut writer, .. } = open::<AccountMeta>(JournalConfig::default()).unwrap();
    let mut lanes = CaptureLanes::default();
    let mut accounts = Vec::new();
    for record in open_reader(capture).unwrap() {
        let record = record.unwrap();
        lanes.accept(record.lane as usize, record.decode(), &mut writer);
        for delivery in lanes.drain() {
            if let Delivery::Update { output, .. } = &delivery {
                accounts.push(Update {
                    meta: *output.meta(),
                    position: output.position(),
                    wire: writer.wire(output).to_vec(),
                });
            }
            delivery.commit(&mut writer);
        }
    }
    (0..passes)
        .flat_map(|_| accounts.iter())
        .map(|update| Update {
            meta: update.meta,
            position: update.position,
            wire: update.wire.clone(),
        })
        .collect()
}

fn append(writer: &mut Writer<AccountMeta>, update: &Update) {
    writer.put(&update.wire, update.meta, update.position);
}

fn spawn(
    mut port: Port<AccountMeta>,
    observer: &Observer<AccountMeta>,
    barrier: &Arc<Barrier>,
    mode: Mode,
    cpu: usize,
) -> JoinHandle<Consumed> {
    let (observer, barrier) = (observer.clone(), Arc::clone(barrier));
    thread::spawn(move || {
        pin::current_thread(Some(cpu));
        let mut cursor = port.start();
        if mode == Mode::Sleep {
            port.read(&mut cursor);
        }
        barrier.wait();
        let started = Instant::now();
        let mut records = 0;
        loop {
            let read = match mode {
                Mode::Full | Mode::Drain => port.read(&mut cursor),
                Mode::Head | Mode::Sleep => match observer.ended() {
                    Some(ended) => Read::Ended(ended),
                    None => {
                        observer.head();
                        Read::Idle
                    }
                },
            };
            match read {
                Read::Record(_) => records += 1,
                Read::Lapped { .. } => {}
                Read::Idle if mode == Mode::Sleep => thread::sleep(Duration::from_millis(1)),
                Read::Idle => std::hint::spin_loop(),
                Read::Ended(_) => break,
            }
        }
        Consumed {
            records,
            elapsed: started.elapsed(),
        }
    })
}

fn append_batch(writer: &mut Writer<AccountMeta>, batch: &[Update]) -> u64 {
    let started = Instant::now();
    batch.iter().for_each(|update| append(writer, update));
    started.elapsed().as_nanos() as u64 / batch.len() as u64
}

fn report(
    times: &mut [u64],
    appended: usize,
    elapsed: Duration,
    consumed: &[Consumed],
    (readers, mode): (usize, Mode),
) {
    let rates: Vec<f64> = consumed
        .iter()
        .map(|c| c.records as f64 / c.elapsed.as_secs_f64())
        .collect();
    let reader_rate = rates.iter().sum::<f64>() / rates.len().max(1) as f64;
    print!("{readers} readers {mode} ");
    if times.is_empty() {
        println!(
            "reader records/s mean {reader_rate:.0} min {:.0}",
            rates.iter().copied().fold(f64::INFINITY, f64::min)
        );
        return;
    }
    times.sort_unstable();
    let at = |q: f64| times[((times.len() - 1) as f64 * q) as usize];
    let mean = times.iter().sum::<u64>() / times.len() as u64;
    println!(
        "appends {} p50 {} p99 {} p999 {} max {} mean {mean} ns | {:.1} ms, {:.0} appends/s | reader records/s {reader_rate:.0}",
        appended,
        at(0.5),
        at(0.99),
        at(0.999),
        times[times.len() - 1],
        elapsed.as_secs_f64() * 1e3,
        appended as f64 / elapsed.as_secs_f64(),
    );
    println!("append timing batch {APPEND_BATCH} appends per clock pair");
}
