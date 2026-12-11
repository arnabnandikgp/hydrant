use {
    hydrant::journal::{JournalConfig, Opened, Port, Read, SweepStats, Watched, open},
    std::{
        future::poll_fn,
        sync::{
            Arc,
            atomic::{
                AtomicBool,
                Ordering::{Acquire, Relaxed, Release},
            },
        },
        task::Poll,
        thread,
        time::{Duration, Instant},
    },
};

const PARKED_COUNTS: [usize; 5] = [1, 4, 8, 16, 64];
const ROUNDS: usize = 2_000;
const SETTLE: Duration = Duration::from_micros(50);
const BUDGET: usize = 256 << 20;

#[derive(Clone, Copy)]
struct Tick;

struct Shared {
    parked: Vec<AtomicBool>,
    stop: AtomicBool,
}

fn main() {
    let single = pump_time_per_publication(1);
    println!("1 parked port: {single:.0} ns per publication on the pump (one wake)");
    for parked in PARKED_COUNTS.into_iter().skip(1) {
        let spent = pump_time_per_publication(parked);
        println!(
            "{parked} parked ports: {spent:.0} ns per publication on the pump = {:.2}x one wake",
            spent / single
        );
    }
}

fn pump_time_per_publication(parked: usize) -> f64 {
    let Opened {
        mut writer, ports, ..
    } = open::<Tick>(
        JournalConfig::default()
            .with_budget(BUDGET)
            .with_ports(parked),
    )
    .unwrap();
    let shared = Arc::new(Shared {
        parked: (0..parked).map(|_| AtomicBool::new(false)).collect(),
        stop: AtomicBool::new(false),
    });
    let threads: Vec<_> = ports
        .into_iter()
        .enumerate()
        .map(|(index, port)| serve(port, index, Arc::clone(&shared)))
        .collect();
    let mut spent = Duration::ZERO;
    for _ in 0..ROUNDS {
        while !shared.parked.iter().all(|flag| flag.load(Acquire)) {
            std::hint::spin_loop();
        }
        thread::sleep(SETTLE);
        shared
            .parked
            .iter()
            .for_each(|flag| flag.store(false, Relaxed));
        let started = Instant::now();
        writer.put(&[], Tick, 0);
        spent += started.elapsed();
    }
    writer.end_sweep(SweepStats::default());
    drop(writer);
    threads
        .into_iter()
        .for_each(|thread| thread.join().unwrap());
    spent.as_nanos() as f64 / ROUNDS as f64
}

fn serve(mut port: Port<Tick>, index: usize, shared: Arc<Shared>) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut cursor = port.start();
        runtime.block_on(poll_fn(move |cx| {
            port.relay();
            loop {
                match port.read(&mut cursor) {
                    Read::Record(_) => {}
                    Read::Ended(_) => return Poll::Ready(()),
                    Read::Lapped { .. } => panic!("the bench journal must not evict"),
                    Read::Idle => match port.watch(cx, cursor) {
                        Watched::Ready => {}
                        Watched::Parked if shared.stop.load(Acquire) => return Poll::Ready(()),
                        Watched::Parked => {
                            shared.parked[index].store(true, Release);
                            return Poll::Pending;
                        }
                    },
                }
            }
        }));
    })
}
