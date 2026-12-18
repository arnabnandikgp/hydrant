//! One producer fanning messages out to N readers: crossbeam's in-process queues, as a Geyser plugin uses them, against hydrant's journal read in the same process and from other processes, with shaq's broadcast ring as a side row.
//!
//! Each `run` is one configuration and prints one JSON line. `benches/xbeam/run.sh` runs the whole matrix in interleaved rounds. See `docs/study/hydrant-vs-crossbeam.html` for the method and the results.
//!
//! ```text
//! cargo bench --bench xbeam -- run --contender hydrant-port --mode spin --readers 2 --size 1100 --rate 8300
//! ```

mod broadcast;
mod channel;
mod child;
mod common;
mod inproc;
mod ipc;
mod journal;
mod res;

use {
    clap::{Parser, Subcommand, ValueEnum},
    common::{HEADER, Header, Hist, MEASURE, Mode, STOP, Sink, Stall, now_ns},
    std::{hint::spin_loop, path::PathBuf, time::Duration},
};

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs one configuration and prints one JSON line
    Run(RunArgs),
    /// A reader process of `hydrant-follower` (started by `run`)
    Follower(ChildArgs),
    /// A reader process of `shaq-process` (started by `run`)
    ShaqReader(ChildArgs),
    /// A reader process of `iceoryx2` and `iceoryx2-overflow` (started by `run`)
    IoxReader(ipc::IoxArgs),
    /// A reader process of `uds` (started by `run`)
    UdsReader(ChildArgs),
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum Contender {
    /// crossbeam_channel::bounded per reader, Arc<[u8]> per message
    CbChannel,
    /// crossbeam_queue::ArrayQueue per reader, Arc<[u8]> per message (spin only)
    CbArrayqueue,
    /// hydrant journal, readers are threads reading through ports
    HydrantPort,
    /// hydrant journal shared, readers are processes reading through followers (Linux)
    HydrantFollower,
    /// shaq broadcast, readers are threads
    ShaqThread,
    /// shaq broadcast, readers are processes
    ShaqProcess,
    /// tokio::sync::broadcast, Arc<[u8]> per message, readers are threads
    TokioBroadcast,
    /// disruptor crate, message copied into a preallocated slot, readers are threads polling (block sleeps between polls)
    Disruptor,
    /// bus crate, Arc<[u8]> per message, readers are threads
    Bus,
    /// iceoryx2 publish-subscribe, readers are processes; a full subscriber refuses the newest sample
    Iceoryx2,
    /// iceoryx2 publish-subscribe with safe overflow, readers are processes; a full subscriber loses its oldest sample
    Iceoryx2Overflow,
    /// one Unix stream socket per reader process, the producer writes each message once per socket
    Uds,
}

impl Contender {
    fn name(self) -> &'static str {
        match self {
            Self::CbChannel => "cb-channel",
            Self::CbArrayqueue => "cb-arrayqueue",
            Self::HydrantPort => "hydrant-port",
            Self::HydrantFollower => "hydrant-follower",
            Self::ShaqThread => "shaq-thread",
            Self::ShaqProcess => "shaq-process",
            Self::TokioBroadcast => "tokio-broadcast",
            Self::Disruptor => "disruptor",
            Self::Bus => "bus",
            Self::Iceoryx2 => "iceoryx2",
            Self::Iceoryx2Overflow => "iceoryx2-overflow",
            Self::Uds => "uds",
        }
    }
}

#[derive(clap::Args)]
struct RunArgs {
    #[arg(long, value_enum)]
    contender: Contender,
    #[arg(long, value_enum, default_value = "spin")]
    mode: Mode,
    #[arg(long, default_value_t = 1)]
    readers: usize,
    /// Message size in bytes
    #[arg(long, default_value_t = 1100)]
    size: usize,
    /// Messages per second, 0 for as fast as the slowest reader allows
    #[arg(long, default_value_t = 8300)]
    rate: u64,
    /// Measured seconds, after the warm-up
    #[arg(long, default_value_t = 2.0)]
    secs: f64,
    /// Least warm-up seconds, not measured; the warm-up also lasts until the queue's memory was written over once and a half
    #[arg(long, default_value_t = 0.5)]
    warm: f64,
    /// Messages each queue holds
    #[arg(long, default_value_t = 4096)]
    capacity: usize,
    /// Round number, copied to the output
    #[arg(long, default_value_t = 0)]
    round: u32,
    /// At a paced rate, wait out a full queue instead of dropping
    #[arg(long)]
    lossless: bool,
    /// This reader stops reading for --stall-ms once it reaches --stall-at-ms into the measured window
    #[arg(long)]
    stall_reader: Option<usize>,
    #[arg(long, default_value_t = 1000)]
    stall_at_ms: u64,
    #[arg(long, default_value_t = 2000)]
    stall_ms: u64,
    #[arg(long, default_value_t = 8)]
    producer_cpu: usize,
    /// Reader CPUs, assigned round robin
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "9,10,11,12,13,14,15,25,26,27,28,29,30,31"
    )]
    reader_cpus: Vec<usize>,
    /// Pin no thread
    #[arg(long)]
    no_pin: bool,
    /// Also measure CPU time and memory over the measured window (adds `cpu` and `mem`), sampling from a thread on --sampler-cpu
    #[arg(long)]
    resources: bool,
    /// The CPU of the `--resources` sampler: by default the producer core's other hardware thread, which no reader uses
    #[arg(long, default_value_t = 24)]
    sampler_cpu: usize,
}

#[derive(clap::Args)]
struct ChildArgs {
    #[arg(long)]
    path: PathBuf,
    #[arg(long, value_enum)]
    mode: Mode,
    #[arg(long)]
    cpu: Option<usize>,
    #[arg(long)]
    stall_at_ms: Option<u64>,
    #[arg(long, default_value_t = 0)]
    stall_ms: u64,
}

impl ChildArgs {
    fn stall(&self) -> Option<Stall> {
        self.stall_at_ms.map(|after| Stall {
            after: Duration::from_millis(after),
            pause: Duration::from_millis(self.stall_ms),
        })
    }
}

fn main() {
    let cli = Cli::parse_from(std::env::args().filter(|arg| arg != "--bench"));
    match cli.command {
        Command::Run(args) => run(&args),
        Command::Follower(args) => {
            journal::follower_main(&args.path, args.mode, args.cpu, args.stall())
        }
        Command::ShaqReader(args) => {
            broadcast::reader_main(&args.path, args.mode, args.cpu, args.stall())
        }
        Command::IoxReader(args) => ipc::iox_reader_main(&args),
        Command::UdsReader(args) => {
            ipc::uds_reader_main(&args.path, args.mode, args.cpu, args.stall())
        }
    }
}

/// The warm-up runs at the measured rate or faster, at most this many messages a second and this many bytes, so that a slow measured rate does not make it long.
const WARM_RATE: f64 = 200_000.0;
const WARM_BYTES_PER_SECOND: f64 = 2e9;
/// The pause between the warm-up and the measured window, for the readers to drain what the warm-up queued.
const DRAIN_NS: u64 = 50_000_000;

fn clock_overhead() -> u64 {
    let mut hist = Hist::new();
    for _ in 0..100_000 {
        let start = now_ns();
        hist.add(now_ns() - start);
    }
    hist.quantile(0.5)
}

fn run(args: &RunArgs) {
    let pin = |cpu| (!args.no_pin).then_some(cpu);
    if !args.no_pin {
        common::allow_cpus(&args.reader_cpus);
    }
    let cpus: Vec<Option<usize>> = (0..args.readers)
        .map(|index| pin(args.reader_cpus[index % args.reader_cpus.len()]))
        .collect();
    let warm_ns = (args.warm * 1e9) as u64;
    let period = match args.rate {
        0 => 0.0,
        rate => 1e9 / rate as f64,
    };
    let stall: Vec<Option<Stall>> = (0..args.readers)
        .map(|index| {
            (args.stall_reader == Some(index)).then(|| Stall {
                after: Duration::from_millis(args.stall_at_ms),
                pause: Duration::from_millis(args.stall_ms),
            })
        })
        .collect();
    let size = args.size.max(HEADER);
    let (cap, mode) = (args.capacity, args.mode);
    // the bench's own buffers exist before the baseline of `--resources`, so its memory is the contender's alone
    let mut msg: Vec<u8> = (0..size).map(|at| (at * 31 + 7) as u8).collect();
    let mut producer = Hist::new();
    let mut resources = args
        .resources
        .then(|| res::Resources::new(pin(args.sampler_cpu)));
    let mut budget = 0;
    let mut sink: Box<dyn Sink> = match args.contender {
        Contender::CbChannel => Box::new(channel::Channel::new(&cpus, mode, cap, &stall)),
        Contender::CbArrayqueue => {
            assert_eq!(mode, Mode::Spin, "ArrayQueue has no blocking pop");
            Box::new(channel::Queue::new(&cpus, cap, &stall))
        }
        Contender::HydrantPort => {
            let ports = journal::Ports::new(&cpus, mode, size, cap, &stall);
            budget = ports.budget;
            Box::new(ports)
        }
        Contender::HydrantFollower => {
            let followers = journal::Followers::new(&cpus, mode, size, cap, &stall);
            budget = followers.budget;
            Box::new(followers)
        }
        Contender::ShaqThread => Box::new(broadcast::Threads::new(&cpus, mode, size, cap, &stall)),
        Contender::ShaqProcess => {
            Box::new(broadcast::Processes::new(&cpus, mode, size, cap, &stall))
        }
        Contender::TokioBroadcast => {
            Box::new(inproc::TokioBroadcast::new(&cpus, mode, cap, &stall))
        }
        Contender::Disruptor => Box::new(inproc::Disruptor::new(&cpus, mode, size, cap, &stall)),
        Contender::Bus => Box::new(inproc::Bus::new(&cpus, mode, cap, &stall)),
        Contender::Iceoryx2 | Contender::Iceoryx2Overflow => Box::new(ipc::Iceoryx2::new(
            &cpus,
            mode,
            size,
            cap,
            &stall,
            args.contender == Contender::Iceoryx2Overflow,
        )),
        Contender::Uds => Box::new(ipc::Uds::new(&cpus, mode, size, cap, &stall)),
    };

    hydrant::pin::current_thread(pin(args.producer_cpu));
    let lossless = args.lossless || args.rate == 0;
    let footprint = sink.footprint();
    let warm_messages = (footprint * 3 / 2).div_ceil(size) as u64;
    let measured_ns = (args.secs * 1e9) as u64;
    let warm_period = match args.rate {
        0 => 0.0,
        rate => 1e9 / (rate as f64).max((WARM_BYTES_PER_SECOND / size as f64).min(WARM_RATE)),
    };
    let mut pace_ns = 0u64;
    let mut dropped = 0u64;
    let (mut first, mut last) = (0u64, 0u64);
    let mut seq = 0u64;
    let mut measuring = false;
    let start = now_ns();
    let mut due = start as f64;
    loop {
        let mut now = now_ns();
        if !measuring && now >= start + warm_ns && seq >= warm_messages {
            measuring = true;
            let drained = now + DRAIN_NS;
            while now_ns() < drained {
                spin_loop();
            }
            if let Some(resources) = &mut resources {
                resources.start(Duration::from_nanos(measured_ns));
            }
            now = now_ns();
            due = now as f64;
        }
        let pace = if measuring { period } else { warm_period };
        if pace > 0.0 {
            let waited = now;
            while (now as f64) < due {
                spin_loop();
                now = now_ns();
            }
            if measuring {
                pace_ns += now - waited;
            }
            due += pace;
        }
        if measuring && producer.count > 0 && now >= first + measured_ns {
            break;
        }
        let sent = now_ns();
        Header {
            sent,
            seq,
            flags: if measuring { MEASURE } else { 0 },
        }
        .write(&mut msg);
        let missed = sink.publish(&msg, lossless || !measuring);
        let done = now_ns();
        if measuring {
            if producer.count == 0 {
                first = sent;
            }
            last = done;
            producer.add(done - sent);
            dropped += missed;
        }
        seq += 1;
    }
    let usage = resources
        .as_mut()
        .map(|resources| format!(",{}", resources.end(producer.count, pace_ns)))
        .unwrap_or_default();
    let drops = sink.drops();
    Header {
        sent: now_ns(),
        seq,
        flags: STOP,
    }
    .write(&mut msg);
    let tallies = sink.finish(&msg);

    let window = (last - first).max(1) as f64 / 1e9;
    let mut latency = Hist::new();
    tallies.iter().for_each(|tally| latency.merge(&tally.lat));
    let readers: Vec<String> = tallies
        .iter()
        .zip(&drops)
        .map(|(tally, drops)| {
            format!(
                "{{\"received\":{},\"missed\":{},\"lapped\":{},\"dropped_at_publish\":{},\"lat\":{}}}",
                tally.received,
                tally.missed,
                tally.lapped,
                drops,
                tally.lat.json()
            )
        })
        .collect();
    println!(
        "{{\"contender\":\"{}\",\"mode\":\"{}\",\"readers\":{},\"size\":{},\"rate\":{},\"round\":{},\"lossless\":{},\"capacity\":{},\"budget\":{},\"cells\":{},\"footprint\":{},\"warm_messages\":{},\"clock_ns\":{},\"sent\":{},\"window_s\":{:.4},\"achieved\":{:.1},\"dropped\":{},\"producer\":{},\"lat\":{},\"per_reader\":[{}]{}}}",
        args.contender.name(),
        mode.name(),
        args.readers,
        size,
        args.rate,
        args.round,
        lossless,
        cap,
        budget,
        broadcast::cells_for(size),
        footprint,
        warm_messages,
        clock_overhead(),
        producer.count,
        window,
        producer.count as f64 / window,
        dropped,
        producer.json(),
        latency.json(),
        readers.join(","),
        usage
    );
}
