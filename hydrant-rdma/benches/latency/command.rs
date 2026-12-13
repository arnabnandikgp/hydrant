use {
    crate::{
        daemon, export,
        follow::{self, Plan},
        many::{self, Fleet},
    },
    clap::{Parser, Subcommand},
    hydrant_rdma::Pace,
    std::{error::Error, net::SocketAddr, path::PathBuf},
};

#[derive(Parser)]
#[command(about = "Latency from publish to a whole payload copied out, same box and over RDMA")]
pub struct Bench {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Share a journal at DIR and publish RATE events per second for SECONDS, stamping each before it is written
    Daemon {
        dir: PathBuf,
        rate: u64,
        seconds: u64,
        #[arg(long)]
        cpu: usize,
        /// MiB of memory the payloads are taken from in rotation; keep it larger than the last-level cache so each write copies bytes that are not cached
        #[arg(long, default_value_t = 512)]
        source_mib: usize,
    },
    /// Export the journal at DIR to RDMA followers connecting on ADDR, spinning or parking when idle
    Export {
        dir: PathBuf,
        addr: SocketAddr,
        #[arg(value_name = "spin|park")]
        pace: Pace,
        #[arg(long)]
        cpu: usize,
    },
    /// Follow the journal at DIR from this machine
    FollowRing {
        dir: PathBuf,
        #[command(flatten)]
        plan: Plan,
    },
    /// Follow the journal exported at ADDR through the landing ring the exporter writes into
    FollowRdma {
        addr: SocketAddr,
        #[command(flatten)]
        plan: Plan,
    },
    /// Attach many remote readers to the exporter at ADDR on a few threads, each copying every frame out of its ring once unless told to read metadata only, and counting events, gaps and laps per reader
    FollowMany {
        addr: SocketAddr,
        #[command(flatten)]
        fleet: Fleet,
    },
}

impl Bench {
    pub fn run(self) -> Result<(), Box<dyn Error>> {
        match self.command {
            Command::Daemon {
                dir,
                rate,
                seconds,
                cpu,
                source_mib,
            } => daemon::run(&dir, rate, seconds, cpu, source_mib),
            Command::Export {
                dir,
                addr,
                pace,
                cpu,
            } => export::run(&dir, addr, pace, cpu),
            Command::FollowRing { dir, plan } => follow::ring(&dir, &plan),
            Command::FollowRdma { addr, plan } => follow::rdma(addr, &plan),
            Command::FollowMany { addr, fleet } => many::run(addr, &fleet),
        }
    }
}
