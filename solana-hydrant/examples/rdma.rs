//! `export` serves the journal a daemon shares to readers on other machines over RDMA, and `receive` prints every account update exported at an address.
use {
    clap::Parser,
    hydrant_rdma::{Exporter, Pace, Remote, Secret},
    solana_hydrant::{AccountMeta, Received, Receiver},
    std::{
        error::Error,
        io,
        net::SocketAddr,
        path::{Path, PathBuf},
    },
};

#[derive(Parser)]
enum Command {
    /// Export the journal a daemon serves in SHARE_DIR to readers connecting on ADDR
    Export {
        share_dir: PathBuf,
        addr: SocketAddr,
        /// Spin for the lowest latency, or park when idle to give the core up
        #[arg(value_name = "spin|park", default_value = "park")]
        pace: Pace,
        /// File of 64 hex characters or 32 bytes that every reader must prove it holds
        #[arg(long)]
        secret_file: Option<PathBuf>,
    },
    /// Print every account exported at ADDR, from SLOT if the journal still holds it
    Receive {
        addr: SocketAddr,
        slot: Option<u64>,
        /// File of the secret the exporter was given, to prove it and to make the exporter prove it
        #[arg(long)]
        secret_file: Option<PathBuf>,
    },
}

fn main() -> Result<(), Box<dyn Error>> {
    match Command::parse() {
        Command::Export {
            share_dir,
            addr,
            pace,
            secret_file,
        } => export(&share_dir, addr, pace, secret(secret_file)?),
        Command::Receive {
            addr,
            slot,
            secret_file,
        } => receive(addr, slot, secret(secret_file)?),
    }
}

fn secret(file: Option<PathBuf>) -> io::Result<Option<Secret>> {
    file.map(Secret::from_file).transpose()
}

fn export(
    share_dir: &Path,
    addr: SocketAddr,
    pace: Pace,
    secret: Option<Secret>,
) -> Result<(), Box<dyn Error>> {
    let mut binding = Exporter::<AccountMeta>::binding(share_dir);
    if let Some(secret) = &secret {
        binding = binding.secret(secret);
    }
    Ok(binding.bind(addr)?.serve(pace)?)
}

fn receive(
    addr: SocketAddr,
    slot: Option<u64>,
    secret: Option<Secret>,
) -> Result<(), Box<dyn Error>> {
    let mut dialing = Remote::<AccountMeta>::dialing(addr);
    if let Some(secret) = &secret {
        dialing = dialing.secret(secret);
    }
    let mut receiver = Receiver::over(dialing.connect()?);
    if let Some(slot) = slot
        && let Err(incomplete) = receiver.seek(slot)
    {
        eprintln!("no replay from slot {slot}, printing every update from here on: {incomplete:?}");
    }
    loop {
        match receiver.next() {
            Received::Account(account) => println!(
                "{} {} {} {}",
                account.pubkey,
                account.slot,
                account.write_version,
                account.data.len()
            ),
            Received::Gap { cause, resume } => eprintln!("lost {cause:?}, resume at {resume}"),
            Received::Lapped { resume: Some(slot) } => eprintln!("lapped, resume at {slot}"),
            Received::Lapped { resume: None } => eprintln!("lapped, no slot to resume from"),
            Received::Idle => receiver.park(),
            Received::Ended => return Ok(()),
        }
    }
}
