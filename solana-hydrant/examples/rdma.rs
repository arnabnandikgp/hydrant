use {
    clap::Parser,
    rdma_hydrant::{Exporter, Pace, Remote},
    solana_hydrant::{AccountMeta, Received, Receiver},
    std::{error::Error, net::SocketAddr, path::PathBuf},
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
    },
    /// Print every account exported at ADDR, from SLOT if the journal still holds it
    Receive { addr: SocketAddr, slot: Option<u64> },
}

fn main() -> Result<(), Box<dyn Error>> {
    match Command::parse() {
        Command::Export {
            share_dir,
            addr,
            pace,
        } => Ok(Exporter::<AccountMeta>::bind(&share_dir, addr)?.serve(pace)?),
        Command::Receive { addr, slot } => receive(addr, slot),
    }
}

fn receive(addr: SocketAddr, slot: Option<u64>) -> Result<(), Box<dyn Error>> {
    let mut receiver = Receiver::over(Remote::connect(addr)?);
    if let Some(slot) = slot
        && let Err(incomplete) = receiver.seek(slot)
    {
        eprintln!("no replay: {incomplete:?}");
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
            Received::Lapped { resume } => eprintln!("lapped, resume at {resume}"),
            Received::Idle => receiver.park(),
            Received::Ended => return Ok(()),
        }
    }
}
