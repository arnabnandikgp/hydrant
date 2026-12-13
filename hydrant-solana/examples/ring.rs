//! Prints every account update from the journal a daemon shares on this machine, from a slot if one is given.
use {
    clap::Parser,
    hydrant_solana::{Received, Receiver},
    std::{
        error::Error,
        path::{Path, PathBuf},
    },
};

#[derive(Parser)]
struct Args {
    share_dir: PathBuf,
    slot: Option<u64>,
}

fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    receive(&args.share_dir, args.slot)
}

fn receive(share_dir: &Path, slot: Option<u64>) -> Result<(), Box<dyn Error>> {
    let mut receiver = Receiver::attach_when_serving(share_dir)?;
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
