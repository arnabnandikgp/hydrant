//! Stands in for a validator: publishes one small account update every 100 ms into the events directory given.
use {
    clap::Parser,
    solana_hydrant::{AccountHeader, AccountPublisher},
    solana_pubkey::Pubkey,
    std::{error::Error, path::PathBuf, thread, time::Duration},
};

const PUBLISH_PERIOD: Duration = Duration::from_millis(100);
const PUBKEY: Pubkey = Pubkey::new_from_array([1; 32]);
const OWNER: Pubkey = Pubkey::new_from_array([2; 32]);
const LAMPORTS: u64 = 1_000_000;
const DATA: &[u8] = b"account data";

#[derive(Parser)]
struct Args {
    events_dir: PathBuf,
}

fn main() -> Result<(), Box<dyn Error>> {
    if !cfg!(target_os = "linux") {
        eprintln!("warning: the event system is a no-op off Linux; nothing reaches a reader");
    }
    let args = Args::parse();
    let mut publisher = AccountPublisher::create(&args.events_dir)?;
    for slot in 0..u64::MAX {
        publisher.publish(&header(slot), DATA).ok();
        thread::sleep(PUBLISH_PERIOD);
    }
    Ok(())
}

fn header(slot: u64) -> AccountHeader {
    AccountHeader {
        published_at_ns: 0,
        slot,
        bank_id: 0,
        write_version: slot,
        pubkey: PUBKEY,
        owner: OWNER,
        lamports: LAMPORTS,
        executable: false,
        rent_epoch: 0,
        txn_signature: None,
    }
}
