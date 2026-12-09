use {
    crate::{
        account_event::{AccountHeader, AccountPublisher},
        account_publisher::Sent,
        args::Load,
    },
    solana_pubkey::Pubkey,
    std::{
        thread,
        time::{Duration, Instant},
    },
};

const SPIN_WITHIN: Duration = Duration::from_micros(200);
const SLOT_EVERY: Duration = Duration::from_millis(400);
const DISTINCT_ACCOUNTS: u64 = 4096;
const FILL_BYTE: u8 = 0xAB;
const STAMP_LEN: usize = size_of::<u64>();
const MIN_STAMPED_LEN: usize = 2 * STAMP_LEN;

pub fn run(publisher: &mut AccountPublisher, load: &Load) -> Sent {
    let mut data = vec![FILL_BYTE; load.size.max(load.big_size)];
    let interval = Duration::from_secs(1) / load.rate as u32;
    let limit = load.secs.map(Duration::from_secs);
    let started = Instant::now();
    let mut sent = Sent::start();
    let mut next_big = load.big_every;
    for write_version in 0.. {
        let due = interval * write_version as u32;
        wait_until(started, due);
        if limit.is_some_and(|limit| due >= limit) {
            return sent;
        }
        let size = match next_big {
            Some(at) if due >= at => {
                next_big = load.big_every.map(|every| at + every);
                load.big_size
            }
            _ => load.size,
        };
        let header = header(write_version, due);
        let payload = &mut data[..size];
        stamp(payload, write_version);
        sent.record(publisher.publish(&header, payload), size);
    }
    sent
}

fn wait_until(started: Instant, due: Duration) {
    loop {
        let early = due.saturating_sub(started.elapsed());
        match early {
            Duration::ZERO => return,
            early if early > SPIN_WITHIN => thread::sleep(early - SPIN_WITHIN),
            _ => std::hint::spin_loop(),
        }
    }
}

fn header(write_version: u64, at: Duration) -> AccountHeader {
    let key = |salt: u8| {
        let mut bytes = [salt; 32];
        bytes[..8].copy_from_slice(&(write_version % DISTINCT_ACCOUNTS).to_le_bytes());
        Pubkey::new_from_array(bytes)
    };
    AccountHeader {
        published_at_ns: 0,
        slot: 1 + (at.as_millis() / SLOT_EVERY.as_millis()) as u64,
        bank_id: 0,
        write_version,
        pubkey: key(1),
        owner: key(2),
        lamports: 1_000_000 + write_version,
        executable: false,
        rent_epoch: 0,
        txn_signature: None,
    }
}

fn stamp(payload: &mut [u8], write_version: u64) {
    if payload.len() < MIN_STAMPED_LEN {
        return;
    }
    let stamp = write_version.to_le_bytes();
    let tail = payload.len() - STAMP_LEN;
    payload[..STAMP_LEN].copy_from_slice(&stamp);
    payload[tail..].copy_from_slice(&stamp);
}
