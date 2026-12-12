//! Measures the memory 1,000 idle sessions of one shard take, against a limit of 4 MiB.
use {
    hydrant::{
        journal::{EventRef, JournalConfig, Opened, SweepStats, open},
        shard::{Pulled, Shard, Sink},
    },
    solana_hydrant::{
        account_event::AccountHeader,
        bench::{AccountMeta, Routes, Subscription, framed},
    },
    solana_pubkey::Pubkey,
    std::{
        future::Future,
        pin::Pin,
        task::{Context, Waker},
    },
};

const SESSIONS: usize = 1_000;
const LIMIT_BYTES: usize = 4 << 20;
const BUDGET: usize = 256 << 20;

struct Discard(usize);

impl Sink<Routes> for Discard {
    fn is_full(&self) -> bool {
        false
    }

    fn record(&mut self, _: &Subscription, _: EventRef<'_, AccountMeta>, _: u64) {
        self.0 += 1;
    }
}

fn main() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open::<AccountMeta>(JournalConfig::default().with_budget(BUDGET).with_ports(1)).unwrap();
    let (mut shard, opener) = Shard::new(ports.remove(0), Routes::default());
    let mut cx = Context::from_waker(Waker::noop());
    append(&mut writer, 1);
    writer.end_sweep(SweepStats::default());
    let _ = Pin::new(&mut shard).poll(&mut cx);
    let mut warm = opener.open(Subscription::everything(), None).unwrap();
    let mut sink = Discard(0);
    warm.pull(&mut cx, &mut sink);
    drop(warm);

    let before = peak_rss_bytes();
    let mut sessions: Vec<_> = (0..SESSIONS)
        .map(|_| opener.open(Subscription::everything(), None).unwrap())
        .collect();
    append(&mut writer, 2);
    writer.end_sweep(SweepStats::default());
    let _ = Pin::new(&mut shard).poll(&mut cx);
    for session in &mut sessions {
        assert_eq!(session.pull(&mut cx, &mut sink), Pulled::Idle);
    }
    let grown = peak_rss_bytes().saturating_sub(before);

    println!(
        "{SESSIONS} idle sessions, each opened, fed one record and drained: peak RSS growth {:.2} MiB ({:.0} bytes each), delivered {}",
        grown as f64 / (1 << 20) as f64,
        grown as f64 / SESSIONS as f64,
        sink.0
    );
    println!(
        "pass criterion: at most {} MiB: {}",
        LIMIT_BYTES >> 20,
        if grown <= LIMIT_BYTES {
            "met"
        } else {
            "NOT met"
        }
    );
}

fn append(writer: &mut hydrant::journal::Writer<AccountMeta>, slot: u64) {
    let header = AccountHeader {
        published_at_ns: 0,
        slot,
        bank_id: 0,
        write_version: slot,
        pubkey: Pubkey::new_from_array([slot as u8; 32]),
        owner: Pubkey::new_from_array([7; 32]),
        lamports: 1,
        executable: false,
        rent_epoch: 0,
        txn_signature: None,
    };
    let (meta, wire) = framed(&header, &[0; 200]);
    writer.put(&wire, meta, slot);
}

fn peak_rss_bytes() -> usize {
    // SAFETY: getrusage writes a plain-old-data struct we own
    let usage = unsafe {
        let mut usage = std::mem::zeroed::<libc::rusage>();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    let units = if cfg!(target_os = "macos") { 1 } else { 1024 };
    usage.ru_maxrss as usize * units
}
