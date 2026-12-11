pub use hydrant::journal::{AttachError, Cause, Incomplete};
use {
    crate::{
        account::{AccountMeta, SCHEMA},
        suffix,
    },
    hydrant::journal::{Copied, Followed, Follower, Next, Source},
    solana_pubkey::Pubkey,
    std::{ops::Range, path::Path},
};

/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Account<'r> {
    pub slot: u64,
    pub pubkey: Pubkey,
    pub owner: Pubkey,
    pub lamports: u64,
    pub executable: bool,
    pub write_version: u64,
    pub txn_signature: Option<&'r [u8; 64]>,
    pub bank_id: u64,
    pub created_at_ns: u64,
    pub data: &'r [u8],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Received<'r> {
    Account(Account<'r>),
    Gap { cause: Cause, resume: u64 },
    Lapped { resume: u64 },
    Idle,
    Ended,
}

pub struct Receiver<S: Source<AccountMeta> = Follower<AccountMeta>> {
    source: S,
    buffer: Vec<u8>,
    floor: u64,
}

impl Receiver {
    pub fn attach(share_dir: &Path) -> Result<Self, AttachError> {
        Follower::attach(share_dir, SCHEMA).map(Self::over)
    }

    /// It blocks the calling thread until a daemon serves.
    pub fn attach_when_serving(share_dir: &Path) -> Result<Self, AttachError> {
        Follower::attach_when_serving(share_dir, SCHEMA).map(Self::over)
    }
}

impl<S: Source<AccountMeta>> Receiver<S> {
    pub fn over(source: S) -> Self {
        Self {
            source,
            buffer: Vec::new(),
            floor: 0,
        }
    }

    /// Updates below the slot are skipped until the first gap.
    pub fn seek(&mut self, slot: u64) -> Result<(), Incomplete> {
        self.floor = slot;
        self.source.seek(slot)
    }

    #[expect(clippy::should_implement_trait, reason = "next borrows the receiver")]
    pub fn next(&mut self) -> Received<'_> {
        loop {
            let stored = match self.source.next() {
                Next::Event(event) => Stored::from(&event),
                Next::Gap { cause, resume } => {
                    self.floor = 0;
                    return Received::Gap { cause, resume };
                }
                Next::Lapped { resume } => return Received::Lapped { resume },
                Next::Idle => return Received::Idle,
                Next::Ended(_) | Next::Gone => return Received::Ended,
            };
            if stored.slot >= self.floor
                && let Some(data) = self.fetch(&stored)
            {
                return self.account(&stored, data);
            }
        }
    }

    pub fn park(&mut self) {
        self.source.park();
    }

    fn fetch(&mut self, stored: &Stored) -> Option<Range<usize>> {
        let data = stored.data_range()?;
        let fetched = self.source.lend(data.start..stored.len).is_some()
            || self
                .source
                .copy_into(data.start..stored.len, &mut self.buffer)
                == Copied::Whole;
        fetched.then_some(data)
    }

    fn account(&self, stored: &Stored, data: Range<usize>) -> Received<'_> {
        let fetched = self
            .source
            .lend(data.start..stored.len)
            .unwrap_or(&self.buffer);
        let (data, suffix) = fetched.split_at(data.len());
        let suffix = suffix::decode(suffix).unwrap_or_default();
        let meta = &stored.meta;
        Received::Account(Account {
            slot: stored.slot,
            pubkey: meta.pubkey,
            owner: meta.owner,
            lamports: meta.lamports,
            executable: meta.executable(),
            write_version: suffix.write_version,
            txn_signature: suffix.txn_signature,
            bank_id: suffix.bank_id,
            created_at_ns: suffix.created_at_ns,
            data,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stored {
    pub(crate) slot: u64,
    pub(crate) meta: AccountMeta,
    pub(crate) len: usize,
}

impl From<&Followed<'_, AccountMeta>> for Stored {
    fn from(event: &Followed<'_, AccountMeta>) -> Self {
        Self {
            slot: event.position,
            meta: *event.meta,
            len: event.len,
        }
    }
}

impl Stored {
    pub(crate) fn data_range(&self) -> Option<Range<usize>> {
        let framing = self.meta.prefix_len().checked_add(self.meta.suffix_len())?;
        (framing <= self.len).then(|| self.meta.data_range(self.len))
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::suffix::captured, hydrant::journal::Parked};

    const PREFIX: u8 = 10;
    const SUFFIX: u8 = 20;

    fn stored_of(len: usize) -> Stored {
        Stored {
            slot: 7,
            meta: AccountMeta::framed_by(PREFIX, SUFFIX),
            len,
        }
    }

    #[test]
    fn the_data_range_lies_between_the_prefix_and_the_suffix_and_is_none_when_they_do_not_fit() {
        let framing = usize::from(PREFIX) + usize::from(SUFFIX);

        assert_eq!(stored_of(framing).data_range(), Some(10..10));
        assert_eq!(stored_of(framing + 5).data_range(), Some(10..15));
        assert_eq!(stored_of(framing - 1).data_range(), None);
        assert_eq!(stored_of(0).data_range(), None);
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Hands {
        Lent,
        Copied,
    }

    struct Handing {
        updates: Vec<(u64, Vec<u8>)>,
        held: Option<(u64, Vec<u8>)>,
        meta: AccountMeta,
        hands: Hands,
    }

    impl Handing {
        fn of(hands: Hands) -> Self {
            let suffix = captured::full();
            let wire = |data: &[u8]| [&[0; PREFIX as usize], data, &suffix].concat();
            Self {
                updates: vec![(SECOND_SLOT, wire(&DATA[..2])), (FIRST_SLOT, wire(&DATA))],
                held: None,
                meta: AccountMeta::framed_by(PREFIX, suffix.len() as u8),
                hands,
            }
        }

        fn held(&self, range: Range<usize>, wanted: Hands) -> Option<&[u8]> {
            let (_, wire) = self.held.as_ref().filter(|_| self.hands == wanted)?;
            wire.get(range)
        }
    }

    impl Source<AccountMeta> for Handing {
        fn next(&mut self) -> Next<'_, AccountMeta> {
            self.held = self.updates.pop();
            match &self.held {
                Some((slot, wire)) => Next::Event(Followed {
                    seq: *slot,
                    horizon: *slot,
                    position: *slot,
                    meta: &self.meta,
                    len: wire.len(),
                }),
                None => Next::Idle,
            }
        }

        fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied {
            match self.held(range, Hands::Copied) {
                Some(bytes) => {
                    out.copy_from_slice(bytes);
                    Copied::Whole
                }
                None => Copied::Refused,
            }
        }

        fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
            out.resize(range.len(), 0);
            self.copy(range, out)
        }

        fn lend(&self, range: Range<usize>) -> Option<&[u8]> {
            self.held(range, Hands::Lent)
        }

        fn park(&mut self) -> Parked {
            Parked::TimedOut
        }

        fn seek(&mut self, _slot: u64) -> Result<(), Incomplete> {
            Err(Incomplete {
                complete_from: None,
            })
        }
    }

    const FIRST_SLOT: u64 = 7;
    const SECOND_SLOT: u64 = 8;
    const DATA: [u8; 5] = [1, 2, 3, 4, 5];

    #[test]
    fn a_receiver_reads_the_same_data_and_suffix_whether_its_source_lends_or_copies() {
        for hands in [Hands::Lent, Hands::Copied] {
            let mut receiver = Receiver::over(Handing::of(hands));

            let Received::Account(account) = receiver.next() else {
                panic!("an account");
            };
            assert_eq!((account.slot, account.data), (FIRST_SLOT, &DATA[..]));
            assert_eq!(account.write_version, 0x1234_5678_9abc);
            assert_eq!(account.bank_id, 7);
            assert_eq!(account.created_at_ns, captured::CREATED_AT_NS);
            assert_eq!(account.txn_signature, Some(&[0xab; 64]));
            let Received::Account(account) = receiver.next() else {
                panic!("a second account");
            };
            assert_eq!((account.slot, account.data), (SECOND_SLOT, &DATA[..2]));
            assert_eq!(receiver.next(), Received::Idle);
        }
    }

    #[cfg(all(target_os = "linux", not(miri)))]
    mod shared {
        use {
            super::*,
            hydrant::journal::{
                Ended, JournalConfig, Lost, Observer, Opened, Port, SweepStats, Writer, open,
            },
            std::{
                fs,
                path::PathBuf,
                process,
                sync::atomic::{AtomicU32, Ordering::Relaxed},
            },
        };

        const BUDGET: usize = 2 << 20;
        const LARGEST_UPDATE: usize = 256 << 10;
        const FLOOD: u64 = 1024;
        const FLOODED_DATA: usize = 8 << 10;

        static SCRATCH: AtomicU32 = AtomicU32::new(0);

        struct Served {
            dir: PathBuf,
            writer: Option<Writer<AccountMeta>>,
            _ports: Vec<Port<AccountMeta>>,
            _observer: Observer<AccountMeta>,
        }

        impl Served {
            fn start() -> Self {
                let dir = std::env::temp_dir().join(format!(
                    "hydrant-client-only-{}-{}",
                    process::id(),
                    SCRATCH.fetch_add(1, Relaxed)
                ));
                let _ = fs::remove_dir_all(&dir);
                let Opened {
                    writer,
                    ports,
                    observer,
                    ..
                } = open::<AccountMeta>(
                    JournalConfig::default()
                        .with_budget(BUDGET)
                        .with_largest_update(LARGEST_UPDATE)
                        .with_open_drafts(1)
                        .shared_at(dir.clone(), SCHEMA)
                        .unwrap(),
                )
                .unwrap();
                Self {
                    dir,
                    writer: Some(writer),
                    _ports: ports,
                    _observer: observer,
                }
            }

            fn writer(&mut self) -> &mut Writer<AccountMeta> {
                self.writer.as_mut().unwrap()
            }

            fn put(&mut self, data: &[u8], slot: u64) {
                let suffix = captured::full();
                let wire = [data, &suffix].concat();
                let meta = AccountMeta::framed_by(0, suffix.len() as u8);
                self.writer().put(&wire, meta, slot);
                self.writer().end_sweep(SweepStats::default());
            }

            fn restart(&mut self) {
                self.writer().gap(Cause::Reconnected, Lost::Unknown);
                self.writer().end_sweep(SweepStats::default());
            }
        }

        impl Drop for Served {
            fn drop(&mut self) {
                if let Some(writer) = self.writer.take() {
                    writer.close(Ended::Shutdown);
                }
                let _ = fs::remove_dir_all(&self.dir);
            }
        }

        fn slot_of(received: Received<'_>) -> Option<u64> {
            match received {
                Received::Account(account) => Some(account.slot),
                _ => None,
            }
        }

        #[test]
        fn a_receiver_reads_the_account_data_and_the_suffix_fields_and_then_the_next_update() {
            let mut served = Served::start();
            let mut receiver = Receiver::attach(&served.dir).unwrap();
            served.put(&DATA, 7);
            served.put(&DATA[..2], 8);

            let Received::Account(account) = receiver.next() else {
                panic!("an account");
            };
            assert_eq!(account.slot, 7);
            assert_eq!(account.data, &DATA[..]);
            assert_eq!(account.write_version, 0x1234_5678_9abc);
            assert_eq!(account.bank_id, 7);
            assert_eq!(account.created_at_ns, captured::CREATED_AT_NS);
            assert_eq!(account.txn_signature, Some(&[0xab; 64]));
            let Received::Account(account) = receiver.next() else {
                panic!("a second account");
            };
            assert_eq!((account.slot, account.data), (8, &DATA[..2]));
            assert_eq!(receiver.next(), Received::Idle);
        }

        #[test]
        fn a_receiver_the_journal_outran_sees_the_lap() {
            let mut served = Served::start();
            let mut receiver = Receiver::attach(&served.dir).unwrap();
            for slot in 0..FLOOD {
                served.put(&[0; FLOODED_DATA], slot);
            }

            assert!(matches!(receiver.next(), Received::Lapped { .. }));
        }

        #[test]
        fn a_receiver_skips_updates_below_the_seek_slot_until_the_first_gap() {
            let mut served = Served::start();
            served.restart();
            for slot in [5, 9, 6, 7] {
                served.put(&DATA, slot);
            }
            let mut receiver = Receiver::attach(&served.dir).unwrap();
            receiver.seek(7).unwrap();
            served.restart();
            served.put(&DATA, 2);

            assert_eq!(slot_of(receiver.next()), Some(9));
            assert_eq!(slot_of(receiver.next()), Some(7));
            assert!(matches!(receiver.next(), Received::Gap { .. }));
            assert_eq!(slot_of(receiver.next()), Some(2));
        }
    }
}
