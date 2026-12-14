//! Reading the daemon's account updates without gRPC: from the journal it shares on the same machine, or from any other [`Source`] of that journal.
//!
//! [`Receiver::attach`] opens the directory the daemon was given as `--shared-ring`. [`Receiver::over`] takes a source built elsewhere, such as the `Remote` of `hydrant-rdma` on another machine.
//! The daemon never waits for a receiver: one that falls a whole journal behind is told so with [`Received::Lapped`] and reads on from the oldest update kept.
pub use hydrant::journal::{AttachError, Cause, Incomplete, NO_COMPLETE_REPLAY};
use {
    crate::{
        account::{AccountMeta, SCHEMA},
        suffix,
    },
    hydrant::journal::{Copied, Followed, Follower, Next, Source},
    solana_pubkey::Pubkey,
    std::{ops::Range, path::Path},
};

/// One account update, borrowed from the [`Receiver`] until its next call.
/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Account<'r> {
    /// The slot the account was written in.
    pub slot: u64,
    /// The account's address.
    pub pubkey: Pubkey,
    /// The program that owns the account.
    pub owner: Pubkey,
    /// The account's balance in lamports.
    pub lamports: u64,
    /// Whether the account holds a program.
    pub executable: bool,
    /// The validator's write version of this write. Compare it only among updates of one `bank_id`.
    pub write_version: u64,
    /// The signature of the transaction that caused the write, `None` when no transaction did.
    pub txn_signature: Option<&'r [u8; 64]>,
    /// The id of the bank that wrote the account.
    pub bank_id: u64,
    /// The wall-clock time of the update in nanoseconds since the Unix epoch, which the daemon derives from the validator's publish stamp.
    pub created_at_ns: u64,
    /// The account data, whole.
    pub data: &'r [u8],
}

/// What [`Receiver::next`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Received<'r> {
    /// The next account update.
    Account(Account<'r>),
    /// Updates were lost before the daemon could journal them, or one is in the journal and this receiver cannot read it, which is of cause [`Cause::Abandoned`]. The receiver reads on after the gap.
    Gap {
        /// Why they were lost.
        cause: Cause,
        /// The slot to replay from to miss nothing that follows the gap.
        resume: u64,
    },
    /// The journal evicted updates this receiver had not read yet, or, over RDMA, the receiver's own landing ring was overrun. It reads on from the oldest update still held, and like a gap the lap ends the floor of a [`Receiver::seek`].
    Lapped {
        /// Where the source resumes, or `None` when it names nothing.
        ///
        /// - From a journal on this machine: the lowest position from which the journal still holds every update, the one [`Receiver::seek`] can replay from. It is the `complete_from` of an [`Incomplete`], read at the lap: at [`NO_COMPLETE_REPLAY`] no replay is complete.
        /// - Over RDMA, when the exporter lapped the journal: the same floor as the exporter read it.
        /// - Over RDMA, when the reader's own landing ring was overrun: the position of the next update it receives, not a replay floor; an update at position 0 reads as `None`.
        resume: Option<u64>,
    },
    /// Nothing new yet. Call [`Receiver::next`] again to spin, or [`Receiver::park`] to sleep until there may be.
    Idle,
    /// The daemon closed the journal or exited: no update follows, and a new receiver has to attach to the next daemon.
    Ended,
}

/// Reads account updates from a [`Source`] of the daemon's journal: by default the journal a daemon on the same machine shares.
///
/// It starts at the newest update unless [`seek`](Self::seek) moves it back. The daemon never waits for a receiver.
pub struct Receiver<S: Source<AccountMeta> = Follower<AccountMeta>> {
    source: S,
    buffer: Vec<u8>,
    floor: u64,
}

impl Receiver {
    /// Attaches to the journal a daemon shares in `share_dir`, the directory it was given as `--shared-ring`.
    ///
    /// # Errors
    ///
    /// [`AttachError::NotServing`] when no daemon serves there, [`AttachError::Mismatch`] when the journal is of another format or schema, and [`AttachError::Io`] otherwise.
    /// Off Linux it is always [`AttachError::Io`] of kind `Unsupported`: the shared journal is Linux only.
    pub fn attach(share_dir: &Path) -> Result<Self, AttachError> {
        Follower::attach(share_dir, SCHEMA).map(Self::over)
    }

    /// As [`attach`](Self::attach), but while no daemon serves there it tries again every 20 ms. Any other error is returned at once.
    /// It blocks the calling thread until a daemon serves.
    pub fn attach_when_serving(share_dir: &Path) -> Result<Self, AttachError> {
        Follower::attach_when_serving(share_dir, SCHEMA).map(Self::over)
    }
}

impl<S: Source<AccountMeta>> Receiver<S> {
    /// A receiver over a source that is already connected, starting where the source stands.
    pub fn over(source: S) -> Self {
        Self {
            source,
            buffer: Vec::new(),
            floor: 0,
        }
    }

    /// Moves back to replay from `slot`, if the journal still holds every update from that slot on.
    ///
    /// On `Ok` the slot becomes the floor, in place of the floor of an earlier seek: updates below it are skipped until the first gap or lap.
    /// On `Incomplete` nothing changes. The receiver reads on from where it stood, skips what it skipped before and no more, and `complete_from` is the lowest slot a replay can start at, if there is one.
    pub fn seek(&mut self, slot: u64) -> Result<(), Incomplete> {
        self.source.seek(slot)?;
        self.floor = slot;
        Ok(())
    }

    /// The next update, or why there is none. It never blocks.
    ///
    /// The account borrows the receiver until the next call. No update at or above the floor of a [`seek`](Self::seek) is passed over in silence:
    ///
    /// - An update the journal evicted during the copy is not returned: the call goes on to what follows, which is the `Lapped` that reports it, or `Ended` when the journal could not be read.
    /// - An update whose framing does not fit its payload, or whose copy the source refuses, is returned as a `Gap` of cause [`Cause::Abandoned`] that resumes one past the highest slot journaled up to it, and like any gap it ends the floor.
    #[expect(clippy::should_implement_trait, reason = "next borrows the receiver")]
    pub fn next(&mut self) -> Received<'_> {
        loop {
            let stored = match self.source.next() {
                Next::Event(event) => Stored::from(&event),
                Next::Gap { cause, resume } => {
                    self.floor = 0;
                    return Received::Gap { cause, resume };
                }
                Next::Lapped { resume } => {
                    self.floor = 0;
                    return Received::Lapped { resume };
                }
                Next::Idle => return Received::Idle,
                Next::Ended(_) | Next::Gone => return Received::Ended,
            };
            if stored.slot < self.floor {
                continue;
            }
            match self.fetch(&stored) {
                Ok(data) => return self.account(&stored, data),
                Err(Copied::Refused) => return self.unreadable(&stored),
                Err(_) => {}
            }
        }
    }

    /// Gives the core up until the source may have something new, for a bounded time: 20 ms on the shared journal.
    pub fn park(&mut self) {
        self.source.park();
    }

    fn fetch(&mut self, stored: &Stored) -> Result<Range<usize>, Copied> {
        let data = stored.data_range().ok_or(Copied::Refused)?;
        if self.source.lend(data.start..stored.len).is_some() {
            return Ok(data);
        }
        match self
            .source
            .copy_into(data.start..stored.len, &mut self.buffer)
        {
            Copied::Whole => Ok(data),
            failed => Err(failed),
        }
    }

    // the update is in the journal and this receiver cannot have it: the loss is reported as the gap the journal itself writes for an update it lost
    #[cold]
    fn unreadable(&mut self, stored: &Stored) -> Received<'_> {
        self.floor = 0;
        Received::Gap {
            cause: Cause::Abandoned,
            resume: stored.horizon.saturating_add(1),
        }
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
    pub(crate) horizon: u64,
    pub(crate) meta: AccountMeta,
    pub(crate) len: usize,
}

impl From<&Followed<'_, AccountMeta>> for Stored {
    fn from(event: &Followed<'_, AccountMeta>) -> Self {
        Self {
            slot: event.position,
            horizon: event.horizon,
            meta: *event.meta,
            len: event.len,
        }
    }
}

impl Stored {
    pub(crate) fn data_range(&self) -> Option<Range<usize>> {
        self.meta.data_range(self.len)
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
            horizon: 7,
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
        refused: Option<u64>,
    }

    fn wire(data: &[u8]) -> Vec<u8> {
        [&[0; PREFIX as usize], data, &captured::full()].concat()
    }

    impl Handing {
        fn of(hands: Hands) -> Self {
            Self::in_order(
                hands,
                [(FIRST_SLOT, wire(&DATA)), (SECOND_SLOT, wire(&DATA[..2]))],
            )
        }

        /// A source that hands the updates in order.
        fn in_order(hands: Hands, updates: impl IntoIterator<Item = (u64, Vec<u8>)>) -> Self {
            let mut updates: Vec<_> = updates.into_iter().collect();
            updates.reverse();
            Self {
                updates,
                held: None,
                meta: AccountMeta::framed_by(PREFIX, captured::full().len() as u8),
                hands,
                refused: None,
            }
        }

        /// As it is, refusing to lend or copy the payload of the update of `slot`.
        fn refusing(self, slot: u64) -> Self {
            Self {
                refused: Some(slot),
                ..self
            }
        }

        fn held(&self, range: Range<usize>, wanted: Hands) -> Option<&[u8]> {
            let (slot, wire) = self.held.as_ref().filter(|_| self.hands == wanted)?;
            match self.refused == Some(*slot) {
                true => None,
                false => wire.get(range),
            }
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

    #[test]
    fn a_receiver_whose_seek_is_refused_skips_no_update_below_the_slot_it_asked_for() {
        for hands in [Hands::Lent, Hands::Copied] {
            let mut receiver = Receiver::over(Handing::of(hands));

            let refused = receiver.seek(SECOND_SLOT);

            assert!(refused.is_err());
            assert_eq!(slot_of(receiver.next()), Some(FIRST_SLOT));
            assert_eq!(slot_of(receiver.next()), Some(SECOND_SLOT));
        }
    }

    struct Lapping(Vec<Option<u64>>);

    impl Source<AccountMeta> for Lapping {
        fn next(&mut self) -> Next<'_, AccountMeta> {
            match self.0.pop() {
                Some(resume) => Next::Lapped { resume },
                None => Next::Idle,
            }
        }

        fn copy(&mut self, _range: Range<usize>, _out: &mut [u8]) -> Copied {
            Copied::Refused
        }

        fn copy_into(&mut self, _range: Range<usize>, _out: &mut Vec<u8>) -> Copied {
            Copied::Refused
        }

        fn park(&mut self) -> Parked {
            Parked::TimedOut
        }

        fn seek(&mut self, _slot: u64) -> Result<(), Incomplete> {
            Ok(())
        }
    }

    #[test]
    fn a_lap_names_the_slot_to_resume_from_and_none_when_the_journal_names_no_floor() {
        let mut receiver = Receiver::over(Lapping(vec![None, Some(FIRST_SLOT)]));

        assert_eq!(
            receiver.next(),
            Received::Lapped {
                resume: Some(FIRST_SLOT)
            }
        );
        assert_eq!(receiver.next(), Received::Lapped { resume: None });
    }

    /// A source that moves to any slot asked for, laps once on the first read and then hands the updates of a `Handing`.
    struct LappingOnce {
        lapped: bool,
        then: Handing,
    }

    impl Source<AccountMeta> for LappingOnce {
        fn next(&mut self) -> Next<'_, AccountMeta> {
            match std::mem::replace(&mut self.lapped, true) {
                false => Next::Lapped {
                    resume: Some(FIRST_SLOT),
                },
                true => self.then.next(),
            }
        }

        fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied {
            self.then.copy(range, out)
        }

        fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
            self.then.copy_into(range, out)
        }

        fn lend(&self, range: Range<usize>) -> Option<&[u8]> {
            self.then.lend(range)
        }

        fn park(&mut self) -> Parked {
            Parked::TimedOut
        }

        fn seek(&mut self, _slot: u64) -> Result<(), Incomplete> {
            Ok(())
        }
    }

    #[test]
    fn a_lap_ends_the_floor_of_a_seek() {
        for hands in [Hands::Lent, Hands::Copied] {
            let mut receiver = Receiver::over(LappingOnce {
                lapped: false,
                then: Handing::of(hands),
            });
            receiver.seek(SECOND_SLOT + 1).unwrap();

            assert!(matches!(receiver.next(), Received::Lapped { .. }));
            assert_eq!(slot_of(receiver.next()), Some(FIRST_SLOT));
            assert_eq!(slot_of(receiver.next()), Some(SECOND_SLOT));
        }
    }

    fn slot_of(received: Received<'_>) -> Option<u64> {
        match received {
            Received::Account(account) => Some(account.slot),
            _ => None,
        }
    }

    const ABANDONED_FIRST: Received<'static> = Received::Gap {
        cause: Cause::Abandoned,
        resume: FIRST_SLOT + 1,
    };

    fn data_of(received: Received<'_>) -> Option<(u64, Vec<u8>)> {
        match received {
            Received::Account(account) => Some((account.slot, account.data.to_vec())),
            _ => None,
        }
    }

    #[test]
    fn a_receiver_reports_an_update_whose_framing_does_not_fit_its_payload_as_a_gap_and_reads_on() {
        for hands in [Hands::Lent, Hands::Copied] {
            let shorter_than_its_framing = vec![0; PREFIX as usize];
            let mut receiver = Receiver::over(Handing::in_order(
                hands,
                [
                    (FIRST_SLOT, shorter_than_its_framing),
                    (SECOND_SLOT, wire(&DATA)),
                ],
            ));

            assert_eq!(receiver.next(), ABANDONED_FIRST);
            assert_eq!(data_of(receiver.next()), Some((SECOND_SLOT, DATA.to_vec())));
            assert_eq!(receiver.next(), Received::Idle);
        }
    }

    #[test]
    fn a_receiver_reports_an_update_whose_copy_its_source_refuses_as_a_gap_and_reads_on() {
        for hands in [Hands::Lent, Hands::Copied] {
            let mut receiver = Receiver::over(Handing::of(hands).refusing(FIRST_SLOT));

            assert_eq!(receiver.next(), ABANDONED_FIRST);
            assert_eq!(
                data_of(receiver.next()),
                Some((SECOND_SLOT, DATA[..2].to_vec()))
            );
            assert_eq!(receiver.next(), Received::Idle);
        }
    }

    #[cfg(all(target_os = "linux", not(miri)))]
    mod shared {
        use {
            super::*,
            crate::testing::TempPath,
            hydrant::journal::{
                Ended, JournalConfig, Lost, Observer, Opened, Port, SweepStats, Writer, open,
            },
            hydrant_rdma::{Exporter, Pace, Remote},
            std::{
                env,
                net::{IpAddr, Ipv4Addr, SocketAddr},
                sync::atomic::{AtomicU32, Ordering::Relaxed},
                thread,
                time::{Duration, Instant},
            },
        };

        const RDMA_TEST_ADDR: &str = "HYDRANT_RDMA_TEST_ADDR";
        const DELIVERED_WITHIN: Duration = Duration::from_secs(10);

        const BUDGET: usize = 2 << 20;
        const LARGEST_UPDATE: usize = 256 << 10;
        const FLOOD: u64 = 1024;
        const FLOODED_DATA: usize = 8 << 10;

        static SCRATCH: AtomicU32 = AtomicU32::new(0);

        struct Served {
            writer: Option<Writer<AccountMeta>>,
            _ports: Vec<Port<AccountMeta>>,
            _observer: Observer<AccountMeta>,
            /// Last, so that it is removed after the journal, which unlinks what it shared there, has dropped.
            dir: TempPath,
        }

        impl Served {
            fn start() -> Self {
                let dir = TempPath::new(&format!("client-only-{}", SCRATCH.fetch_add(1, Relaxed)));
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
                        .shared_at(dir.to_path_buf(), SCHEMA)
                        .unwrap(),
                )
                .unwrap();
                Self {
                    writer: Some(writer),
                    _ports: ports,
                    _observer: observer,
                    dir,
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

            /// Journals an update whose payload is shorter than the suffix its meta names.
            fn put_unframed(&mut self, slot: u64) {
                let meta = AccountMeta::framed_by(0, captured::full().len() as u8);
                self.writer().put(&[0; 3], meta, slot);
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

        #[test]
        fn a_receiver_reports_a_journaled_update_it_cannot_frame_as_a_gap_that_ends_the_floor() {
            let mut served = Served::start();
            served.restart();
            served.put(&DATA, 5);
            served.put(&DATA, 7);
            let mut receiver = Receiver::attach(&served.dir).unwrap();
            receiver.seek(7).unwrap();
            served.put_unframed(9);
            served.put(&DATA, 2);

            assert_eq!(slot_of(receiver.next()), Some(7));
            assert_eq!(
                receiver.next(),
                Received::Gap {
                    cause: Cause::Abandoned,
                    resume: 10
                }
            );
            assert_eq!(slot_of(receiver.next()), Some(2));
            assert_eq!(receiver.next(), Received::Idle);
        }

        #[test]
        fn a_seek_refused_by_an_empty_journal_leaves_the_receiver_reading_every_update() {
            let mut served = Served::start();
            let mut receiver = Receiver::attach(&served.dir).unwrap();

            let refused = receiver.seek(7);
            served.put(&DATA, 5);
            served.put(&DATA, 9);

            assert_eq!(
                refused,
                Err(Incomplete {
                    complete_from: None
                })
            );
            assert_eq!(slot_of(receiver.next()), Some(5));
            assert_eq!(slot_of(receiver.next()), Some(9));
        }

        #[test]
        fn a_seek_refused_after_one_that_moved_keeps_the_place_and_the_floor_of_the_first() {
            let mut served = Served::start();
            served.restart();
            for slot in [5, 9, 6, 7] {
                served.put(&DATA, slot);
            }
            let mut receiver = Receiver::attach(&served.dir).unwrap();
            receiver.seek(7).unwrap();

            let refused = receiver.seek(1);

            assert_eq!(
                refused,
                Err(Incomplete {
                    complete_from: Some(6)
                })
            );
            assert_eq!(slot_of(receiver.next()), Some(9));
            assert_eq!(slot_of(receiver.next()), Some(7));
            assert_eq!(receiver.next(), Received::Idle);
        }

        #[test]
        fn a_second_seek_that_moves_replaces_the_floor_of_the_first() {
            let mut served = Served::start();
            served.restart();
            for slot in [5, 9, 6, 7] {
                served.put(&DATA, slot);
            }
            let mut receiver = Receiver::attach(&served.dir).unwrap();
            receiver.seek(7).unwrap();

            receiver.seek(6).unwrap();

            assert_eq!(slot_of(receiver.next()), Some(9));
            assert_eq!(slot_of(receiver.next()), Some(6));
            assert_eq!(slot_of(receiver.next()), Some(7));
        }

        /// The address the test reaches its RDMA device through, as the tests of `hydrant-rdma` choose it.
        fn rdma_address() -> IpAddr {
            match env::var(RDMA_TEST_ADDR) {
                Ok(address) => address.parse().expect("an IP address to test through"),
                Err(_) => Ipv4Addr::LOCALHOST.into(),
            }
        }

        fn slot_when_delivered<S: Source<AccountMeta>>(receiver: &mut Receiver<S>) -> Option<u64> {
            let started = Instant::now();
            while started.elapsed() < DELIVERED_WITHIN {
                match receiver.next() {
                    Received::Account(account) => return Some(account.slot),
                    Received::Idle => receiver.park(),
                    _ => return None,
                }
            }
            None
        }

        #[test]
        #[ignore = "needs an RDMA device"]
        fn a_receiver_over_rdma_whose_seek_is_refused_skips_no_update_below_the_slot() {
            let mut served = Served::start();
            served.restart();
            served.put(&DATA, 5);
            let exporter = Exporter::<AccountMeta>::bind(&served.dir, "0.0.0.0:0").unwrap();
            let addr = SocketAddr::from((rdma_address(), exporter.local_addr().unwrap().port()));
            let stop = exporter.stopper();
            let serving = thread::spawn(move || exporter.serve(Pace::Parking));
            let mut receiver = Receiver::over(Remote::<AccountMeta>::connect(addr).unwrap());

            let refused = receiver.seek(3);
            served.put(&DATA, 2);
            served.put(&DATA, 9);
            let first = slot_when_delivered(&mut receiver);
            let second = slot_when_delivered(&mut receiver);
            drop(receiver);
            stop.stop();
            serving.join().unwrap().unwrap();

            assert_eq!(
                refused,
                Err(Incomplete {
                    complete_from: Some(6)
                })
            );
            assert_eq!((first, second), (Some(2), Some(9)));
        }

        /// The first answer of the receiver other than `Idle`, as an account's slot or a gap.
        fn answer_when_delivered<S: Source<AccountMeta>>(
            receiver: &mut Receiver<S>,
        ) -> Option<Result<u64, (Cause, u64)>> {
            let started = Instant::now();
            while started.elapsed() < DELIVERED_WITHIN {
                match receiver.next() {
                    Received::Account(account) => return Some(Ok(account.slot)),
                    Received::Gap { cause, resume } => return Some(Err((cause, resume))),
                    Received::Idle => receiver.park(),
                    _ => return None,
                }
            }
            None
        }

        #[test]
        #[ignore = "needs an RDMA device"]
        fn a_receiver_over_rdma_reports_an_update_it_cannot_frame_as_a_gap_whether_it_copies_or_lends()
         {
            for trusting in [false, true] {
                let mut served = Served::start();
                served.restart();
                served.put(&DATA, 5);
                let exporter = Exporter::<AccountMeta>::bind(&served.dir, "0.0.0.0:0").unwrap();
                let addr =
                    SocketAddr::from((rdma_address(), exporter.local_addr().unwrap().port()));
                let stop = exporter.stopper();
                let serving = thread::spawn(move || exporter.serve(Pace::Parking));
                let remote = match trusting {
                    false => Remote::<AccountMeta>::connect(addr),
                    // SAFETY: the exporter is this crate's own, serving this test through the device, and nothing else writes the ring
                    true => unsafe { Remote::<AccountMeta>::connect_trusting(addr) },
                };
                let mut receiver = Receiver::over(remote.unwrap());

                served.put_unframed(9);
                served.put(&DATA, 2);
                let gap = answer_when_delivered(&mut receiver);
                let after = answer_when_delivered(&mut receiver);
                drop(receiver);
                stop.stop();
                serving.join().unwrap().unwrap();

                assert_eq!(
                    gap,
                    Some(Err((Cause::Abandoned, 10))),
                    "trusting: {trusting}"
                );
                assert_eq!(after, Some(Ok(2)), "trusting: {trusting}");
            }
        }
    }
}
