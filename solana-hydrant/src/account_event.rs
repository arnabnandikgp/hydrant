//! The account-update event as the validator publishes it into the shared-memory ring, and the publisher that writes it.
//!
//! A validator thread fills an [`AccountHeader`], and [`AccountPublisher::publish`] cuts the account data into ring cells of the [`AccountUpdate`] layout.
//! The daemon reads the cells back, rebuilds the header and journals the update.
use {
    agave_event_system::{
        CreateStreamError, EventSystem, StreamConfig, event,
        publisher::PublishError as SendError,
        stream_name,
        stream_name::StreamName,
        wincode::{SchemaRead, SchemaWrite},
    },
    hydrant::ring::{Lane, PublishError, Publishable, PublishedStream, RingPlan, Stream},
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    std::{path::Path, sync::Arc},
};

/// The name of the stream account updates are published on, `accounts.update`: the daemon attaches to the stream of this name in the events directory.
pub const ACCOUNT_UPDATE_STREAM: StreamName = stream_name!("accounts.update");
/// The most account data one update is sized for, in bytes: 10 MiB, the largest account Solana allows.
///
/// [`AccountPublisher::publish`] refuses data longer than this rounded up to whole cells.
pub const LARGEST_ACCOUNT_DATA: usize = 10 << 20;
/// The most account data one ring cell carries, in bytes. Longer data is published as several cells.
pub const CHUNK_CAPACITY: usize = AccountUpdate::CHUNK_CAPACITY;

mod unmeasured {
    use std::time::Duration;

    pub const PUBLISHING_THREADS: usize = 64;
    pub const PEAK_CELLS_PER_SECOND: u64 = 50_000;
    pub const WORST_READER_STALL: Duration = Duration::from_millis(100);
}

/// The sizing of the account ring: 64 publishing threads with one lane each, a peak of 50,000 cells a second, and a reader that stalls for at most 100 ms.
///
/// The three numbers are provisional, not measured.
pub const ACCOUNT_RING: RingPlan = RingPlan::DEFAULT
    .with_publishing_threads(unmeasured::PUBLISHING_THREADS)
    .with_peak_cells_per_second(unmeasured::PEAK_CELLS_PER_SECOND)
    .with_worst_reader_stall(unmeasured::WORST_READER_STALL);
/// The stream configuration [`ACCOUNT_RING`] gives for [`AccountUpdate`]: the one [`AccountPublisher::with`] creates the stream with.
pub const ACCOUNT_STREAM_CONFIG: StreamConfig = ACCOUNT_RING.stream_config::<AccountUpdate>();

const _: () = assert!(ACCOUNT_RING.covers::<AccountUpdate>(&ACCOUNT_STREAM_CONFIG));

// An all-zero ed25519 signature never verifies, so it is free to mean "no transaction".
/// The `txn_signature` on the wire of an update no transaction caused: all zeros, which never verifies as a signature.
pub const NO_SIGNATURE: [u8; 64] = [0; 64];

// One page per cell: most stores fit whole, larger accounts are chunked.
/// One cell of the account ring: the header fields of an update, the place of the cell in its lane and in its update, and one chunk of the account data.
///
/// A cell serialises to at most 4,096 bytes. [`AccountPublisher::publish`] writes the cells and the daemon reads them: the type names their layout to the event system, and its fields follow [`Publishable::Wire`] in the order the ring requires.
#[event(max_serialized_size = 4096)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountUpdate {
    /// The slot the account was written in.
    pub slot: u64,
    /// The id of the bank that wrote the account. Write versions order the writes of one account within one bank id.
    pub bank_id: u64,
    /// The validator's write version of this write.
    pub write_version: u64,
    /// The account's address.
    pub pubkey: [u8; 32],
    /// The program that owns the account.
    pub owner: [u8; 32],
    /// The account's balance in lamports.
    pub lamports: u64,
    /// Whether the account holds a program.
    pub executable: bool,
    /// The account's rent epoch.
    pub rent_epoch: u64,
    /// The signature of the transaction that caused the write, or [`NO_SIGNATURE`].
    pub txn_signature: [u8; 64],
    /// A random number the publishing lane drew when it was created, the same on every cell the lane publishes.
    pub lane_nonce: u32,
    /// The number of this update among the publish attempts of its lane, from 0. Refused attempts are counted, so the reader learns how many updates it never got.
    pub lane_seq: u64,
    /// The largest slot the lane has tried to publish so far, this update included.
    pub lane_horizon: u64,
    /// The monotonic clock at publish, in nanoseconds, the same on every cell of one update.
    pub published_at_ns: u64,
    /// The index of this cell among the cells of its update, from 0.
    pub chunk_index: u32,
    /// The number of cells the update is published as.
    pub chunk_count: u32,
    /// This cell's chunk of the account data, at most [`CHUNK_CAPACITY`] bytes.
    pub data: Vec<u8>,
}

/// The header fields of an update as every one of its cells carries them.
///
/// Public because [`Publishable::Wire`] names it: build an [`AccountHeader`] instead.
#[derive(SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
pub struct AccountWire {
    /// The slot the account was written in.
    pub slot: u64,
    /// The id of the bank that wrote the account.
    pub bank_id: u64,
    /// The validator's write version of this write.
    pub write_version: u64,
    /// The account's address.
    pub pubkey: [u8; 32],
    /// The program that owns the account.
    pub owner: [u8; 32],
    /// The account's balance in lamports.
    pub lamports: u64,
    /// Whether the account holds a program.
    pub executable: bool,
    /// The account's rent epoch.
    pub rent_epoch: u64,
    /// The signature of the transaction that caused the write, or [`NO_SIGNATURE`].
    pub txn_signature: [u8; 64],
}

/// Everything of one account update but its data and its publish time: what a publisher passes to [`AccountPublisher::publish`], and what the daemon rebuilds from the cells it reads.
///
/// It has no publish time, because a publisher does not choose one: the lane stamps every cell of an update with its monotonic clock at publish, as [`AccountUpdate::published_at_ns`], and the daemon derives [`Account::created_at_ns`](crate::Account::created_at_ns) from that stamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccountHeader {
    /// The slot the account was written in. It is also the update's position in replay order.
    pub slot: u64,
    /// The id of the bank that wrote the account. Write versions order the writes of one account within one bank id.
    pub bank_id: u64,
    /// The validator's write version of this write.
    pub write_version: u64,
    /// The account's address.
    pub pubkey: Pubkey,
    /// The program that owns the account.
    pub owner: Pubkey,
    /// The account's balance in lamports.
    pub lamports: u64,
    /// Whether the account holds a program.
    pub executable: bool,
    /// The account's rent epoch.
    pub rent_epoch: u64,
    /// The signature of the transaction that caused the write, `None` when no transaction did.
    pub txn_signature: Option<Signature>,
}

impl Publishable for AccountUpdate {
    type Header = AccountHeader;
    type Wire = AccountWire;
    const STREAM: StreamName = ACCOUNT_UPDATE_STREAM;
    const MAX_PAYLOAD: usize = LARGEST_ACCOUNT_DATA;

    fn wire(header: &AccountHeader) -> AccountWire {
        AccountWire {
            slot: header.slot,
            bank_id: header.bank_id,
            write_version: header.write_version,
            pubkey: header.pubkey.to_bytes(),
            owner: header.owner.to_bytes(),
            lamports: header.lamports,
            executable: header.executable,
            rent_epoch: header.rent_epoch,
            txn_signature: header.txn_signature.map_or(NO_SIGNATURE, <[u8; 64]>::from),
        }
    }

    fn position(header: &AccountHeader) -> u64 {
        header.slot
    }
}

/// Publishes account updates into the account ring, from one thread.
///
/// Each publishing thread holds its own publisher, on its own lane of the ring: the first comes from [`create`](Self::create) or [`with`](Self::with) and the others from [`lane`](Self::lane).
pub struct AccountPublisher {
    lane: Lane<AccountUpdate>,
    ring: Arc<Ring>,
}

impl AccountPublisher {
    /// Opens an event system of its own in `events_dir`, enables the account stream in it and creates the ring, sized by [`ACCOUNT_RING`].
    ///
    /// It is for a process that publishes nothing else. A validator, which has its event system already, calls [`with`](Self::with).
    /// Off Linux the event system does nothing: the call succeeds and no update reaches a reader.
    ///
    /// # Errors
    ///
    /// A [`PublishError`] naming the step that failed: the events directory, the stream policy or the stream.
    pub fn create(events_dir: &Path) -> Result<Self, PublishError> {
        let stream = PublishedStream::create(events_dir, ACCOUNT_RING)?;
        Ok(Self::first(Ring::Own(stream)))
    }

    /// Creates the account ring in an event system the caller owns, with [`ACCOUNT_STREAM_CONFIG`].
    /// The event system must enable `ACCOUNT_UPDATE_STREAM` and outlive the publisher.
    pub fn with(system: &EventSystem) -> Result<Self, CreateStreamError> {
        let stream = Stream::create(system, ACCOUNT_STREAM_CONFIG)?;
        Ok(Self::first(Ring::Within(stream)))
    }

    /// A publisher on another lane of the same ring, for another thread, or `None` when the ring has no free lane.
    pub fn lane(&self) -> Option<Self> {
        Self::on(Arc::clone(&self.ring))
    }

    /// Publishes one update: the data is cut into cells of [`CHUNK_CAPACITY`] bytes, which become visible to the reader together.
    ///
    /// It never waits for the reader. The lane stamps the cells with its monotonic clock, which a publisher cannot set. While the stream is disabled in the event system the call succeeds and publishes nothing.
    ///
    /// # Errors
    ///
    /// A full lane refuses the update, and the daemon later reports the updates it missed as one gap.
    /// Data longer than [`LARGEST_ACCOUNT_DATA`] rounded up to whole cells is refused with `Serialization(PreallocationSizeLimit)` before any cell is written.
    /// A refused update still counts as an attempt of its lane.
    pub fn publish(&mut self, header: &AccountHeader, data: &[u8]) -> Result<(), SendError> {
        self.lane.publish(header, data)
    }

    fn first(ring: Ring) -> Self {
        Self::on(Arc::new(ring)).expect("a new stream has a free lane")
    }

    fn on(ring: Arc<Ring>) -> Option<Self> {
        Some(Self {
            lane: ring.try_lane()?,
            ring,
        })
    }
}

enum Ring {
    Own(PublishedStream<AccountUpdate>),
    Within(Stream<AccountUpdate>),
}

impl Ring {
    fn try_lane(&self) -> Option<Lane<AccountUpdate>> {
        match self {
            Self::Own(stream) => stream.try_lane(),
            Self::Within(stream) => stream.try_lane(),
        }
    }
}
