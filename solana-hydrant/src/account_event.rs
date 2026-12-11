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

pub const ACCOUNT_UPDATE_STREAM: StreamName = stream_name!("accounts.update");
pub const LARGEST_ACCOUNT_DATA: usize = 10 << 20;
pub const CHUNK_CAPACITY: usize = AccountUpdate::CHUNK_CAPACITY;

mod unmeasured {
    use std::time::Duration;

    pub const PUBLISHING_THREADS: usize = 64;
    pub const PEAK_CELLS_PER_SECOND: u64 = 50_000;
    pub const WORST_READER_STALL: Duration = Duration::from_millis(100);
}

pub const ACCOUNT_RING: RingPlan = RingPlan::DEFAULT
    .with_publishing_threads(unmeasured::PUBLISHING_THREADS)
    .with_peak_cells_per_second(unmeasured::PEAK_CELLS_PER_SECOND)
    .with_worst_reader_stall(unmeasured::WORST_READER_STALL);
pub const ACCOUNT_STREAM_CONFIG: StreamConfig = ACCOUNT_RING.stream_config::<AccountUpdate>();

const _: () = assert!(ACCOUNT_RING.covers::<AccountUpdate>(&ACCOUNT_STREAM_CONFIG));

// An all-zero ed25519 signature never verifies, so it is free to mean "no transaction".
pub const NO_SIGNATURE: [u8; 64] = [0; 64];

// One page per cell: most stores fit whole, larger accounts are chunked.
#[event(max_serialized_size = 4096)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccountUpdate {
    pub slot: u64,
    pub bank_id: u64,
    pub write_version: u64,
    pub pubkey: [u8; 32],
    pub owner: [u8; 32],
    pub lamports: u64,
    pub executable: bool,
    pub rent_epoch: u64,
    pub txn_signature: [u8; 64],
    pub lane_nonce: u32,
    pub lane_seq: u64,
    pub lane_horizon: u64,
    pub published_at_ns: u64,
    pub chunk_index: u32,
    pub chunk_count: u32,
    pub data: Vec<u8>,
}

#[derive(SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
pub struct AccountWire {
    pub slot: u64,
    pub bank_id: u64,
    pub write_version: u64,
    pub pubkey: [u8; 32],
    pub owner: [u8; 32],
    pub lamports: u64,
    pub executable: bool,
    pub rent_epoch: u64,
    pub txn_signature: [u8; 64],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AccountHeader {
    pub published_at_ns: u64,
    pub slot: u64,
    pub bank_id: u64,
    pub write_version: u64,
    pub pubkey: Pubkey,
    pub owner: Pubkey,
    pub lamports: u64,
    pub executable: bool,
    pub rent_epoch: u64,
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

pub struct AccountPublisher {
    lane: Lane<AccountUpdate>,
    ring: Arc<Ring>,
}

impl AccountPublisher {
    pub fn create(events_dir: &Path) -> Result<Self, PublishError> {
        let stream = PublishedStream::create(events_dir, ACCOUNT_RING)?;
        Ok(Self::first(Ring::Own(stream)))
    }

    /// The event system must enable `ACCOUNT_UPDATE_STREAM` and outlive the publisher.
    pub fn with(system: &EventSystem) -> Result<Self, CreateStreamError> {
        let stream = Stream::create(system, ACCOUNT_STREAM_CONFIG)?;
        Ok(Self::first(Ring::Within(stream)))
    }

    pub fn lane(&self) -> Option<Self> {
        Self::on(Arc::clone(&self.ring))
    }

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
