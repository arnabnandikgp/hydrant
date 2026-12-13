use {
    crate::{
        account::AccountMeta,
        account_assembly::AccountLanes,
        account_event::{AccountHeader, AccountUpdate},
        capture_source::CaptureSource,
        grpc::Yellowstone,
        routes::Routes,
        serve::{ServeConfig, Server, start},
        subscription::Subscription,
    },
    agave_event_system::wincode::ReadResult,
    bytes::{BufMut, Bytes, BytesMut},
    hydrant::{
        acceptor::Endpoint,
        journal::{
            Cause, EventRef, JournalConfig, KindRef, Large, Lost, Opened, PayloadRef, Read, Room,
            Sealed, Writer, open,
        },
        pump::{Polled, Pump},
        ring::{Cell, Origin, encode_chunks},
        shard::Sink,
        shutdown::ShutdownSignal,
    },
    hydrant_grpc::{
        frames::{Frames, Framing},
        protocol::Protocol,
    },
    prost::Message,
    solana_pubkey::Pubkey,
    std::{
        cell::RefCell,
        env,
        io::{Read as _, Write},
        net::{SocketAddr, TcpListener, TcpStream},
        num::NonZeroUsize,
        path::PathBuf,
        sync::atomic::{AtomicU32, Ordering::Relaxed},
    },
    tonic::transport::Channel,
    yellowstone_grpc_proto::geyser::{
        SubscribeUpdate, geyser_client::GeyserClient, subscribe_update::UpdateOneof,
    },
};

pub type Client = GeyserClient<Channel>;

pub const GRPC_MESSAGE_HEADER: usize = 5;

pub struct Framed<'f>(pub &'f mut Frames);

impl Sink<Routes> for Framed<'_> {
    fn is_full(&self) -> bool {
        self.0.is_ready()
    }

    fn record(&mut self, subscription: &Subscription, event: EventRef<'_, AccountMeta>, mask: u64) {
        Yellowstone::record(self.0, subscription, event, mask);
    }

    fn ping(&mut self) {
        Yellowstone::ping(self.0);
    }
}
const UNCOMPRESSED: u8 = 0;
pub const EVICTING_BUDGET: usize = 40 << 20;
pub const EVICTING_PAYLOAD: usize = 4 << 20;
pub const EVICTING_UPDATES: u64 = 24;

pub enum Step {
    Update(Box<Update>),
    Gap(Cause, Lost),
}

impl Step {
    pub fn apply(self, writer: &mut Writer<AccountMeta>) -> Polled {
        match self {
            Self::Update(update) => update.append(writer),
            Self::Gap(cause, lost) => writer.gap(cause, lost),
        }
        Polled::Progress
    }
}

pub fn config(shards: usize, wait_for: usize) -> ServeConfig {
    crate::serve::defaults()
        .with_listen(vec![Endpoint::Tcp(([127, 0, 0, 1], 0).into())])
        .with_shards(NonZeroUsize::new(shards).expect("a server has at least one shard"))
        .with_wait_for(wait_for)
}

pub fn grpc_messages(messages: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Bytes {
    let mut framed = BytesMut::new();
    for message in messages {
        let message = message.as_ref();
        framed.put_u8(UNCOMPRESSED);
        framed.put_u32(message.len() as u32);
        framed.put_slice(message);
    }
    framed.freeze()
}

pub fn address(server: &Server) -> SocketAddr {
    server
        .endpoints()
        .iter()
        .find_map(|endpoint| match endpoint {
            Endpoint::Tcp(address) => Some(*address),
            Endpoint::Unix(_) => None,
        })
        .expect("a TCP listener")
}

pub fn free_address() -> SocketAddr {
    TcpListener::bind(("127.0.0.1", 0))
        .unwrap()
        .local_addr()
        .unwrap()
}

pub fn scrape(address: SocketAddr) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n")
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    response
}

pub fn series(scrape: &str, name: &str) -> u64 {
    scrape
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '))
        .unwrap_or_else(|| panic!("{name} missing"))
        .parse()
        .unwrap()
}

pub fn replay_capture(config: ServeConfig) -> Server {
    start(
        CaptureSource::open(&capture()).unwrap(),
        ShutdownSignal::process(),
        config,
    )
    .unwrap()
}

pub async fn connect(server: &Server) -> Client {
    GeyserClient::connect(format!("http://{}", address(server)))
        .await
        .unwrap()
        .max_decoding_message_size(64 << 20)
}

pub fn header(slot: u64, write_version: u64) -> AccountHeader {
    AccountHeader {
        slot,
        bank_id: 0,
        write_version,
        pubkey: Default::default(),
        owner: Default::default(),
        lamports: 0,
        executable: false,
        rent_epoch: 0,
        txn_signature: None,
    }
}

pub fn key(byte: u8) -> Pubkey {
    Pubkey::new_from_array([byte; 32])
}

pub fn account_at(slot: u64, data_len: usize) -> Update {
    let data: Vec<u8> = (0..data_len).map(|index| index as u8).collect();
    Update::new(header_for(slot, 0, 0), data)
}

pub fn header_for(slot: u64, pubkey: u8, owner: u8) -> AccountHeader {
    AccountHeader {
        pubkey: key(pubkey),
        owner: key(owner),
        lamports: 1,
        ..header(slot, slot)
    }
}

pub fn pong_id(update: &SubscribeUpdate) -> Option<i32> {
    match update.update_oneof {
        Some(UpdateOneof::Pong(ref pong)) => Some(pong.id),
        _ => None,
    }
}

pub fn decoded(chunks: impl IntoIterator<Item = Bytes>) -> Vec<SubscribeUpdate> {
    let framed: Vec<u8> = chunks
        .into_iter()
        .flat_map(|chunk| chunk.to_vec())
        .collect();
    let mut updates = Vec::new();
    let mut rest = &framed[..];
    while !rest.is_empty() {
        let length = u32::from_be_bytes(rest[1..GRPC_MESSAGE_HEADER].try_into().unwrap()) as usize;
        let message = &rest[GRPC_MESSAGE_HEADER..GRPC_MESSAGE_HEADER + length];
        updates.push(SubscribeUpdate::decode(message).unwrap());
        rest = &rest[GRPC_MESSAGE_HEADER + length..];
    }
    updates
}

pub fn fresh_origin() -> Origin {
    static NONCES: AtomicU32 = AtomicU32::new(1);
    Origin {
        nonce: NONCES.fetch_add(1, Relaxed),
        ..Origin::default()
    }
}

pub const NO_STAMP: u64 = 0;

pub fn split(header: &AccountHeader, data: &[u8]) -> Vec<Vec<u8>> {
    split_stamped(header, data, NO_STAMP)
}

pub fn split_stamped(header: &AccountHeader, data: &[u8], stamp: u64) -> Vec<Vec<u8>> {
    encode_chunks::<AccountUpdate>(header, data, Origin::default(), stamp)
}

pub fn split_on_a_fresh_lane(header: &AccountHeader, data: &[u8]) -> Vec<Vec<u8>> {
    encode_chunks::<AccountUpdate>(header, data, fresh_origin(), NO_STAMP)
}

pub fn capture() -> PathBuf {
    env::var_os("HYDRANT_CAPTURE_SMALL").map_or_else(
        || PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/capture-small.bin"),
        PathBuf::from,
    )
}

#[derive(Clone)]
pub struct Update {
    pub header: AccountHeader,
    pub meta: AccountMeta,
    wire: Bytes,
}

impl Update {
    pub fn new(header: AccountHeader, data: impl AsRef<[u8]>) -> Self {
        let (meta, wire) = crate::wire::framed(&header, data.as_ref());
        Self {
            meta,
            wire: wire.into(),
            header,
        }
    }

    pub fn data(&self) -> &[u8] {
        self.meta.data(&self.wire)
    }

    pub fn wire(&self) -> &Bytes {
        &self.wire
    }

    pub fn payload(&self) -> PayloadRef<'_> {
        let room = Room {
            prefix: 0,
            data: self.wire.len(),
            suffix: 0,
        };
        match room.is_large() {
            true => PayloadRef::Large(Large::whole(&self.wire)),
            false => PayloadRef::Inline(&self.wire),
        }
    }

    pub fn event(&self) -> EventRef<'_, AccountMeta> {
        EventRef {
            meta: &self.meta,
            position: self.header.slot,
            payload: self.payload(),
        }
    }

    pub fn append(&self, writer: &mut Writer<AccountMeta>) {
        writer.put(&self.wire, self.meta, self.header.slot);
    }

    pub fn sealed(&self, writer: &mut Writer<AccountMeta>) -> Sealed<AccountMeta> {
        let room = Room {
            prefix: 0,
            data: self.wire.len(),
            suffix: 0,
        };
        let mut draft = writer.draft(room);
        writer.write(&mut draft, &self.wire);
        Sealed::new(draft, self.meta, self.header.slot)
    }

    fn of_record(meta: &AccountMeta, position: u64, wire: &[u8]) -> Self {
        Self {
            header: AccountHeader::from_wire(wire, position).expect("an account update"),
            meta: *meta,
            wire: Bytes::copy_from_slice(wire),
        }
    }
}

thread_local! {
    static SHARED: RefCell<Writer<AccountMeta>> = RefCell::new(writer());
}

pub fn accept(lanes: &mut AccountLanes, lane: usize, cell: ReadResult<Cell<'_, AccountUpdate>>) {
    SHARED.with_borrow_mut(|writer| lanes.accept(lane, cell, writer))
}

pub fn complete(sealed: Sealed<AccountMeta>) -> Update {
    SHARED.with_borrow_mut(|writer| assembled(sealed, writer))
}

pub fn writer() -> Writer<AccountMeta> {
    open::<AccountMeta>(JournalConfig::default())
        .unwrap()
        .writer
}

pub fn assembled(sealed: Sealed<AccountMeta>, writer: &mut Writer<AccountMeta>) -> Update {
    let update = Update::of_record(sealed.meta(), sealed.position(), writer.wire(&sealed));
    writer.commit(sealed);
    update
}

pub fn capture_accounts() -> Vec<Update> {
    let Opened {
        writer, mut ports, ..
    } = open::<AccountMeta>(JournalConfig::default()).unwrap();
    let source = CaptureSource::open(&capture()).unwrap();
    Pump::new(source, writer, ShutdownSignal::process())
        .unwrap()
        .run();
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    let mut updates = Vec::new();
    while let Read::Record(record) = port.read(&mut cursor) {
        if let KindRef::Event(event) = record.kind() {
            updates.push(Update::of_record(
                event.meta,
                event.position,
                event.payload.bytes(),
            ));
        }
    }
    updates
}
