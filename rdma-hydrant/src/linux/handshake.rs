use {
    super::ffi,
    crate::{
        ConnectError,
        landing::{CONTROL_BYTES, Key, Shape},
    },
    hydrant::journal::{AttachError, Incomplete, Why},
    std::{
        io::{self, Read, Write},
        net::Ipv6Addr,
        time::Duration,
    },
};

pub(super) const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(5);

const MAGIC: [u8; 8] = *b"HYDRRDMA";
const VERSION: u32 = 7;
const HALF: usize = size_of::<u32>();
const WORD: usize = size_of::<u64>();
const GID: usize = size_of::<Ipv6Addr>();
const PREAMBLE: usize = MAGIC.len() + HALF;
const ENDPOINT: usize = 3 * HALF + GID;
const START: usize = HALF + WORD;
const VERDICT: usize = HALF + WORD;
const SHAPE: usize = 2 * WORD;
const KEY: usize = WORD;
const LANDING: usize = 2 * WORD + 2 * HALF;
const FROM_HEAD: u32 = 0;
const FROM_SLOT: u32 = 1;
const NO_SLOT: u64 = 0;
const ADMITTED: u32 = 0;
const NOT_SERVING: u32 = 1;
const MISMATCH: u32 = 2;
const INCOMPLETE: u32 = 3;
const FAILED: u32 = 4;
const NO_DETAIL: u64 = 0;
const NO_FLOOR: u64 = 0;
const REASONS: [Why; 8] = [
    Why::Magic,
    Why::Version,
    Why::Schema,
    Why::RecordSize,
    Why::Layout,
    Why::Link,
    Why::Unsealed,
    Why::Bell,
];

#[derive(Clone, Copy)]
pub(super) struct Endpoint {
    pub(super) qpn: u32,
    pub(super) psn: u32,
    pub(super) gid: Ipv6Addr,
    pub(super) mtu: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Start {
    Head,
    Slot(u64),
}

pub(super) struct Hello {
    pub(super) schema: u64,
    pub(super) endpoint: Endpoint,
    pub(super) start: Start,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    NotServing,
    Mismatch(Why),
    Incomplete(Incomplete),
    Failed,
}

pub(super) enum Offer {
    Admitted {
        endpoint: Endpoint,
        shape: Shape,
        key: Key,
    },
    Refused(Refusal),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Landing {
    pub(super) control_at: u64,
    pub(super) control_rkey: u32,
    pub(super) ring_at: u64,
    pub(super) ring_rkey: u32,
}

impl Hello {
    pub(super) const FRAME: usize = PREAMBLE + WORD + ENDPOINT + START;

    pub(super) fn send(&self, to: &mut impl Write) -> io::Result<()> {
        let mut frame = Frame::new();
        frame.wide(self.schema);
        self.endpoint.put(&mut frame);
        let (kind, slot) = match self.start {
            Start::Head => (FROM_HEAD, NO_SLOT),
            Start::Slot(slot) => (FROM_SLOT, slot),
        };
        frame.word(kind);
        frame.wide(slot);
        frame.send(to)
    }

    pub(super) fn decode(frame: &[u8; Self::FRAME]) -> io::Result<Self> {
        let mut fields = Fields::after_preamble(frame)?;
        Ok(Self {
            schema: fields.wide()?,
            endpoint: fields.endpoint()?,
            start: fields.start()?,
        })
    }
}

impl Offer {
    const FRAME: usize = PREAMBLE + VERDICT + ENDPOINT + SHAPE + KEY;

    pub(super) fn send(&self, to: &mut impl Write) -> io::Result<()> {
        let mut frame = Frame::new();
        match self {
            Self::Admitted {
                endpoint,
                shape,
                key,
            } => {
                frame.word(ADMITTED);
                frame.wide(NO_DETAIL);
                endpoint.put(&mut frame);
                frame.wide(shape.capacity() as u64);
                frame.wide(shape.largest_frame() as u64);
                frame.wide(key.bits());
            }
            Self::Refused(refusal) => {
                let (verdict, detail) = refusal.code();
                frame.word(verdict);
                frame.wide(detail);
                frame.0.resize(Self::FRAME, 0);
            }
        }
        frame.send(to)
    }

    pub(super) fn receive(from: &mut impl Read) -> io::Result<Self> {
        let mut frame = [0; Self::FRAME];
        from.read_exact(&mut frame)?;
        let mut fields = Fields::after_preamble(&frame)?;
        let (verdict, detail) = (fields.word()?, fields.wide()?);
        match verdict {
            ADMITTED => Ok(Self::Admitted {
                endpoint: fields.endpoint()?,
                shape: fields.shape()?,
                key: fields.key()?,
            }),
            refused => Refusal::of(refused, detail).map(Self::Refused),
        }
    }
}

impl Refusal {
    fn code(&self) -> (u32, u64) {
        match self {
            Self::NotServing => (NOT_SERVING, NO_DETAIL),
            Self::Mismatch(why) => match REASONS.iter().position(|reason| reason == why) {
                Some(index) => (MISMATCH, index as u64),
                None => (FAILED, NO_DETAIL),
            },
            Self::Incomplete(incomplete) => {
                (INCOMPLETE, incomplete.complete_from.unwrap_or(NO_FLOOR))
            }
            Self::Failed => (FAILED, NO_DETAIL),
        }
    }

    fn of(verdict: u32, detail: u64) -> io::Result<Self> {
        match verdict {
            NOT_SERVING => Ok(Self::NotServing),
            MISMATCH => usize::try_from(detail)
                .ok()
                .and_then(|index| REASONS.get(index))
                .map(|why| Self::Mismatch(*why))
                .ok_or_else(|| malformed("an unknown mismatch")),
            INCOMPLETE => Ok(Self::Incomplete(Incomplete {
                complete_from: Some(detail).filter(|floor| *floor != NO_FLOOR),
            })),
            FAILED => Ok(Self::Failed),
            _ => Err(malformed("an unknown verdict")),
        }
    }
}

impl From<AttachError> for Refusal {
    fn from(error: AttachError) -> Self {
        match error {
            AttachError::NotServing => Self::NotServing,
            AttachError::Mismatch(why) => Self::Mismatch(why),
            AttachError::Io(_) => Self::Failed,
        }
    }
}

impl From<io::Error> for Refusal {
    fn from(_: io::Error) -> Self {
        Self::Failed
    }
}

impl From<Refusal> for ConnectError {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::NotServing => Self::NotServing,
            Refusal::Mismatch(why) => Self::Mismatch(why),
            Refusal::Incomplete(_) | Refusal::Failed => {
                Self::Io(io::Error::other("the exporter could not attach"))
            }
        }
    }
}

impl Landing {
    pub(super) const FRAME: usize = PREAMBLE + LANDING;

    pub(super) fn send(&self, to: &mut impl Write) -> io::Result<()> {
        let mut frame = Frame::new();
        frame.wide(self.control_at);
        frame.word(self.control_rkey);
        frame.wide(self.ring_at);
        frame.word(self.ring_rkey);
        frame.send(to)
    }

    pub(super) fn decode(frame: &[u8; Self::FRAME], shape: Shape) -> io::Result<Self> {
        let mut fields = Fields::after_preamble(frame)?;
        let landing = Self {
            control_at: fields.wide()?,
            control_rkey: fields.word()?,
            ring_at: fields.wide()?,
            ring_rkey: fields.word()?,
        };
        match landing.addressable(shape) {
            true => Ok(landing),
            false => Err(malformed("the landing overruns the address space")),
        }
    }

    fn addressable(&self, shape: Shape) -> bool {
        let control = self.control_at.checked_add(CONTROL_BYTES as u64).is_some();
        let ring = self.ring_at.checked_add(shape.capacity() as u64).is_some();
        control && ring && self.control_at.is_multiple_of(WORD as u64)
    }
}

impl Endpoint {
    fn put(&self, frame: &mut Frame) {
        frame.word(self.qpn);
        frame.word(self.psn);
        frame.0.extend_from_slice(&self.gid.octets());
        frame.word(self.mtu);
    }
}

struct Frame(Vec<u8>);

impl Frame {
    fn new() -> Self {
        let mut frame = Self(MAGIC.to_vec());
        frame.word(VERSION);
        frame
    }

    fn word(&mut self, value: u32) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    fn wide(&mut self, value: u64) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    fn send(&self, to: &mut impl Write) -> io::Result<()> {
        to.write_all(&self.0)
    }
}

struct Fields<'f>(&'f [u8]);

impl<'f> Fields<'f> {
    fn after_preamble(frame: &'f [u8]) -> io::Result<Self> {
        let mut fields = Self(frame);
        if fields.take::<{ MAGIC.len() }>()? != MAGIC {
            return Err(malformed("not a hydrant RDMA peer"));
        }
        if fields.word()? != VERSION {
            return Err(malformed("the peer speaks another version"));
        }
        Ok(fields)
    }

    fn endpoint(&mut self) -> io::Result<Endpoint> {
        Ok(Endpoint {
            qpn: self.word()?,
            psn: self.word()?,
            gid: Ipv6Addr::from(self.take::<GID>()?),
            mtu: self.mtu()?,
        })
    }

    fn mtu(&mut self) -> io::Result<u32> {
        let mtu = self.word()?;
        match ffi::MTUS.contains(&mtu) {
            true => Ok(mtu),
            false => Err(malformed("an unknown path MTU")),
        }
    }

    fn start(&mut self) -> io::Result<Start> {
        match (self.word()?, self.wide()?) {
            (FROM_HEAD, NO_SLOT) => Ok(Start::Head),
            (FROM_SLOT, slot) => Ok(Start::Slot(slot)),
            _ => Err(malformed("an unknown start")),
        }
    }

    fn shape(&mut self) -> io::Result<Shape> {
        let capacity = usize::try_from(self.wide()?).ok();
        let largest_frame = usize::try_from(self.wide()?).ok();
        capacity
            .zip(largest_frame)
            .and_then(|(capacity, largest_frame)| Shape::new(capacity, largest_frame))
            .ok_or_else(|| malformed("a ring that cannot hold its largest frame"))
    }

    fn key(&mut self) -> io::Result<Key> {
        Key::from_bits(self.wide()?).ok_or_else(|| malformed("an unmarked key"))
    }

    fn word(&mut self) -> io::Result<u32> {
        self.take().map(u32::from_le_bytes)
    }

    fn wide(&mut self) -> io::Result<u64> {
        self.take().map(u64::from_le_bytes)
    }

    fn take<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        let (taken, rest) = self
            .0
            .split_first_chunk::<N>()
            .ok_or_else(|| malformed("the frame is short"))?;
        self.0 = rest;
        Ok(*taken)
    }
}

fn malformed(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, format!("handshake: {why}"))
}

#[cfg(test)]
mod tests {
    use {super::*, std::io::Cursor};

    const LARGEST_PAYLOAD: usize = 4096;
    const ADDRESS: u64 = 1 << 20;
    const CONTROL_RKEY: u32 = 7;
    const RING_RKEY: u32 = 8;
    const SLOT: u64 = 42;
    const PAST_THE_LARGEST_RING: u64 = 1 << 62;
    const MTU: u32 = 3;
    const ILLEGAL_MTU: u32 = 6;

    fn endpoint() -> Endpoint {
        Endpoint {
            qpn: 1,
            psn: 2,
            gid: Ipv6Addr::LOCALHOST,
            mtu: MTU,
        }
    }

    fn shape() -> Shape {
        Shape::offered::<u64>(LARGEST_PAYLOAD)
    }

    fn landing(control_at: u64, ring_at: u64) -> Landing {
        Landing {
            control_at,
            control_rkey: CONTROL_RKEY,
            ring_at,
            ring_rkey: RING_RKEY,
        }
    }

    fn landing_round_trip(landing: Landing) -> io::Result<Landing> {
        let mut wire = Vec::new();
        landing.send(&mut wire)?;
        let frame = wire.as_slice().try_into().unwrap();
        Landing::decode(frame, shape())
    }

    fn offer_round_trip(offer: &Offer) -> io::Result<Offer> {
        let mut wire = Vec::new();
        offer.send(&mut wire)?;
        assert_eq!(wire.len(), Offer::FRAME);
        Offer::receive(&mut Cursor::new(wire))
    }

    fn hello_wire(endpoint: Endpoint, start: Start) -> Vec<u8> {
        let hello = Hello {
            schema: SLOT,
            endpoint,
            start,
        };
        let mut wire = Vec::new();
        hello.send(&mut wire).unwrap();
        wire
    }

    fn hello_decoded(wire: &[u8]) -> io::Result<Hello> {
        Hello::decode(wire.try_into().unwrap())
    }

    fn hello_round_trip(start: Start) -> io::Result<Start> {
        hello_decoded(&hello_wire(endpoint(), start)).map(|hello| hello.start)
    }

    #[test]
    fn a_start_at_the_head_or_at_a_slot_round_trips() {
        assert_eq!(hello_round_trip(Start::Head).unwrap(), Start::Head);
        assert_eq!(
            hello_round_trip(Start::Slot(SLOT)).unwrap(),
            Start::Slot(SLOT)
        );
    }

    #[test]
    fn a_hello_carries_its_path_mtu() {
        let hello = hello_decoded(&hello_wire(endpoint(), Start::Head)).unwrap();

        assert_eq!(hello.endpoint.mtu, MTU);
    }

    #[test]
    fn a_hello_with_an_illegal_path_mtu_is_refused() {
        for mtu in [0, ILLEGAL_MTU] {
            let wire = hello_wire(Endpoint { mtu, ..endpoint() }, Start::Head);

            let refused = hello_decoded(&wire);

            assert_eq!(refused.err().unwrap().kind(), io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn an_admitting_offer_carries_its_shape() {
        let key = Key::random();
        let offer = Offer::Admitted {
            endpoint: endpoint(),
            shape: shape(),
            key,
        };

        let Offer::Admitted {
            shape: got,
            endpoint,
            key: got_key,
        } = offer_round_trip(&offer).unwrap()
        else {
            panic!("an admission");
        };
        assert_eq!(got, shape());
        assert_eq!(endpoint.mtu, MTU);
        assert_eq!(got_key, key);
    }

    #[test]
    fn every_refusal_round_trips() {
        let refusals = [
            Refusal::NotServing,
            Refusal::Mismatch(Why::Schema),
            Refusal::Incomplete(Incomplete {
                complete_from: Some(SLOT),
            }),
            Refusal::Incomplete(Incomplete {
                complete_from: None,
            }),
            Refusal::Failed,
        ];
        for refusal in refusals {
            let Offer::Refused(got) =
                offer_round_trip(&Offer::Refused(refusal_copy(&refusal))).unwrap()
            else {
                panic!("a refusal");
            };
            assert_eq!(got, refusal);
        }
    }

    #[test]
    fn an_offered_ring_too_small_for_its_frame_is_refused() {
        let mut wire = Vec::new();
        Offer::Admitted {
            endpoint: endpoint(),
            shape: shape(),
            key: Key::random(),
        }
        .send(&mut wire)
        .unwrap();
        let capacity_at = Offer::FRAME - KEY - SHAPE;
        wire[capacity_at..][..WORD].copy_from_slice(&(WORD as u64).to_le_bytes());

        let refused = Offer::receive(&mut Cursor::new(wire));

        assert_eq!(refused.err().unwrap().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn an_offered_ring_above_the_largest_is_refused() {
        let mut wire = Vec::new();
        Offer::Admitted {
            endpoint: endpoint(),
            shape: shape(),
            key: Key::random(),
        }
        .send(&mut wire)
        .unwrap();
        let capacity_at = Offer::FRAME - KEY - SHAPE;
        wire[capacity_at..][..WORD].copy_from_slice(&PAST_THE_LARGEST_RING.to_le_bytes());

        let refused = Offer::receive(&mut Cursor::new(wire));

        assert_eq!(refused.err().unwrap().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn a_landing_inside_the_address_space_round_trips() {
        let sent = landing(ADDRESS, ADDRESS + CONTROL_BYTES as u64);

        assert_eq!(landing_round_trip(sent).unwrap(), sent);
    }

    #[test]
    fn a_landing_whose_ring_overflows_the_address_space_is_refused() {
        let past_the_end = u64::MAX - shape().capacity() as u64 + 1;
        let refused = landing_round_trip(landing(ADDRESS, past_the_end));

        assert_eq!(refused.unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn a_landing_whose_control_word_is_unaligned_is_refused() {
        let refused = landing_round_trip(landing(ADDRESS + 1, ADDRESS + CONTROL_BYTES as u64));

        assert_eq!(refused.unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    fn refusal_copy(refusal: &Refusal) -> Refusal {
        match refusal {
            Refusal::NotServing => Refusal::NotServing,
            Refusal::Mismatch(why) => Refusal::Mismatch(*why),
            Refusal::Incomplete(incomplete) => Refusal::Incomplete(Incomplete {
                complete_from: incomplete.complete_from,
            }),
            Refusal::Failed => Refusal::Failed,
        }
    }
}
