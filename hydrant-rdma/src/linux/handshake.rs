use {
    super::{
        ffi,
        proof::{NONCE, Nonce, Pact, Role, TAG},
        seats::Token,
    },
    crate::{
        ConnectError, Secret,
        landing::{CONTROL_BYTES, Key, Shape},
    },
    hydrant::journal::{AttachError, Incomplete, Why},
    std::{io, net::Ipv6Addr, time::Duration},
};

pub(super) const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(5);

const MAGIC: [u8; 8] = *b"HYDRRDMA";
const VERSION: u32 = 12;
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
const PROOF: usize = HALF + NONCE;
const TOKEN: usize = size_of::<Token>();
const GENERATION: usize = WORD;
const FROM_HEAD: u32 = 0;
const FROM_SLOT: u32 = 1;
const NO_SLOT: u64 = 0;
const ADMITTED: u32 = 0;
const NOT_SERVING: u32 = 1;
const MISMATCH: u32 = 2;
const INCOMPLETE: u32 = 3;
const FAILED: u32 = 4;
const UNAUTHENTICATED: u32 = 5;
const CHALLENGED: u32 = 6;
const BUSY: u32 = 7;
const SETTLING: u32 = 8;
const CONTESTED: u32 = 9;
const RESHARED: u32 = 10;
const PLAIN: u32 = 0;
const PROVEN: u32 = 1;
const NO_NONCE: Nonce = [0; NONCE];
const NO_TOKEN: Token = [0; TOKEN];
/// No journal has it: a generation is never zero.
const NO_GENERATION: u64 = 0;
const NO_PAD: u64 = 0;
const NO_DETAIL: u64 = 0;
const NO_FLOOR: u64 = 0;
const UNPROVEN: &str = "handshake: the reader did not prove the secret";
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
    /// The token of the seat this caller already holds, when it is moving to another slot.
    pub(super) replacing: Option<Token>,
    /// The generation of the journal this caller was admitted to, when it moves from a connection it has: it is admitted only to that journal.
    pub(super) continuing: Option<u64>,
    pub(super) nonce: Option<Nonce>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Refusal {
    NotServing,
    Mismatch(Why),
    Incomplete(Incomplete),
    Unauthenticated,
    Busy,
    /// The caller's seat cannot take its replacement yet, because the exporter is still letting go of the connection the caller replaced before; the same hello is admitted a moment later.
    Settling,
    /// Another connection is already replacing the reader whose token the caller showed; the same hello is refused for as long as that one lasts.
    Contested,
    /// The exporter no longer follows the journal the caller named: another one was shared in its place, and a position in the one says nothing of the other.
    Reshared,
    Failed,
}

pub(super) enum Offer {
    Admitted {
        endpoint: Endpoint,
        shape: Shape,
        key: Key,
        /// What the reader shows to move to another slot on the seat it was given, when it was given one.
        token: Option<Token>,
        /// The generation of the journal the reader is admitted to, which it names when it moves.
        generation: u64,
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
    pub(super) const FRAME: usize = PREAMBLE + WORD + ENDPOINT + START + TOKEN + GENERATION + PROOF;

    pub(super) fn frame(&self) -> Vec<u8> {
        let mut frame = Frame::new();
        frame.wide(self.schema);
        self.endpoint.put(&mut frame);
        let (kind, slot) = match self.start {
            Start::Head => (FROM_HEAD, NO_SLOT),
            Start::Slot(slot) => (FROM_SLOT, slot),
        };
        frame.word(kind);
        frame.wide(slot);
        frame.token(&self.replacing);
        frame.wide(self.continuing.unwrap_or(NO_GENERATION));
        let (proof, nonce) = match &self.nonce {
            None => (PLAIN, &NO_NONCE),
            Some(nonce) => (PROVEN, nonce),
        };
        frame.word(proof);
        frame.0.extend_from_slice(nonce);
        frame.0
    }

    pub(super) fn decode(frame: &[u8; Self::FRAME]) -> io::Result<Self> {
        let mut fields = Fields::after_preamble(frame)?;
        Ok(Self {
            schema: fields.wide()?,
            endpoint: fields.endpoint()?,
            start: fields.start()?,
            replacing: fields.token()?,
            continuing: fields.generation()?,
            nonce: fields.proof()?,
        })
    }
}

impl Offer {
    const HEAD: usize = PREAMBLE + VERDICT + ENDPOINT + SHAPE + KEY + TOKEN + GENERATION;
    pub(super) const FRAME: usize = Self::HEAD + NONCE + TAG;

    pub(super) fn frame(&self, pact: Option<&mut Pact>) -> Vec<u8> {
        match pact {
            None => {
                let mut frame = self.head(NO_PAD);
                frame.resize(Self::FRAME, 0);
                frame
            }
            Some(pact) => {
                let mut frame = self.head(pact.pad());
                frame.extend_from_slice(pact.exporter_nonce());
                pact.sign(Role::Exporter, frame)
            }
        }
    }

    fn nonce(frame: &[u8; Self::FRAME]) -> Nonce {
        let mut nonce = NO_NONCE;
        nonce.copy_from_slice(&frame[Self::HEAD..][..NONCE]);
        nonce
    }

    pub(super) fn read(frame: &[u8; Self::FRAME], pact: Option<&mut Pact>) -> io::Result<Self> {
        let Some(pact) = pact else {
            return Self::decode(&frame[..Self::HEAD], NO_PAD);
        };
        match pact.check(Role::Exporter, frame) {
            Some(body) => Self::decode(&body[..Self::HEAD], pact.pad()),
            None => Ok(Self::Refused(Refusal::Unauthenticated)),
        }
    }

    fn head(&self, pad: u64) -> Vec<u8> {
        let mut frame = Frame::new();
        match self {
            Self::Admitted {
                endpoint,
                shape,
                key,
                token,
                generation,
            } => {
                frame.word(ADMITTED);
                frame.wide(NO_DETAIL);
                endpoint.put(&mut frame);
                frame.wide(shape.capacity() as u64);
                frame.wide(shape.largest_frame() as u64);
                frame.wide(key.bits() ^ pad);
                frame.token(token);
                frame.wide(*generation);
            }
            Self::Refused(refusal) => {
                let (verdict, detail) = refusal.code();
                frame.word(verdict);
                frame.wide(detail);
                frame.0.resize(Self::HEAD, 0);
            }
        }
        frame.0
    }

    fn decode(head: &[u8], pad: u64) -> io::Result<Self> {
        let mut fields = Fields::after_preamble(head)?;
        let (verdict, detail) = (fields.word()?, fields.wide()?);
        match verdict {
            ADMITTED => Ok(Self::Admitted {
                endpoint: fields.endpoint()?,
                shape: fields.shape()?,
                key: fields.key(pad)?,
                token: fields.token()?,
                generation: fields
                    .generation()?
                    .ok_or_else(|| malformed("a journal of no generation"))?,
            }),
            refused => Refusal::of(refused, detail).map(Self::Refused),
        }
    }
}

pub(super) struct Challenge;

impl Challenge {
    pub(super) const FRAME: usize = Offer::FRAME;

    pub(super) fn frame(pact: &mut Pact) -> Vec<u8> {
        let mut frame = Frame::new();
        frame.word(CHALLENGED);
        frame.0.resize(Offer::HEAD, 0);
        frame.0.extend_from_slice(pact.exporter_nonce());
        frame.0.resize(Self::FRAME, 0);
        pact.hear(&frame.0);
        frame.0
    }

    pub(super) fn read(
        frame: &[u8; Self::FRAME],
        secret: &Secret,
        reader: &Nonce,
        hello: &[u8],
    ) -> Option<Pact> {
        let mut fields = Fields::after_preamble(frame).ok()?;
        if fields.word().ok()? != CHALLENGED {
            return None;
        }
        let mut pact = Pact::new(secret, reader, &Offer::nonce(frame), hello);
        pact.hear(frame);
        Some(pact)
    }
}

pub(super) struct Proof;

impl Proof {
    pub(super) const FRAME: usize = PREAMBLE + TAG;

    pub(super) fn frame(pact: &mut Pact) -> Vec<u8> {
        pact.sign(Role::Reader, Frame::new().0)
    }

    pub(super) fn holds(frame: &[u8; Self::FRAME], pact: &mut Pact) -> bool {
        pact.check(Role::Reader, frame)
            .is_some_and(|body| Fields::after_preamble(body).is_ok())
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
            Self::Unauthenticated => (UNAUTHENTICATED, NO_DETAIL),
            Self::Busy => (BUSY, NO_DETAIL),
            Self::Settling => (SETTLING, NO_DETAIL),
            Self::Contested => (CONTESTED, NO_DETAIL),
            Self::Reshared => (RESHARED, NO_DETAIL),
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
            UNAUTHENTICATED => Ok(Self::Unauthenticated),
            BUSY => Ok(Self::Busy),
            SETTLING => Ok(Self::Settling),
            CONTESTED => Ok(Self::Contested),
            RESHARED => Ok(Self::Reshared),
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
            _ => Self::Failed,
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
            Refusal::Unauthenticated => Self::Unauthenticated,
            Refusal::Busy | Refusal::Settling => Self::Busy,
            Refusal::Incomplete(_) | Refusal::Contested | Refusal::Reshared | Refusal::Failed => {
                Self::Io(io::Error::other("the exporter could not attach"))
            }
        }
    }
}

impl Landing {
    const BODY: usize = PREAMBLE + LANDING;
    pub(super) const FRAME: usize = Self::BODY + TAG;

    pub(super) fn frame(&self, pact: Option<&mut Pact>) -> Vec<u8> {
        let mut frame = Frame::new();
        frame.wide(self.control_at);
        frame.word(self.control_rkey);
        frame.wide(self.ring_at);
        frame.word(self.ring_rkey);
        match pact {
            None => {
                frame.0.resize(Self::FRAME, 0);
                frame.0
            }
            Some(pact) => pact.sign(Role::Reader, frame.0),
        }
    }

    pub(super) fn read(
        frame: &[u8; Self::FRAME],
        shape: Shape,
        pact: Option<&mut Pact>,
    ) -> io::Result<Self> {
        let body = match pact {
            None => &frame[..Self::BODY],
            Some(pact) => pact
                .check(Role::Reader, frame)
                .ok_or_else(|| io::Error::new(io::ErrorKind::PermissionDenied, UNPROVEN))?,
        };
        Self::decode(body, shape)
    }

    fn decode(body: &[u8], shape: Shape) -> io::Result<Self> {
        let mut fields = Fields::after_preamble(body)?;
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

    fn token(&mut self, token: &Option<Token>) {
        self.0
            .extend_from_slice(token.as_ref().unwrap_or(&NO_TOKEN));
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

    fn key(&mut self, pad: u64) -> io::Result<Key> {
        Key::from_bits(self.wide()? ^ pad).ok_or_else(|| malformed("an unmarked key"))
    }

    fn token(&mut self) -> io::Result<Option<Token>> {
        Ok(Some(self.take::<TOKEN>()?).filter(|token| *token != NO_TOKEN))
    }

    fn generation(&mut self) -> io::Result<Option<u64>> {
        Ok(Some(self.wide()?).filter(|generation| *generation != NO_GENERATION))
    }

    fn proof(&mut self) -> io::Result<Option<Nonce>> {
        match (self.word()?, self.take::<NONCE>()?) {
            (PLAIN, NO_NONCE) => Ok(None),
            (PROVEN, nonce) => Ok(Some(nonce)),
            _ => Err(malformed("an unknown proof")),
        }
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
    use {
        super::{super::proof, *},
        crate::Secret,
    };

    const LARGEST_PAYLOAD: usize = 4096;
    const FLIPPED_EVERY: usize = if cfg!(miri) { 97 } else { 1 };
    const ADDRESS: u64 = 1 << 20;
    const CONTROL_RKEY: u32 = 7;
    const RING_RKEY: u32 = 8;
    const SLOT: u64 = 42;
    const PAST_THE_LARGEST_RING: u64 = 1 << 62;
    const MTU: u32 = 3;
    const ILLEGAL_MTU: u32 = 6;
    const SECRET_BYTE: u8 = 0x5a;
    const WRONG_BYTE: u8 = 0xa5;
    const FLIPPED_BIT: u8 = 1;
    const SEAT_TOKEN: Token = [0x3c; TOKEN];
    const JOURNAL: u64 = 0x6a6f_7572_6e61_6c31;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Message {
        Hello,
        Challenge,
        Proof,
        Offer,
        Landing,
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Ended {
        Joined,
        Refused(Refusal),
        Unproven,
        Malformed,
        WrongKey,
    }

    fn secret(byte: u8) -> Secret {
        Secret::from_bytes([byte; Secret::BYTES])
    }

    fn tampered(mut frame: Vec<u8>, message: Message, tamper: Option<(Message, usize)>) -> Vec<u8> {
        if let Some((tampered, at)) = tamper
            && tampered == message
        {
            frame[at] ^= FLIPPED_BIT;
        }
        frame
    }

    fn handshake(
        reader: Option<&Secret>,
        exporter: Option<&Secret>,
        tamper: Option<(Message, usize)>,
    ) -> Ended {
        let key = Key::random();
        let nonce = proof::claim(reader).unwrap();
        let said = Hello {
            schema: SLOT,
            endpoint: endpoint(),
            start: Start::Slot(SLOT),
            replacing: Some(SEAT_TOKEN),
            continuing: Some(JOURNAL),
            nonce,
        }
        .frame();
        let heard = tampered(said.clone(), Message::Hello, tamper);
        let Ok(hello) = Hello::decode(sized(&heard)) else {
            return Ended::Malformed;
        };
        let (first, mut exporter_pact) = match Pact::answering(exporter, hello.nonce, &heard) {
            Ok(Some(mut pact)) => (Challenge::frame(&mut pact), Some(pact)),
            Ok(None) => (admitting(key).frame(None), None),
            Err(refusal) => (Offer::Refused(refusal).frame(None), None),
        };
        let mut reader_pact = None;
        let mut offer = first;
        if let Some((secret, nonce)) = reader.zip(nonce) {
            let challenge = tampered(offer, Message::Challenge, tamper);
            let Some(mut pact) = Challenge::read(sized(&challenge), secret, &nonce, &said) else {
                return Ended::Refused(Refusal::Unauthenticated);
            };
            let proof = tampered(Proof::frame(&mut pact), Message::Proof, tamper);
            offer = match exporter_pact.as_mut() {
                Some(exporting) => match Proof::holds(sized(&proof), exporting) {
                    true => admitting(key).frame(Some(exporting)),
                    false => Offer::Refused(Refusal::Unauthenticated).frame(None),
                },
                None => Offer::Refused(Refusal::Unauthenticated).frame(None),
            };
            reader_pact = Some(pact);
        }
        let offer = tampered(offer, Message::Offer, tamper);
        let got = match Offer::read(sized(&offer), reader_pact.as_mut()) {
            Ok(Offer::Admitted { key, .. }) => key,
            Ok(Offer::Refused(refusal)) => return Ended::Refused(refusal),
            Err(_) => return Ended::Malformed,
        };
        let sent = landing(ADDRESS, ADDRESS + CONTROL_BYTES as u64).frame(reader_pact.as_mut());
        let sent = tampered(sent, Message::Landing, tamper);
        match Landing::read(sized(&sent), shape(), exporter_pact.as_mut()) {
            Ok(_) if got == key => Ended::Joined,
            Ok(_) => Ended::WrongKey,
            Err(error) if error.kind() == io::ErrorKind::PermissionDenied => Ended::Unproven,
            Err(_) => Ended::Malformed,
        }
    }

    fn sized<const N: usize>(frame: &[u8]) -> &[u8; N] {
        frame.try_into().unwrap()
    }

    fn admitting(key: Key) -> Offer {
        Offer::Admitted {
            endpoint: endpoint(),
            shape: shape(),
            key,
            token: Some(SEAT_TOKEN),
            generation: JOURNAL,
        }
    }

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
        let wire = landing.frame(None);
        Landing::read(wire.as_slice().try_into().unwrap(), shape(), None)
    }

    fn offer_round_trip(offer: &Offer) -> io::Result<Offer> {
        let wire = offer.frame(None);
        assert_eq!(wire.len(), Offer::FRAME);
        Offer::read(wire.as_slice().try_into().unwrap(), None)
    }

    fn offer_with_capacity(capacity: u64) -> io::Result<Offer> {
        let mut wire = admitting(Key::random()).frame(None);
        let capacity_at = Offer::HEAD - GENERATION - TOKEN - KEY - SHAPE;
        wire[capacity_at..][..WORD].copy_from_slice(&capacity.to_le_bytes());
        Offer::read(wire.as_slice().try_into().unwrap(), None)
    }

    fn hello_wire(endpoint: Endpoint, start: Start) -> Vec<u8> {
        Hello {
            schema: SLOT,
            endpoint,
            start,
            replacing: None,
            continuing: None,
            nonce: None,
        }
        .frame()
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

        let Offer::Admitted {
            shape: got,
            endpoint,
            key: got_key,
            token,
            generation,
        } = offer_round_trip(&admitting(key)).unwrap()
        else {
            panic!("an admission");
        };
        assert_eq!(got, shape());
        assert_eq!(endpoint.mtu, MTU);
        assert_eq!(got_key, key);
        assert_eq!(token, Some(SEAT_TOKEN));
        assert_eq!(generation, JOURNAL);
    }

    #[test]
    fn a_hello_names_the_generation_it_continues_or_none_and_an_offer_always_names_its_own() {
        let continuing = |continuing| {
            let hello = Hello {
                continuing,
                ..hello_decoded(&hello_wire(endpoint(), Start::Slot(SLOT))).unwrap()
            };
            hello_decoded(&hello.frame()).unwrap().continuing
        };
        let mut unnamed = admitting(Key::random()).frame(None);
        unnamed[Offer::HEAD - GENERATION..][..GENERATION]
            .copy_from_slice(&NO_GENERATION.to_le_bytes());

        assert_eq!(continuing(Some(JOURNAL)), Some(JOURNAL));
        assert_eq!(continuing(None), None);
        let refused = Offer::read(unnamed.as_slice().try_into().unwrap(), None);
        assert_eq!(refused.err().unwrap().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn a_hello_and_an_offer_carry_a_seat_token_or_none() {
        let replacing = |replacing| {
            let hello = Hello {
                replacing,
                ..hello_decoded(&hello_wire(endpoint(), Start::Slot(SLOT))).unwrap()
            };
            hello_decoded(&hello.frame()).unwrap().replacing
        };
        let unseated = Offer::Admitted {
            endpoint: endpoint(),
            shape: shape(),
            key: Key::random(),
            token: None,
            generation: JOURNAL,
        };

        assert_eq!(replacing(Some(SEAT_TOKEN)), Some(SEAT_TOKEN));
        assert_eq!(replacing(None), None);
        assert!(matches!(
            offer_round_trip(&unseated).unwrap(),
            Offer::Admitted { token: None, .. }
        ));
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
            Refusal::Unauthenticated,
            Refusal::Busy,
            Refusal::Settling,
            Refusal::Contested,
            Refusal::Reshared,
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
        let refused = offer_with_capacity(WORD as u64);

        assert_eq!(refused.err().unwrap().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn an_offered_ring_above_the_largest_is_refused() {
        let refused = offer_with_capacity(PAST_THE_LARGEST_RING);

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
            Refusal::Unauthenticated => Refusal::Unauthenticated,
            Refusal::Busy => Refusal::Busy,
            Refusal::Settling => Refusal::Settling,
            Refusal::Contested => Refusal::Contested,
            Refusal::Reshared => Refusal::Reshared,
            Refusal::Failed => Refusal::Failed,
        }
    }

    #[test]
    fn peers_holding_the_same_secret_or_none_join_with_the_exporters_key() {
        let shared = secret(SECRET_BYTE);

        assert_eq!(handshake(Some(&shared), Some(&shared), None), Ended::Joined);
        assert_eq!(handshake(None, None, None), Ended::Joined);
    }

    #[test]
    fn a_reader_with_a_wrong_secret_refuses_the_exporter_that_cannot_prove_its_own() {
        let ended = handshake(Some(&secret(WRONG_BYTE)), Some(&secret(SECRET_BYTE)), None);

        assert_eq!(ended, Ended::Refused(Refusal::Unauthenticated));
    }

    #[test]
    fn an_exporter_with_a_secret_refuses_a_reader_without_one() {
        let ended = handshake(None, Some(&secret(SECRET_BYTE)), None);

        assert_eq!(ended, Ended::Refused(Refusal::Unauthenticated));
        assert!(matches!(
            ConnectError::from(Refusal::Unauthenticated),
            ConnectError::Unauthenticated
        ));
    }

    #[test]
    fn a_reader_with_a_secret_refuses_an_exporter_without_one() {
        let ended = handshake(Some(&secret(SECRET_BYTE)), None, None);

        assert_eq!(ended, Ended::Refused(Refusal::Unauthenticated));
    }

    #[test]
    fn a_flipped_bit_anywhere_in_any_message_fails_the_handshake() {
        let shared = secret(SECRET_BYTE);
        let messages = [
            (Message::Hello, Hello::FRAME),
            (Message::Challenge, Challenge::FRAME),
            (Message::Proof, Proof::FRAME),
            (Message::Offer, Offer::FRAME),
            (Message::Landing, Landing::FRAME),
        ];
        for (message, len) in messages {
            for at in (0..len).step_by(FLIPPED_EVERY) {
                let ended = handshake(Some(&shared), Some(&shared), Some((message, at)));

                assert_ne!(ended, Ended::Joined, "byte {at} of the {message:?}");
            }
        }
    }

    #[test]
    fn a_tampered_landing_is_refused_as_unproven() {
        let shared = secret(SECRET_BYTE);
        let ended = handshake(
            Some(&shared),
            Some(&shared),
            Some((Message::Landing, PREAMBLE)),
        );

        assert_eq!(ended, Ended::Unproven);
    }

    #[test]
    fn the_seal_key_never_crosses_in_clear_once_a_secret_is_set() {
        let shared = secret(SECRET_BYTE);
        let key = Key::random();
        let hello = Hello {
            schema: SLOT,
            endpoint: endpoint(),
            start: Start::Head,
            replacing: None,
            continuing: None,
            nonce: proof::claim(Some(&shared)).unwrap(),
        }
        .frame();
        let mut pact = Pact::answering(
            Some(&shared),
            Hello::decode(hello.as_slice().try_into().unwrap())
                .unwrap()
                .nonce,
            &hello,
        )
        .unwrap();

        let wire = admitting(key).frame(pact.as_mut());
        let unsealed = admitting(key).frame(None);

        let key_at = Offer::HEAD - GENERATION - TOKEN - KEY;
        assert_eq!(unsealed[key_at..][..KEY], key.bits().to_le_bytes());
        assert_ne!(wire[key_at..][..KEY], key.bits().to_le_bytes());
    }
}
