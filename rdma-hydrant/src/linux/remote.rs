use {
    super::{
        handshake::{
            Challenge, Endpoint, HANDSHAKE_DEADLINE, Hello, Landing, Offer, Proof, Refusal, Start,
        },
        port::Port,
        proof::{self, Nonce, Pact},
        seats::Token,
        socket::{self, Watched},
        verbs::{Access, AckTimeout, Admits, Block, Domain, QueuePair, Region},
    },
    crate::{
        ConnectError, Secret, SeekError,
        landing::{CONTROL_BYTES, Key, LandingReader, Liveness, Payloads, Shape},
    },
    hydrant::journal::{Copied, Incomplete, Next, Parked, Schema, Source},
    std::{
        io::{self, Read, Write},
        marker::PhantomData,
        net::{SocketAddr, TcpStream, ToSocketAddrs},
        ops::Range,
        os::fd::AsRawFd,
        thread,
        time::{Duration, Instant},
    },
};

const PEEKED_BYTE: usize = 1;
const ONLY_DEVICE: usize = 0;
/// How long a seek waits for the exporter to let go of the connection this reader replaced before. The exporter needs a few milliseconds for it, so this is ample; past it the seat counts as not free.
pub(super) const SETTLE_WITHIN: Duration = Duration::from_millis(500);
const SETTLE_PAUSE: Duration = Duration::from_millis(2);

/// The settings of a [`Remote`], started by [`Remote::dialing`] and finished by [`Dialing::connect`].
pub struct Dialing<M: Schema, A> {
    addr: A,
    secret: Option<Secret>,
    payloads: Payloads,
    meta: PhantomData<fn() -> M>,
}

impl<M: Schema, A: ToSocketAddrs> Dialing<M, A> {
    /// Proves `secret` to the exporter and makes the exporter prove it. Both ends hold the same secret or neither does: otherwise connecting fails with [`ConnectError::Unauthenticated`]. The secret is cloned, and the reader keeps the clone for its seeks.
    pub fn secret(self, secret: &Secret) -> Self {
        Self {
            secret: Some(secret.clone()),
            ..self
        }
    }

    /// Makes the reader lend each payload as the bytes in its ring instead of copying them out.
    ///
    /// # Safety
    ///
    /// A lent payload is a `&[u8]` over memory the exporter's NIC writes without asking the reader, so nothing on this machine can keep it unchanged. The caller promises that from the moment the reader delivers an event until the reader is next borrowed mutably, nothing writes a byte of that event's frame:
    ///
    /// - the exporter is a correct exporter of this crate, which never writes past the bytes the reader reported consumed, and the reader does not report a held event consumed;
    /// - nothing else can write the ring through the queue pair: the data path is a network on which no one forges RoCE packets.
    ///
    /// The reader checks a frame's seals and its checksum before it delivers it, so the promise covers only what happens after that. If it is broken, bytes change under a live shared slice, which is undefined behaviour and not merely a wrong payload.
    pub unsafe fn trusting(self) -> Self {
        Self {
            payloads: Payloads::Lent,
            ..self
        }
    }

    /// Connects to the exporter and returns a reader at the head of the stream: it receives the events exported from then on.
    ///
    /// Blocks for the TCP connection, the handshake, the registration of the ring with the device and the exporter's first write into the ring. Each wait is bounded by the handshake deadline.
    ///
    /// # Errors
    ///
    /// A [`ConnectError`] says why. On platforms other than Linux, always [`ConnectError::Io`] of kind `Unsupported`.
    pub fn connect(self) -> Result<Remote<M>, ConnectError> {
        Ok(Remote::start(
            self.addr,
            Moving {
                start: Start::Head,
                replacing: None,
                continuing: None,
            },
            self.payloads,
            self.secret,
        )?)
    }
}

/// The reading end: a [`Source`] over a ring in this process that an exporter fills with RDMA writes.
///
/// `next` polls the ring and never blocks or sends anything. `park` spins for up to 20 ms instead of sleeping, because nothing wakes a reader when its ring is written. A reader that falls a whole ring behind is lapped, and `Next::Lapped` says where it resumes. `Next::Gone` means the exporter went away, or the ring held a frame that was sealed and malformed or whose checksum still failed after one second. `seek` is [`Remote::seek_to`] without the reason. Dropping the reader closes its connection, which the exporter takes as its leaving.
///
/// A frame is delivered only once the seal at each of its ends and its keyed 64-bit checksum match, so an event is never delivered half-landed or taken for another. The checksum is not a message authentication code: someone who watches the data path can work the key out, so it does not prove who wrote a frame, and the events cross the network in clear.
///
/// The reader [`Remote::connect`] returns copies each frame out of its ring once, checks that copy and lends payloads from it, so a later write to the ring cannot change what it delivered. The reader of [`Remote::connect_trusting`] lends from the ring itself.
pub struct Remote<M: Schema> {
    addr: SocketAddr,
    secret: Option<Secret>,
    pub(super) seat: Option<Token>,
    generation: u64,
    _pair: QueuePair,
    _control: Region,
    _ring: Region,
    reader: LandingReader<M, Peer>,
}

impl<M: Schema> Remote<M> {
    /// Starts the settings of a reader of the exporter at `addr`: no secret, and payloads copied out of the ring, unless set.
    pub fn dialing<A: ToSocketAddrs>(addr: A) -> Dialing<M, A> {
        Dialing {
            addr,
            secret: None,
            payloads: Payloads::Copied,
            meta: PhantomData,
        }
    }

    /// A reader with no secret that copies payloads out of its ring: `Remote::dialing(addr).connect()`. See [`Dialing::connect`] for what blocks and what fails.
    pub fn connect(addr: impl ToSocketAddrs) -> Result<Self, ConnectError> {
        Self::dialing(addr).connect()
    }

    /// Connects a reader that lends each payload as the bytes in its ring instead of copying them out.
    ///
    /// # Safety
    ///
    /// The same promise as [`Dialing::trusting`], about the exporter at `addr` and the network to it: nothing writes a byte of an event's frame from the moment the reader delivers it until the reader is next borrowed mutably. If that is broken, bytes change under a live shared slice, which is undefined behaviour.
    pub unsafe fn connect_trusting(addr: impl ToSocketAddrs) -> Result<Self, ConnectError> {
        // SAFETY: the caller upholds `trusting`'s contract, which is this function's
        unsafe { Self::dialing(addr).trusting() }.connect()
    }

    /// What tells the journal this reader was admitted to from every other one, a later one shared in the same directory among them. A reader that connects again and is given another generation follows another journal, and no position it kept from the first says anything of it.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Moves to `slot` as `seek` does, and says why when it could not: `SeekError::Busy` is worth another try, since a seat frees when a reader that started from a slot leaves. It moves only inside the journal it was admitted to: when the exporter follows another by now, which was shared in its place, that is `SeekError::Reshared`. A reader that started from a slot keeps its seat, and waits up to half a second here when the exporter has not yet let go of the connection its last seek replaced. It does not wait when another connection is replacing it on its seat, which it did not open itself: that is `SeekError::Contested`, at once.
    pub fn seek_to(&mut self, slot: u64) -> Result<(), SeekError> {
        let moving = Moving {
            start: Start::Slot(slot),
            replacing: self.seat,
            continuing: Some(self.generation),
        };
        let payloads = self.reader.payloads();
        *self = settled(|| Self::start(self.addr, moving, payloads, self.secret.clone()))?;
        Ok(())
    }

    pub(super) fn start(
        addr: impl ToSocketAddrs,
        moving: Moving,
        payloads: Payloads,
        secret: Option<Secret>,
    ) -> Result<Self, Unstarted> {
        let mut stream = socket::dial(addr, HANDSHAKE_DEADLINE)?;
        let addr = stream.peer_addr()?;
        let port = Port::carrying(stream.local_addr()?.ip())?;
        let domain = Domain::open(&port.device)?;
        let block = Block::open(&domain, ONLY_DEVICE)?;
        let pair = QueuePair::create(&block, domain.link(port.number)?)?
            .ok_or_else(|| io::Error::other("a fresh completion queue has no room"))?;
        let hello = Hello {
            schema: M::SCHEMA,
            endpoint: pair.endpoint(&port),
            start: moving.start,
            replacing: moving.replacing,
            continuing: moving.continuing,
            nonce: proof::claim(secret.as_ref())?,
        };
        let Offered {
            endpoint,
            shape,
            key,
            token,
            generation,
            mut pact,
        } = offer(&mut stream, &hello, secret.as_ref())?;
        let mut reader = LandingReader::new(shape, key, Peer(stream.try_clone()?), payloads)?;
        let control = domain.register(reader.control_at(), CONTROL_BYTES, Access::Control)?;
        let ring = domain.register(reader.ring_at(), reader.capacity(), Access::Ring)?;
        let timeout = AckTimeout::after(stream.round_trip()?);
        pair.connect(&port, &endpoint, Admits::WritesAndReads, timeout)?;
        let landing = Landing {
            control_at: reader.control_at().as_ptr() as u64,
            control_rkey: control.rkey(),
            ring_at: reader.ring_at().as_ptr() as u64,
            ring_rkey: ring.rkey(),
        };
        stream.write_all(&landing.frame(pact.as_mut()))?;
        joined(&mut reader)?;
        Ok(Self {
            addr,
            secret,
            seat: token,
            generation,
            _pair: pair,
            _control: control,
            _ring: ring,
            reader,
        })
    }
}

impl<M: Schema> Source<M> for Remote<M> {
    fn next(&mut self) -> Next<'_, M> {
        self.reader.next()
    }

    fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied {
        self.reader.copy(range, out)
    }

    fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
        self.reader.copy_into(range, out)
    }

    fn lend(&self, range: Range<usize>) -> Option<&[u8]> {
        self.reader.lend(range)
    }

    fn park(&mut self) -> Parked {
        self.reader.park()
    }

    fn seek(&mut self, slot: u64) -> Result<(), Incomplete> {
        Ok(self.seek_to(slot)?)
    }
}

fn joined<M: Schema>(reader: &mut LandingReader<M, Peer>) -> io::Result<()> {
    let started = Instant::now();
    while started.elapsed() < HANDSHAKE_DEADLINE {
        match reader.park() {
            Parked::Woken => return Ok(()),
            Parked::Gone => return Err(io::ErrorKind::ConnectionReset.into()),
            Parked::TimedOut => {}
        }
    }
    Err(io::ErrorKind::TimedOut.into())
}

/// Where a connection starts, the seat it stays on when it replaces one that started from a slot, and the generation of the journal it stays in when it replaces any.
#[derive(Clone, Copy)]
pub(super) struct Moving {
    pub(super) start: Start,
    pub(super) replacing: Option<Token>,
    pub(super) continuing: Option<u64>,
}

/// Starts a connection, again after a short sleep for as long as the exporter says the reader's seat is settling and the wait for that is not over.
pub(super) fn settled<T>(mut start: impl FnMut() -> Result<T, Unstarted>) -> Result<T, Unstarted> {
    let began = Instant::now();
    loop {
        match start() {
            Err(Unstarted::Settling) if began.elapsed() < SETTLE_WITHIN => {
                thread::sleep(SETTLE_PAUSE);
            }
            started => return started,
        }
    }
}

struct Offered {
    endpoint: Endpoint,
    shape: Shape,
    key: Key,
    token: Option<Token>,
    generation: u64,
    pact: Option<Pact>,
}

fn offer(
    stream: &mut TcpStream,
    hello: &Hello,
    secret: Option<&Secret>,
) -> Result<Offered, Unstarted> {
    let said = hello.frame();
    stream.write_all(&said)?;
    let mut pact = prove(stream, secret.zip(hello.nonce), &said)?;
    let mut heard = [0; Offer::FRAME];
    stream.read_exact(&mut heard)?;
    match Offer::read(&heard, pact.as_mut())? {
        Offer::Admitted {
            endpoint,
            shape,
            key,
            token,
            generation,
        } => Ok(Offered {
            endpoint,
            shape,
            key,
            token,
            generation,
            pact,
        }),
        Offer::Refused(refusal) => Err(refusal.into()),
    }
}

fn prove(
    stream: &mut TcpStream,
    claim: Option<(&Secret, Nonce)>,
    said: &[u8],
) -> Result<Option<Pact>, Unstarted> {
    let Some((secret, nonce)) = claim else {
        return Ok(None);
    };
    let mut heard = [0; Challenge::FRAME];
    stream.read_exact(&mut heard)?;
    let mut pact = Challenge::read(&heard, secret, &nonce, said).ok_or(Refusal::Unauthenticated)?;
    stream.write_all(&Proof::frame(&mut pact))?;
    Ok(Some(pact))
}

#[derive(Debug)]
pub(super) enum Unstarted {
    Incomplete(Incomplete),
    /// The exporter cannot seat this reader's replacement yet, and can a moment later.
    Settling,
    /// Another connection is replacing this reader on its seat.
    Contested,
    /// The exporter follows another journal than the one this reader was admitted to.
    Reshared,
    Failed(ConnectError),
}

impl From<io::Error> for Unstarted {
    fn from(error: io::Error) -> Self {
        Self::Failed(error.into())
    }
}

impl From<Refusal> for Unstarted {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Incomplete(incomplete) => Self::Incomplete(incomplete),
            Refusal::Settling => Self::Settling,
            Refusal::Contested => Self::Contested,
            Refusal::Reshared => Self::Reshared,
            refusal => Self::Failed(refusal.into()),
        }
    }
}

impl From<Unstarted> for SeekError {
    fn from(unstarted: Unstarted) -> Self {
        match unstarted {
            Unstarted::Incomplete(incomplete) => Self::Incomplete(incomplete),
            Unstarted::Settling | Unstarted::Failed(ConnectError::Busy) => Self::Busy,
            Unstarted::Contested => Self::Contested,
            Unstarted::Reshared => Self::Reshared,
            Unstarted::Failed(error) => Self::Failed(error),
        }
    }
}

impl From<Unstarted> for ConnectError {
    fn from(unstarted: Unstarted) -> Self {
        match unstarted {
            Unstarted::Incomplete(incomplete) => Refusal::Incomplete(incomplete).into(),
            Unstarted::Settling => Self::Busy,
            Unstarted::Contested => Refusal::Contested.into(),
            Unstarted::Reshared => Refusal::Reshared.into(),
            Unstarted::Failed(error) => error,
        }
    }
}

struct Peer(TcpStream);

impl Liveness for Peer {
    fn gone(&mut self) -> bool {
        let mut byte = 0_u8;
        // SAFETY: a peek of at most one byte into a local, on a descriptor open for the life of `self`, that never blocks
        let peeked = unsafe {
            libc::recv(
                self.0.as_raw_fd(),
                (&raw mut byte).cast(),
                PEEKED_BYTE,
                libc::MSG_PEEK | libc::MSG_DONTWAIT,
            )
        };
        let waiting = peeked < 0
            && matches!(
                io::Error::last_os_error().kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            );
        !waiting
    }
}
