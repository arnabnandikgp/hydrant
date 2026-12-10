use {
    super::{
        handshake::{HANDSHAKE_DEADLINE, Hello, Landing, Offer, Refusal, Start},
        port::Port,
        socket::{self, Watched},
        verbs::{Access, AckTimeout, Admits, Domain, QueuePair, Region},
    },
    crate::{
        ConnectError,
        landing::{CONTROL_BYTES, Key, LandingReader, Liveness},
    },
    hydrant::journal::{Copied, Incomplete, Next, Parked, Schema, Source},
    std::{
        io,
        net::{Shutdown, SocketAddr, TcpStream, ToSocketAddrs},
        ops::Range,
        os::fd::AsRawFd,
    },
};

const PEEKED_BYTE: usize = 1;

pub struct Remote<M: Schema> {
    addr: SocketAddr,
    stream: TcpStream,
    _pair: QueuePair,
    _control: Region,
    _ring: Region,
    reader: LandingReader<M, Peer>,
}

impl<M: Schema> Remote<M> {
    pub fn connect(addr: impl ToSocketAddrs) -> Result<Self, ConnectError> {
        Ok(Self::start(addr, Start::Head)?)
    }

    fn restart(&mut self, start: Start) -> Result<(), Unstarted> {
        match Self::start(self.addr, start) {
            Ok(remote) => {
                *self = remote;
                Ok(())
            }
            Err(unstarted) => {
                self.reader.close();
                Err(unstarted)
            }
        }
    }

    fn start(addr: impl ToSocketAddrs, start: Start) -> Result<Self, Unstarted> {
        let mut stream = socket::dial(addr, HANDSHAKE_DEADLINE)?;
        let addr = stream.peer_addr()?;
        let port = Port::carrying(stream.local_addr()?.ip())?;
        let domain = Domain::open(&port)?;
        let pair = QueuePair::create(&domain)?;
        let hello = Hello {
            schema: M::SCHEMA,
            endpoint: pair.endpoint(&port),
            start,
        };
        hello.send(&mut stream)?;
        let (endpoint, shape) = match Offer::receive(&mut stream)? {
            Offer::Admitted { endpoint, shape } => (endpoint, shape),
            Offer::Refused(refusal) => return Err(refusal.into()),
        };
        let key = Key::random();
        let reader = LandingReader::new(shape, key, Peer(stream.try_clone()?))?;
        let control = domain.register(reader.control_at(), CONTROL_BYTES, Access::Control)?;
        let ring = domain.register(reader.ring_at(), reader.capacity(), Access::Ring)?;
        let timeout = AckTimeout::after(stream.round_trip()?);
        pair.connect(&port, &endpoint, Admits::WritesAndReads, timeout)?;
        Landing {
            control_at: reader.control_at().as_ptr() as u64,
            control_rkey: control.rkey(),
            ring_at: reader.ring_at().as_ptr() as u64,
            ring_rkey: ring.rkey(),
            key,
        }
        .send(&mut stream)?;
        Ok(Self {
            addr,
            stream,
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
        self.stream.shutdown(Shutdown::Both).ok();
        match self.restart(Start::Slot(slot)) {
            Ok(()) => Ok(()),
            Err(Unstarted::Incomplete(incomplete)) => {
                self.restart(Start::Head).ok();
                Err(incomplete)
            }
            Err(Unstarted::Failed(_)) => Err(Incomplete {
                complete_from: None,
            }),
        }
    }
}

enum Unstarted {
    Incomplete(Incomplete),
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
            refusal => Self::Failed(refusal.into()),
        }
    }
}

impl From<Unstarted> for ConnectError {
    fn from(unstarted: Unstarted) -> Self {
        match unstarted {
            Unstarted::Incomplete(incomplete) => Refusal::Incomplete(incomplete).into(),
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
