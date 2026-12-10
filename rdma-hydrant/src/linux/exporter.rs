use {
    super::{
        handshake::{HANDSHAKE_DEADLINE, Hello, Landing, Offer, Refusal, Start},
        port::Port,
        push::Push,
        socket::Watched,
        verbs::{AckTimeout, Admits, Domain, QueuePair},
    },
    crate::{
        Pace,
        landing::{Fanout, Shape, Turned},
    },
    hydrant::journal::{Follower, Parked, Plain},
    std::{
        io::{self, Read},
        marker::PhantomData,
        mem,
        net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs},
        path::{Path, PathBuf},
        sync::Arc,
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
};

const SPIN_BEFORE_PARK: Duration = Duration::from_micros(12);
const ROUNDS_PER_TENDING: u32 = 1 << 16;
const PROBED_BYTE: usize = 1;
const PAUSE_AFTER_FAILED_ACCEPT: Duration = Duration::from_millis(100);

pub struct Exporter<M: Plain> {
    listener: TcpListener,
    link: Arc<Link>,
    served: Vec<JoinHandle<()>>,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain> Exporter<M> {
    pub fn bind(dir: &Path, addr: impl ToSocketAddrs) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        let port = Port::carrying(listener.local_addr()?.ip())?;
        Ok(Self {
            listener,
            link: Arc::new(Link {
                domain: Domain::open(&port)?,
                port,
                share: dir.to_path_buf(),
            }),
            served: Vec::new(),
            meta: PhantomData,
        })
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn serve(mut self, pace: Pace) -> io::Result<()> {
        loop {
            let accepted = self.listener.accept();
            self.reap();
            match accepted {
                Ok((stream, peer)) => self.spawn(stream, peer, pace),
                Err(_) => thread::sleep(PAUSE_AFTER_FAILED_ACCEPT),
            }
        }
    }

    fn spawn(&mut self, stream: TcpStream, peer: SocketAddr, pace: Pace) {
        let link = Arc::clone(&self.link);
        let spawned = thread::Builder::new().spawn(move || {
            let served =
                Connection::<M>::admit(stream, &link).and_then(|connection| connection.run(pace));
            if let Err(error) = served {
                eprintln!("error: the reader at {peer} ended: {error}");
            }
        });
        self.served.extend(spawned.ok());
    }

    fn reap(&mut self) {
        let (finished, running) = mem::take(&mut self.served)
            .into_iter()
            .partition::<Vec<_>, _>(JoinHandle::is_finished);
        self.served = running;
        for handle in finished {
            let _ = handle.join();
        }
    }
}

struct Link {
    domain: Arc<Domain>,
    port: Port,
    share: PathBuf,
}

impl Link {
    fn admit<M: Plain>(&self, hello: &Hello, timeout: AckTimeout) -> Result<Admitted<M>, Refusal> {
        let mut follower = Follower::<M>::attach(&self.share, hello.schema)?;
        if let Start::Slot(slot) = hello.start {
            follower.seek(slot).map_err(Refusal::Incomplete)?;
        }
        let pair = QueuePair::create(&self.domain)?;
        pair.connect(&self.port, &hello.endpoint, Admits::Nothing, timeout)?;
        Ok(Admitted {
            shape: Shape::offered::<M>(follower.largest_payload()),
            follower,
            pair,
        })
    }
}

struct Admitted<M: Plain> {
    follower: Follower<M>,
    pair: QueuePair,
    shape: Shape,
}

struct Greeting {
    stream: TcpStream,
    deadline: Instant,
}

impl Greeting {
    fn new(stream: TcpStream) -> io::Result<Self> {
        stream.set_nodelay(true)?;
        stream.watch()?;
        Ok(Self {
            stream,
            deadline: Instant::now() + HANDSHAKE_DEADLINE,
        })
    }

    fn receive<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        let mut frame = [0; N];
        let mut filled = 0;
        while filled < N {
            self.stream.set_read_timeout(Some(self.left()?))?;
            match self.stream.read(&mut frame[filled..]) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(read) => filled += read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(frame)
    }

    fn send(&mut self, offer: &Offer) -> io::Result<()> {
        self.stream.set_write_timeout(Some(self.left()?))?;
        offer.send(&mut self.stream)
    }

    fn left(&self) -> io::Result<Duration> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        match left.is_zero() {
            true => Err(io::ErrorKind::TimedOut.into()),
            false => Ok(left),
        }
    }

    fn established(self) -> io::Result<TcpStream> {
        self.stream.set_read_timeout(None)?;
        self.stream.set_write_timeout(None)?;
        self.stream.set_nonblocking(true)?;
        Ok(self.stream)
    }
}

type Forwarding<M> = Fanout<M, Follower<M>, Push>;

struct Connection<M: Plain> {
    stream: TcpStream,
    fanout: Forwarding<M>,
}

impl<M: Plain> Connection<M> {
    fn admit(stream: TcpStream, link: &Link) -> io::Result<Self> {
        let mut greeting = Greeting::new(stream)?;
        let hello = Hello::decode(&greeting.receive()?)?;
        let timeout = AckTimeout::after(greeting.stream.round_trip()?);
        let admitted = match link.admit::<M>(&hello, timeout) {
            Ok(admitted) => admitted,
            Err(refusal) => {
                greeting.send(&Offer::Refused(refusal))?;
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "the reader was refused",
                ));
            }
        };
        greeting.send(&Offer::Admitted {
            endpoint: admitted.pair.endpoint(&link.port),
            shape: admitted.shape,
        })?;
        let landing = Landing::decode(&greeting.receive()?, admitted.shape)?;
        let wire = Push::new(admitted.pair, &link.domain, landing, admitted.shape)?;
        let mut fanout = Fanout::new(admitted.follower, wire, admitted.shape, landing.key)?;
        fanout.adopt(());
        Ok(Self {
            fanout,
            stream: greeting.established()?,
        })
    }

    fn run(mut self, pace: Pace) -> io::Result<()> {
        let mut pacer = Pacer::new(pace);
        loop {
            let turned = self.fanout.turn()?;
            if self.fanout.readers() == 0 {
                return Err(io::ErrorKind::ConnectionReset.into());
            }
            let round = match turned {
                Turned::Ended => return self.until_hung_up(),
                Turned::Moved => Round::Moved,
                Turned::Idle => Round::Idle,
            };
            match pacer.after(round) {
                Turn::Forward => {}
                Turn::Park => self.park()?,
                Turn::Tend => self.tend()?,
            }
        }
    }

    fn park(&mut self) -> io::Result<()> {
        match self.fanout.park() {
            Parked::TimedOut => self.tend(),
            Parked::Woken | Parked::Gone => Ok(()),
        }
    }

    fn tend(&mut self) -> io::Result<()> {
        let mut byte = [0; PROBED_BYTE];
        match self.stream.read(&mut byte) {
            Err(error) if waiting(&error) => Ok(()),
            Err(error) => Err(error),
            Ok(0) => Err(io::ErrorKind::ConnectionReset.into()),
            Ok(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the reader spoke after the handshake",
            )),
        }
    }

    fn until_hung_up(mut self) -> io::Result<()> {
        self.stream.set_nonblocking(false)?;
        let mut byte = [0; PROBED_BYTE];
        loop {
            match self.stream.read(&mut byte) {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Ok(0) | Err(_) => return Ok(()),
                Ok(_) => {}
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Round {
    Moved,
    Idle,
}

enum Turn {
    Forward,
    Park,
    Tend,
}

struct Pacer {
    pace: Pace,
    rounds: u32,
    idle_since: Option<Instant>,
}

impl Pacer {
    fn new(pace: Pace) -> Self {
        Self {
            pace,
            rounds: 0,
            idle_since: None,
        }
    }

    fn after(&mut self, round: Round) -> Turn {
        let turn = match (round, self.pace) {
            (Round::Moved, _) => {
                self.idle_since = None;
                Turn::Forward
            }
            (Round::Idle, Pace::Spinning) => Turn::Forward,
            (Round::Idle, Pace::Parking) => self.spin_or_park(),
        };
        self.rounds += 1;
        match (turn, self.rounds >= ROUNDS_PER_TENDING) {
            (Turn::Forward, true) => {
                self.rounds = 0;
                Turn::Tend
            }
            (turn, _) => turn,
        }
    }

    fn spin_or_park(&mut self) -> Turn {
        let since = *self.idle_since.get_or_insert_with(Instant::now);
        match since.elapsed() >= SPIN_BEFORE_PARK {
            true => {
                self.idle_since = None;
                self.rounds = 0;
                Turn::Park
            }
            false => Turn::Forward,
        }
    }
}

fn waiting(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}
