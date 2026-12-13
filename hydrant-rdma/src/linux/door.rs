use {
    super::{
        handshake::{
            Challenge, Endpoint, HANDSHAKE_DEADLINE, Hello, Landing, Offer, Proof, Refusal, Start,
        },
        port::Port,
        proof::{self, Pact},
        push::Lane,
        seats::{Pinned, Replacing, Seated, Seats, Token},
        socket::Watched,
        verbs::{AckTimeout, Admits, Block, Domain, Link, QueuePair},
    },
    crate::{
        Counters, Secret, Stop,
        control::Seating,
        landing::{Key, Parting, Shape},
    },
    hydrant::journal::{Follower, Plain},
    std::{
        ffi::c_int,
        fmt::Display,
        io::{self, Read, Write},
        marker::PhantomData,
        mem,
        net::{SocketAddr, TcpListener, TcpStream},
        os::fd::AsRawFd,
        path::PathBuf,
        sync::{
            Arc,
            mpsc::{Receiver, Sender, TryRecvError},
        },
        thread,
        time::{Duration, Instant},
    },
};

pub(super) type Ticket = u64;

/// A reader the serving side no longer serves, and why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Gone {
    pub(super) ticket: Ticket,
    pub(super) parting: Parting,
}

const TICK: Duration = Duration::from_millis(20);
const PAUSE_AFTER_FAILED_ACCEPT: Duration = Duration::from_millis(100);
const PROBED_BYTE: usize = 1;
const NO_EVENTS: i16 = 0;
pub(super) const MOST_GREETINGS: usize = 256;
pub(super) const MOST_SLOT_READERS: usize = 32;

#[derive(Clone, Copy)]
pub(super) struct Limits {
    pub(super) greetings: usize,
    pub(super) slot_readers: usize,
    pub(super) switch_within: Duration,
}

/// Where a reader starts, with the follower its admission attached. A reader at the head brings its own because only the serving thread knows whether the journal it shares still runs: it follows through this one when it does not, and drops it when it does.
pub(super) enum Begin<M: Plain> {
    Head(Follower<M>),
    Slot(Follower<M>, Option<Pinned>),
}

pub(super) struct Newcomer<M: Plain> {
    pub(super) ticket: Ticket,
    pub(super) lane: Lane,
    pub(super) shape: Shape,
    pub(super) begin: Begin<M>,
}

pub(super) enum Arrival<M: Plain> {
    Joined(Box<Newcomer<M>>),
    Left(Ticket),
}

/// What ties the door to the serving thread.
pub(super) struct Inside<M: Plain> {
    pub(super) arrivals: Sender<Arrival<M>>,
    pub(super) gone: Receiver<Gone>,
    pub(super) ended: Stop,
    pub(super) counters: Counters,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Serving {
    Running,
    Ended,
}

pub(super) struct Door<M: Plain> {
    listener: Option<TcpListener>,
    admission: Admission<M>,
    stop: Stop,
    ended: Stop,
    most_greetings: usize,
    arrivals: Sender<Arrival<M>>,
    gone: Receiver<Gone>,
    greetings: Vec<Greeting<M>>,
    established: Vec<Established>,
    next_ticket: Ticket,
    counters: Counters,
    seating: Seating,
}

impl<M: Plain> Door<M> {
    pub(super) fn new(
        listener: TcpListener,
        share: PathBuf,
        key: Key,
        secret: Option<Secret>,
        stop: Stop,
        limits: Limits,
        inside: Inside<M>,
    ) -> Self {
        let Inside {
            arrivals,
            gone,
            ended,
            counters,
        } = inside;
        Self {
            listener: Some(listener),
            admission: Admission {
                share,
                key,
                secret,
                devices: Vec::new(),
                seats: Seats::new(limits.slot_readers, limits.switch_within),
                meta: PhantomData,
            },
            stop,
            ended,
            most_greetings: limits.greetings,
            arrivals,
            gone,
            greetings: Vec::new(),
            established: Vec::new(),
            next_ticket: 0,
            counters,
            seating: Seating::default(),
        }
    }

    pub(super) fn run(mut self) -> io::Result<()> {
        while self.hear_gone() == Serving::Running && !self.ended.stopped() {
            if !self.stop.listening() {
                self.listener = None;
            }
            let listening = self.listening();
            let mut watched = self.watch_list(listening);
            wait(&mut watched, self.timeout())?;
            let (listener, rest) = watched.split_at(listening);
            let (greetings, established) = rest.split_at(self.greetings.len());
            self.tend(&ready(established));
            self.greet(&ready(greetings));
            if listener.iter().any(|fd| fd.revents != NO_EVENTS) {
                self.accept();
            }
            self.expire();
            self.cut_replaced();
            self.publish();
        }
        Ok(())
    }

    fn hear_gone(&mut self) -> Serving {
        loop {
            match self.gone.try_recv() {
                Ok(gone) => self.drop_reader(gone.ticket, gone.parting),
                Err(TryRecvError::Empty) => return Serving::Running,
                Err(TryRecvError::Disconnected) => return Serving::Ended,
            }
        }
    }

    /// Forgets the connection of a reader the serving side no longer serves, and reports it when it was cut. A reader parted at the end of its journal or at a stop took the end, which is no error.
    fn drop_reader(&mut self, ticket: Ticket, parting: Parting) {
        let Some(at) = self
            .established
            .iter()
            .position(|reader| reader.ticket == ticket)
        else {
            return;
        };
        let reader = self.established.swap_remove(at);
        if parting == Parting::Cut {
            report(reader.addr, "the exporter dropped it");
        }
        self.leave(ticket);
    }

    fn listening(&self) -> usize {
        usize::from(
            self.listener.is_some()
                && !self.stop.stopped()
                && self.greetings.len() < self.most_greetings,
        )
    }

    fn watch_list(&self, listening: usize) -> Vec<libc::pollfd> {
        let listener = (self.listener.as_ref())
            .filter(|_| listening > 0)
            .map(|listener| watch(listener, libc::POLLIN));
        let greetings = self
            .greetings
            .iter()
            .map(|greeting| watch(&greeting.stream, greeting.step.wanted()));
        let established = self
            .established
            .iter()
            .map(|reader| watch(&reader.stream, libc::POLLIN));
        listener
            .into_iter()
            .chain(greetings)
            .chain(established)
            .collect()
    }

    fn timeout(&self) -> Duration {
        let now = Instant::now();
        self.greetings
            .iter()
            .map(|greeting| greeting.deadline.saturating_duration_since(now))
            .fold(TICK, Duration::min)
    }

    fn greet(&mut self, ready: &[bool]) {
        let greetings = mem::take(&mut self.greetings);
        for (greeting, ready) in greetings.into_iter().zip(ready) {
            if !ready {
                self.greetings.push(greeting);
                continue;
            }
            let addr = greeting.addr;
            match greeting.advance(&mut self.admission) {
                Ok(Greeted::Waiting(greeting)) => self.greetings.push(greeting),
                Ok(Greeted::Refused(why)) => {
                    report(addr, format_args!("the reader was refused: {why}"));
                }
                Ok(Greeted::Admitted(admitted)) => self.establish(admitted),
                Err(error) => report(addr, error),
            }
        }
    }

    fn establish(&mut self, joined: Joined<M>) {
        let ticket = self.next_ticket;
        self.next_ticket += 1;
        let Joined {
            stream,
            addr,
            admitted,
            landing,
        } = joined;
        let Admitted {
            follower,
            start,
            pair,
            timeout,
            shape,
            seated,
            ..
        } = *admitted;
        let seats = &self.admission.seats;
        let pinned = seated
            .as_ref()
            .map(|seated| seats.pin(&seated.seat, shape.capacity()));
        let begin = match start {
            Start::Head => Begin::Head(follower),
            Start::Slot(_) => Begin::Slot(follower, pinned),
        };
        let arrival = Arrival::Joined(Box::new(Newcomer {
            ticket,
            lane: Lane::new(pair, landing, ticket, timeout),
            shape,
            begin,
        }));
        if self.arrivals.send(arrival).is_err() {
            return;
        }
        if let Some(seated) = seated {
            self.admission.seats.hold(ticket, seated, Instant::now());
        }
        self.established.push(Established {
            ticket,
            stream,
            addr,
        });
    }

    fn tend(&mut self, ready: &[bool]) {
        let established = mem::take(&mut self.established);
        for (mut reader, ready) in established.into_iter().zip(ready) {
            match ready.then(|| reader.heard()).unwrap_or(Heard::Nothing) {
                Heard::Nothing => self.established.push(reader),
                Heard::HungUp => self.leave(reader.ticket),
                Heard::Failed(error) => {
                    report(reader.addr, error);
                    self.leave(reader.ticket);
                }
            }
        }
    }

    fn leave(&mut self, ticket: Ticket) {
        self.admission.seats.vacate(ticket);
        let _ = self.arrivals.send(Arrival::Left(ticket));
    }

    /// A reader that keeps the connection it has replaced open is cut from it, so one seat never pins two stagings for long.
    fn cut_replaced(&mut self) {
        for ticket in self.admission.seats.overdue(Instant::now()) {
            self.drop_reader(ticket, Parting::Cut);
        }
    }

    fn publish(&mut self) {
        let seating = self.admission.seats.seating();
        if seating != self.seating {
            self.seating = seating;
            self.counters.seat(seating);
        }
    }

    fn accept(&mut self) {
        let Some(listener) = self.listener.as_ref() else {
            return;
        };
        while self.greetings.len() < self.most_greetings {
            match listener.accept() {
                Ok((stream, addr)) => match Greeting::new(stream, addr) {
                    Ok(greeting) => self.greetings.push(greeting),
                    Err(error) => report(addr, error),
                },
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => {
                    eprintln!("error: the exporter could not accept a reader: {error}");
                    thread::sleep(PAUSE_AFTER_FAILED_ACCEPT);
                    return;
                }
            }
        }
    }

    fn expire(&mut self) {
        let now = Instant::now();
        self.greetings.retain(|greeting| {
            let waiting = greeting.deadline > now;
            if !waiting {
                report(greeting.addr, "the handshake timed out");
            }
            waiting
        });
    }
}

struct Established {
    ticket: Ticket,
    stream: TcpStream,
    addr: SocketAddr,
}

enum Heard {
    Nothing,
    HungUp,
    Failed(io::Error),
}

impl Established {
    fn heard(&mut self) -> Heard {
        let mut byte = [0; PROBED_BYTE];
        match self.stream.read(&mut byte) {
            Err(error) if waiting(&error) => Heard::Nothing,
            Err(error) => Heard::Failed(error),
            Ok(0) => Heard::HungUp,
            Ok(_) => Heard::Failed(io::Error::new(
                io::ErrorKind::InvalidData,
                "the reader spoke after the handshake",
            )),
        }
    }
}

struct Greeting<M: Plain> {
    stream: TcpStream,
    addr: SocketAddr,
    deadline: Instant,
    step: Step<M>,
}

struct Joined<M: Plain> {
    stream: TcpStream,
    addr: SocketAddr,
    admitted: Box<Admitted<M>>,
    landing: Landing,
}

enum Greeted<M: Plain> {
    Waiting(Greeting<M>),
    Refused(String),
    Admitted(Joined<M>),
}

impl<M: Plain> Greeting<M> {
    fn new(stream: TcpStream, addr: SocketAddr) -> io::Result<Self> {
        stream.set_nodelay(true)?;
        stream.watch()?;
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            addr,
            deadline: Instant::now() + HANDSHAKE_DEADLINE,
            step: Step::Hello(Inbox::new(Hello::FRAME)),
        })
    }

    fn advance(mut self, admission: &mut Admission<M>) -> io::Result<Greeted<M>> {
        loop {
            match self.step.advance(&mut self.stream, admission)? {
                Stepped::Wait(step) => {
                    self.step = step;
                    return Ok(Greeted::Waiting(self));
                }
                Stepped::Next(step) => self.step = step,
                Stepped::Refused(why) => return Ok(Greeted::Refused(why)),
                Stepped::Admitted(admitted, landing) => {
                    return Ok(Greeted::Admitted(Joined {
                        stream: self.stream,
                        addr: self.addr,
                        admitted,
                        landing,
                    }));
                }
            }
        }
    }
}

enum Step<M: Plain> {
    Hello(Inbox),
    Challenging {
        outbox: Outbox,
        proving: Box<Proving>,
    },
    Proving {
        inbox: Inbox,
        proving: Box<Proving>,
    },
    Offering {
        outbox: Outbox,
        answer: Answer<M>,
    },
    Landing {
        inbox: Inbox,
        admitted: Box<Admitted<M>>,
    },
}

struct Proving {
    hello: Hello,
    pact: Pact,
}

enum Answer<M: Plain> {
    Admitted(Box<Admitted<M>>),
    Refused(String),
}

enum Stepped<M: Plain> {
    Wait(Step<M>),
    Next(Step<M>),
    Refused(String),
    Admitted(Box<Admitted<M>>, Landing),
}

impl<M: Plain> Step<M> {
    fn wanted(&self) -> i16 {
        match self {
            Self::Offering { .. } | Self::Challenging { .. } => libc::POLLOUT,
            Self::Hello(_) | Self::Proving { .. } | Self::Landing { .. } => libc::POLLIN,
        }
    }

    fn advance(
        self,
        stream: &mut TcpStream,
        admission: &mut Admission<M>,
    ) -> io::Result<Stepped<M>> {
        match self {
            Self::Hello(mut inbox) => match inbox.fill(stream)? {
                Filled::Partly => Ok(Stepped::Wait(Self::Hello(inbox))),
                Filled::Whole => {
                    let heard = inbox.frame()?;
                    let hello = Hello::decode(heard)?;
                    Ok(Stepped::Next(admission.answer(hello, heard, stream)))
                }
            },
            Self::Challenging {
                mut outbox,
                proving,
            } => match outbox.flush(stream)? {
                Filled::Partly => Ok(Stepped::Wait(Self::Challenging { outbox, proving })),
                Filled::Whole => Ok(Stepped::Next(Self::Proving {
                    inbox: Inbox::new(Proof::FRAME),
                    proving,
                })),
            },
            Self::Proving {
                mut inbox,
                mut proving,
            } => match inbox.fill(stream)? {
                Filled::Partly => Ok(Stepped::Wait(Self::Proving { inbox, proving })),
                Filled::Whole => match Proof::holds(inbox.frame()?, &mut proving.pact) {
                    true => Ok(Stepped::Next(admission.proven(*proving, stream))),
                    false => Ok(Stepped::Next(offering(refused(
                        Refusal::Unauthenticated,
                        None,
                    )))),
                },
            },
            Self::Offering { mut outbox, answer } => match (outbox.flush(stream)?, answer) {
                (Filled::Partly, answer) => Ok(Stepped::Wait(Self::Offering { outbox, answer })),
                (Filled::Whole, Answer::Admitted(admitted)) => Ok(Stepped::Next(Self::Landing {
                    inbox: Inbox::new(Landing::FRAME),
                    admitted,
                })),
                (Filled::Whole, Answer::Refused(why)) => Ok(Stepped::Refused(why)),
            },
            Self::Landing {
                mut inbox,
                mut admitted,
            } => match inbox.fill(stream)? {
                Filled::Partly => Ok(Stepped::Wait(Self::Landing { inbox, admitted })),
                Filled::Whole => {
                    let landing =
                        Landing::read(inbox.frame()?, admitted.shape, admitted.pact.as_mut())?;
                    Ok(Stepped::Admitted(admitted, landing))
                }
            },
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Filled {
    Partly,
    Whole,
}

struct Inbox {
    bytes: Vec<u8>,
    filled: usize,
}

impl Inbox {
    fn new(len: usize) -> Self {
        Self {
            bytes: vec![0; len],
            filled: 0,
        }
    }

    fn fill(&mut self, stream: &mut TcpStream) -> io::Result<Filled> {
        while self.filled < self.bytes.len() {
            match stream.read(&mut self.bytes[self.filled..]) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(read) => self.filled += read,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(Filled::Partly);
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(Filled::Whole)
    }

    fn frame<const N: usize>(&self) -> io::Result<&[u8; N]> {
        self.bytes
            .as_slice()
            .try_into()
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidData))
    }
}

struct Outbox {
    bytes: Vec<u8>,
    sent: usize,
}

impl Outbox {
    fn of(bytes: Vec<u8>) -> Self {
        Self { bytes, sent: 0 }
    }

    fn flush(&mut self, stream: &mut TcpStream) -> io::Result<Filled> {
        while self.sent < self.bytes.len() {
            match stream.write(&self.bytes[self.sent..]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(written) => self.sent += written,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(Filled::Partly);
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
        Ok(Filled::Whole)
    }
}

struct Admitted<M: Plain> {
    follower: Follower<M>,
    start: Start,
    pair: QueuePair,
    timeout: AckTimeout,
    endpoint: Endpoint,
    shape: Shape,
    pact: Option<Pact>,
    seated: Option<Seated>,
}

struct Admission<M: Plain> {
    share: PathBuf,
    key: Key,
    secret: Option<Secret>,
    devices: Vec<Device>,
    seats: Seats,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain> Admission<M> {
    fn answer(&mut self, hello: Hello, heard: &[u8], stream: &TcpStream) -> Step<M> {
        match Pact::answering(self.secret.as_ref(), hello.nonce, heard) {
            Ok(None) => offering(self.offer(&hello, stream, None)),
            Ok(Some(mut pact)) => Step::Challenging {
                outbox: Outbox::of(Challenge::frame(&mut pact)),
                proving: Box::new(Proving { hello, pact }),
            },
            Err(refusal) => offering(refused(refusal, None)),
        }
    }

    fn proven(&mut self, proving: Proving, stream: &TcpStream) -> Step<M> {
        let Proving { hello, pact } = proving;
        offering(self.offer(&hello, stream, Some(pact)))
    }

    fn offer(
        &mut self,
        hello: &Hello,
        stream: &TcpStream,
        mut pact: Option<Pact>,
    ) -> (Vec<u8>, Answer<M>) {
        match self.admit(hello, stream) {
            Ok(admitted) => {
                let offer = Offer::Admitted {
                    endpoint: admitted.endpoint,
                    shape: admitted.shape,
                    key: self.key,
                    token: admitted.seated.as_ref().map(|seated| seated.token),
                    generation: admitted.follower.generation(),
                };
                let frame = offer.frame(pact.as_mut());
                (
                    frame,
                    Answer::Admitted(Box::new(Admitted { pact, ..admitted })),
                )
            }
            Err(refusal) => refused(refusal, pact),
        }
    }

    /// Admits a caller to the journal shared now. One that names an earlier one is told it was shared again before any seat is looked for, so it is never refused as busy, nor counted so, for a seek it cannot make.
    fn admit(&mut self, hello: &Hello, stream: &TcpStream) -> Result<Admitted<M>, Refusal> {
        let mut follower = Follower::<M>::attach(&self.share, hello.schema)?;
        if hello
            .continuing
            .is_some_and(|admitted| admitted != follower.generation())
        {
            return Err(Refusal::Reshared);
        }
        let seated = match hello.start {
            Start::Head => None,
            Start::Slot(_) => Some(self.seated(hello.replacing.as_ref(), stream)?),
        };
        if let Start::Slot(slot) = hello.start {
            follower.seek(slot).map_err(Refusal::Incomplete)?;
        }
        let port = Port::carrying(stream.local_addr()?.ip())?;
        let timeout = AckTimeout::after(stream.round_trip()?);
        let pair = self.pair(&port, hello.start)?;
        pair.connect(&port, &hello.endpoint, Admits::Nothing, timeout)?;
        Ok(Admitted {
            endpoint: pair.endpoint(&port),
            shape: Shape::offered::<M>(follower.largest_payload()),
            follower,
            start: hello.start,
            pair,
            timeout,
            pact: None,
            seated,
        })
    }

    /// The seat of the reader the caller replaces when its token says so, and a free one for a caller that replaces none.
    fn seated(&mut self, replacing: Option<&Token>, stream: &TcpStream) -> Result<Seated, Refusal> {
        let from = stream.peer_addr()?.ip();
        let replaced = match replacing {
            Some(token) => self.seats.replace(token, from),
            None => Replacing::Unknown,
        };
        let (seat, replacing) = match replaced {
            Replacing::Seat(seat, claim) => (seat, Some(claim)),
            Replacing::Settling => return Err(Refusal::Settling),
            Replacing::Contested => return Err(Refusal::Contested),
            Replacing::Unknown => match self.seats.take() {
                Some(seat) => (seat, None),
                None => {
                    self.seats.refuse();
                    return Err(Refusal::Busy);
                }
            },
        };
        Ok(Seated {
            seat,
            token: proof::fresh()?,
            from,
            replacing,
        })
    }

    fn pair(&mut self, port: &Port, start: Start) -> io::Result<QueuePair> {
        let index = self.device(port)?;
        let device = &mut self.devices[index];
        let link = device.domain.link(port.number)?;
        match start {
            Start::Head => device.shared_pair(index, link),
            Start::Slot(_) => device.own_pair(index, link),
        }
    }

    fn device(&mut self, port: &Port) -> io::Result<usize> {
        if let Some(index) = self
            .devices
            .iter()
            .position(|known| known.name == port.device)
        {
            return Ok(index);
        }
        self.devices.push(Device {
            name: port.device.clone(),
            domain: Domain::open(&port.device)?,
            blocks: Vec::new(),
            entries: 0,
        });
        Ok(self.devices.len() - 1)
    }
}

struct Device {
    name: String,
    domain: Arc<Domain>,
    blocks: Vec<Arc<Block>>,
    entries: u32,
}

impl Device {
    fn shared_pair(&mut self, index: usize, link: Link) -> io::Result<QueuePair> {
        let roomy = self
            .blocks
            .iter()
            .filter(|block| block.room() >= self.entries);
        for block in roomy {
            if let Some(pair) = QueuePair::create(block, link)? {
                self.entries = pair.entries();
                return Ok(pair);
            }
        }
        let block = Block::open(&self.domain, index)?;
        self.blocks.push(Arc::clone(&block));
        let pair = fresh_pair(&block, link)?;
        self.entries = pair.entries();
        Ok(pair)
    }

    fn own_pair(&self, index: usize, link: Link) -> io::Result<QueuePair> {
        fresh_pair(&Block::open(&self.domain, index)?, link)
    }
}

fn offering<M: Plain>((offer, answer): (Vec<u8>, Answer<M>)) -> Step<M> {
    Step::Offering {
        outbox: Outbox::of(offer),
        answer,
    }
}

fn refused<M: Plain>(refusal: Refusal, mut pact: Option<Pact>) -> (Vec<u8>, Answer<M>) {
    let why = format!("{refusal:?}");
    (
        Offer::Refused(refusal).frame(pact.as_mut()),
        Answer::Refused(why),
    )
}

fn fresh_pair(block: &Arc<Block>, link: Link) -> io::Result<QueuePair> {
    QueuePair::create(block, link)?
        .ok_or_else(|| io::Error::other("a fresh completion queue has no room for one reader"))
}

fn watch(stream: &impl AsRawFd, events: i16) -> libc::pollfd {
    libc::pollfd {
        fd: stream.as_raw_fd(),
        events,
        revents: NO_EVENTS,
    }
}

fn ready(watched: &[libc::pollfd]) -> Vec<bool> {
    watched.iter().map(|fd| fd.revents != NO_EVENTS).collect()
}

fn wait(watched: &mut [libc::pollfd], timeout: Duration) -> io::Result<()> {
    let millis = c_int::try_from(timeout.as_millis()).unwrap_or(c_int::MAX);
    let len = watched.len() as libc::nfds_t;
    // SAFETY: the descriptors are open for the life of the call, and the array holds `len` entries
    match unsafe { libc::poll(watched.as_mut_ptr(), len, millis) } {
        -1 => match io::Error::last_os_error() {
            error if error.kind() == io::ErrorKind::Interrupted => Ok(()),
            error => Err(error),
        },
        _ => Ok(()),
    }
}

fn waiting(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}

fn report(addr: SocketAddr, why: impl Display) {
    eprintln!("error: the reader at {addr} ended: {why}");
}

#[cfg(test)]
mod tests {
    use {
        super::{
            super::{
                proof::{self, TAG},
                remote,
                seats::SWITCH_WITHIN,
                test_address,
            },
            *,
        },
        crate::{SeekError, testing::TempPath},
        hydrant::journal::{Incomplete, JournalConfig, Opened, SweepStats, Writer, open},
        std::{net::Ipv6Addr, path::Path, process, sync::mpsc},
    };

    const SECRET_BYTE: u8 = 0x5a;
    const WRONG_BYTE: u8 = 0xa5;
    const MTU: u32 = 3;
    const SCHEMA: u64 = 42;
    const LOOPBACK: &str = "127.0.0.1:0";
    const LARGEST_UPDATE: usize = 64 << 10;
    const HELD_SLOT: u64 = 3;
    const UNHELD_SLOT: u64 = 0;
    const STAGING: usize = 1 << 20;
    const RELEASED_AT_TRY: usize = 4;
    const OLD: Ticket = 1;
    const NEW: Ticket = 2;
    const WRONG_TOKEN: Token = [0xee; size_of::<Token>()];

    struct Peer {
        stream: TcpStream,
        secret: Secret,
        said: Vec<u8>,
        nonce: proof::Nonce,
    }

    impl Peer {
        fn holding(secret: Secret, stream: TcpStream) -> Self {
            let nonce = proof::claim(Some(&secret)).unwrap().unwrap();
            let said = Hello {
                schema: SCHEMA,
                endpoint: Endpoint {
                    qpn: 1,
                    psn: 2,
                    gid: Ipv6Addr::LOCALHOST,
                    mtu: MTU,
                },
                start: Start::Head,
                replacing: None,
                continuing: None,
                nonce: Some(nonce),
            }
            .frame();
            Self {
                stream,
                secret,
                said,
                nonce,
            }
        }

        fn prove(&mut self) -> Vec<u8> {
            let mut challenge = [0; Challenge::FRAME];
            self.stream.read_exact(&mut challenge).unwrap();
            let mut pact =
                Challenge::read(&challenge, &self.secret, &self.nonce, &self.said).unwrap();
            Proof::frame(&mut pact)
        }
    }

    fn secret(byte: u8) -> Secret {
        Secret::from_bytes([byte; Secret::BYTES])
    }

    fn guarded() -> Admission<u64> {
        Admission {
            share: std::env::temp_dir().join(format!("hydrant-rdma-unshared-{}", process::id())),
            key: Key::random(),
            secret: Some(secret(SECRET_BYTE)),
            devices: Vec::new(),
            seats: Seats::new(MOST_SLOT_READERS, SWITCH_WITHIN),
            meta: PhantomData,
        }
    }

    fn greeted(held: Secret) -> (Peer, Greeting<u64>) {
        let listener = TcpListener::bind(LOOPBACK).unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (accepted, addr) = listener.accept().unwrap();
        (
            Peer::holding(held, stream),
            Greeting::new(accepted, addr).unwrap(),
        )
    }

    fn stepped(greeting: Greeting<u64>, admission: &mut Admission<u64>) -> Greeted<u64> {
        let mut watched = [watch(&greeting.stream, greeting.step.wanted())];
        wait(&mut watched, HANDSHAKE_DEADLINE).unwrap();
        greeting.advance(admission).unwrap()
    }

    fn challenged(greeted: Greeted<u64>) -> Greeting<u64> {
        match greeted {
            Greeted::Waiting(greeting) => greeting,
            _ => panic!("a greeting waiting for the proof"),
        }
    }

    fn refusal(mut greeting: Greeting<u64>, admission: &mut Admission<u64>) -> String {
        loop {
            match stepped(greeting, admission) {
                Greeted::Waiting(waiting) => greeting = waiting,
                Greeted::Refused(why) => return why,
                Greeted::Admitted(_) => panic!("a refusal"),
            }
        }
    }

    fn answered(held: Secret, forge: impl FnOnce(Vec<u8>) -> Vec<u8>) -> Answered {
        let mut admission = guarded();
        let (mut peer, greeting) = greeted(held);
        peer.stream.write_all(&peer.said).unwrap();
        let greeting = challenged(stepped(greeting, &mut admission));
        let proof = forge(peer.prove());
        peer.stream.write_all(&proof).unwrap();
        Answered {
            why: refusal(greeting, &mut admission),
            admission,
            hello: peer.said,
            proof,
        }
    }

    struct Answered {
        why: String,
        admission: Admission<u64>,
        hello: Vec<u8>,
        proof: Vec<u8>,
    }

    fn unauthenticated() -> String {
        format!("{:?}", Refusal::Unauthenticated)
    }

    fn door() -> (Door<u64>, SocketAddr) {
        let listener = TcpListener::bind(LOOPBACK).unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let (arrivals, _) = mpsc::channel();
        let (_, gone) = mpsc::channel();
        let inside = Inside {
            arrivals,
            gone,
            ended: Stop::default(),
            counters: Counters::default(),
        };
        let limits = Limits {
            greetings: MOST_GREETINGS,
            slot_readers: MOST_SLOT_READERS,
            switch_within: SWITCH_WITHIN,
        };
        let share = guarded().share;
        let door = Door::new(
            listener,
            share,
            Key::random(),
            None,
            Stop::default(),
            limits,
            inside,
        );
        (door, addr)
    }

    fn accept_until(door: &mut Door<u64>, greetings: usize) {
        let started = Instant::now();
        while door.greetings.len() < greetings && started.elapsed() < HANDSHAKE_DEADLINE {
            door.accept();
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri has no TCP keepalive socket options")]
    fn a_caller_past_the_most_greetings_is_left_unaccepted_until_one_of_them_ends() {
        let (mut door, addr) = door();
        let callers: Vec<_> = (0..=MOST_GREETINGS)
            .map(|_| {
                let caller = TcpStream::connect(addr).unwrap();
                door.accept();
                caller
            })
            .collect();
        accept_until(&mut door, MOST_GREETINGS);
        door.accept();
        let full = (door.greetings.len(), door.listening());

        door.greetings.remove(0);
        let listening = door.listening();
        accept_until(&mut door, MOST_GREETINGS);

        assert_eq!(full, (MOST_GREETINGS, 0));
        assert_eq!(listening, 1);
        let last = door.greetings.last().map(|greeting| greeting.addr);
        assert_eq!(last, callers.last().map(|last| last.local_addr().unwrap()));
    }

    /// A journal that holds `HELD_SLOT`, a connected stream to admit callers over, and an admission with one seat.
    struct OneSeat {
        stream: TcpStream,
        admission: Admission<u64>,
        _caller: TcpStream,
        _writer: Writer<u64>,
        /// Last, so that it is removed after the writer, which unlinks what it shared there, has dropped.
        dir: TempPath,
    }

    impl OneSeat {
        fn over(name: &str) -> Self {
            let dir = TempPath::new(&format!("rdma-{name}"));
            let writer = Self::journal(&dir);
            let listener = TcpListener::bind((test_address(), 0)).unwrap();
            let caller = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            let (stream, _) = listener.accept().unwrap();
            let admission = Admission::<u64> {
                share: dir.to_path_buf(),
                seats: Seats::new(1, SWITCH_WITHIN),
                ..guarded()
            };
            Self {
                stream,
                admission,
                _caller: caller,
                _writer: writer,
                dir,
            }
        }

        /// A journal shared at `dir` that holds every slot up to the held one.
        fn journal(dir: &Path) -> Writer<u64> {
            let config = JournalConfig::sized_for(LARGEST_UPDATE, 1);
            let Opened { mut writer, .. } =
                open::<u64>(config.shared_at(dir, SCHEMA).unwrap()).unwrap();
            for slot in 1..=HELD_SLOT {
                writer.put(&slot.to_le_bytes(), slot, slot);
                writer.end_sweep(SweepStats::default());
            }
            writer
        }

        /// Shares another journal of the same shape and the same slots in the directory, and returns the writer of the one it replaces.
        fn share_again(&mut self) -> Writer<u64> {
            mem::replace(&mut self._writer, Self::journal(&self.dir))
        }

        fn admit(&mut self, slot: u64, replacing: Option<Token>) -> Result<Admitted<u64>, Refusal> {
            self.admit_continuing(slot, replacing, None)
        }

        fn admit_continuing(
            &mut self,
            slot: u64,
            replacing: Option<Token>,
            continuing: Option<u64>,
        ) -> Result<Admitted<u64>, Refusal> {
            let gid = Port::carrying(test_address()).unwrap().gid;
            self.admit_from(gid, slot, replacing, continuing)
        }

        /// Admits a caller at `gid`, which needs no RDMA device for a refusal that comes before the queue pair.
        fn admit_from(
            &mut self,
            gid: Ipv6Addr,
            slot: u64,
            replacing: Option<Token>,
            continuing: Option<u64>,
        ) -> Result<Admitted<u64>, Refusal> {
            let hello = Hello {
                schema: SCHEMA,
                endpoint: Endpoint {
                    qpn: 1,
                    psn: 2,
                    gid,
                    mtu: MTU,
                },
                start: Start::Slot(slot),
                replacing,
                continuing,
                nonce: None,
            };
            self.admission.admit(&hello, &self.stream)
        }

        /// What the door does once a seated reader's connection is up, returning the seat its fan-out holds.
        fn establish(&mut self, ticket: Ticket, admitted: Admitted<u64>) -> Pinned {
            let seated = admitted.seated.expect("a seated reader");
            let fan_out = self.admission.seats.pin(&seated.seat, STAGING);
            self.admission.seats.hold(ticket, seated, Instant::now());
            fan_out
        }

        fn taken(&self) -> u64 {
            self.admission.seats.seating().seats
        }
    }

    fn token(admitted: &Admitted<u64>) -> Token {
        admitted.seated.as_ref().expect("a seated reader").token
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_seat_is_given_back_by_a_handshake_that_dies_and_by_an_admission_that_fails() {
        let mut seating = OneSeat::over("seats");

        let unheld = seating.admit(UNHELD_SLOT, None).err();
        let seated = seating.admit(HELD_SLOT, None);
        let past = seating.admit(HELD_SLOT, None).err();
        let was_seated = seated.is_ok();
        drop(seated);
        let again = seating.admit(HELD_SLOT, None).is_ok();

        assert!(matches!(
            unheld,
            Some(Refusal::Incomplete(Incomplete { .. }))
        ));
        assert!(was_seated && again);
        assert_eq!(past, Some(Refusal::Busy));
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_caller_that_names_a_journal_is_admitted_to_that_one_and_refused_once_another_is_shared() {
        let mut seating = OneSeat::over("reshared-seat");
        let named = |admitted: Result<Admitted<u64>, Refusal>| {
            admitted.map(|admitted| admitted.follower.generation())
        };
        let first = named(seating.admit(HELD_SLOT, None)).unwrap();

        let same = named(seating.admit_continuing(HELD_SLOT, None, Some(first)));
        let _earlier = seating.share_again();
        let reshared = named(seating.admit_continuing(HELD_SLOT, None, Some(first)));
        let anew = named(seating.admit(HELD_SLOT, None));

        assert_eq!(same, Ok(first));
        assert_eq!(reshared, Err(Refusal::Reshared));
        assert!(anew.is_ok_and(|anew| anew != first));
        assert_eq!(seating.taken(), 0);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot share a journal in a sealed memfd")]
    fn a_caller_that_names_a_reshared_journal_is_told_so_and_not_busy_when_every_seat_is_taken() {
        let mut seating = OneSeat::over("reshared-full");
        let first = Follower::<u64>::attach(&seating.dir, SCHEMA)
            .unwrap()
            .generation();
        let _taken = seating.admission.seats.take().expect("the one seat");
        let _earlier = seating.share_again();

        let reshared = seating
            .admit_from(Ipv6Addr::LOCALHOST, HELD_SLOT, None, Some(first))
            .err();

        assert_eq!(reshared, Some(Refusal::Reshared));
        assert_eq!(seating.admission.seats.seating().busy, 0);
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_replacement_sits_on_its_readers_seat_a_wrong_token_is_busy_and_a_replayed_one_contested() {
        let mut seating = OneSeat::over("replaced-seat");
        let first = seating.admit(HELD_SLOT, None).unwrap();
        let issued = token(&first);
        let _fan_out = seating.establish(OLD, first);

        let wrong = seating.admit(HELD_SLOT, Some(WRONG_TOKEN)).err();
        let replacement = seating.admit(HELD_SLOT, Some(issued));
        let replayed = seating.admit(HELD_SLOT, Some(issued)).err();
        let newcomer = seating.admit(HELD_SLOT, None).err();
        let taken = seating.taken();

        let reissued = token(replacement.as_ref().unwrap());
        assert_ne!(reissued, issued);
        assert_eq!(wrong, Some(Refusal::Busy));
        assert_eq!(replayed, Some(Refusal::Contested));
        assert_eq!(newcomer, Some(Refusal::Busy));
        assert_eq!(taken, 1);
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_token_shown_twice_is_refused_as_contested_and_one_shown_during_teardown_as_settling() {
        let mut seating = OneSeat::over("contested");
        let first = seating.admit(HELD_SLOT, None).unwrap();
        let issued = token(&first);
        let replaced = seating.establish(OLD, first);

        let second = seating.admit(HELD_SLOT, Some(issued)).unwrap();
        let in_flight = seating.admit(HELD_SLOT, Some(issued)).err();
        let reissued = token(&second);
        let _fan_out = seating.establish(NEW, second);
        let once_up = seating.admit(HELD_SLOT, Some(issued)).err();
        let tearing_down = seating.admit(HELD_SLOT, Some(reissued)).err();
        let counted = seating.admission.seats.seating();
        seating.admission.seats.vacate(OLD);
        drop(replaced);
        let torn_down = seating.admit(HELD_SLOT, Some(reissued)).is_ok();

        assert_eq!(in_flight, Some(Refusal::Contested));
        assert_eq!(once_up, Some(Refusal::Contested));
        assert_eq!(tearing_down, Some(Refusal::Settling));
        assert!(torn_down);
        assert_eq!((counted.seats, counted.contested, counted.busy), (1, 2, 0));
    }

    #[test]
    fn a_contested_seat_is_not_waited_for_and_the_seek_says_so() {
        let (began, mut tries) = (Instant::now(), 0);

        let refused = remote::settled(|| {
            tries += 1;
            Err::<(), _>(Refusal::Contested.into())
        });

        assert_eq!(tries, 1);
        assert!(began.elapsed() < remote::SETTLE_WITHIN);
        assert!(matches!(
            refused.map_err(SeekError::from),
            Err(SeekError::Contested)
        ));
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_seek_right_after_a_seek_is_retried_until_the_first_ones_queue_pair_is_released() {
        let mut seating = OneSeat::over("settling");
        let first = seating.admit(HELD_SLOT, None).unwrap();
        let issued = token(&first);
        let replaced = seating.establish(OLD, first);
        let second = seating.admit(HELD_SLOT, Some(issued)).unwrap();
        let reissued = token(&second);
        let _fan_out = seating.establish(NEW, second);
        seating.admission.seats.vacate(OLD);

        let held_back = seating.admit(HELD_SLOT, Some(reissued)).err();
        let (mut replaced, mut tries) = (Some(replaced), 0);
        let third = remote::settled(|| {
            tries += 1;
            if tries == RELEASED_AT_TRY {
                replaced = None;
            }
            Ok(seating.admit(HELD_SLOT, Some(reissued))?)
        });

        assert_eq!(held_back, Some(Refusal::Settling));
        assert_eq!(tries, RELEASED_AT_TRY);
        assert!(third.is_ok());
        let seats = seating.admission.seats.seating();
        assert_eq!((seats.seats, seats.busy), (1, 0));
    }

    #[test]
    fn a_seat_that_never_settles_is_waited_for_no_longer_than_the_wait_and_then_is_busy() {
        let began = Instant::now();

        let waited = remote::settled(|| Err::<(), _>(Refusal::Settling.into()));

        assert!(began.elapsed() >= remote::SETTLE_WITHIN);
        assert!(matches!(
            waited.map_err(SeekError::from),
            Err(SeekError::Busy)
        ));
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_replacement_that_dies_or_is_refused_leaves_its_reader_seated_and_replaceable() {
        let mut seating = OneSeat::over("dead-replacement");
        let first = seating.admit(HELD_SLOT, None).unwrap();
        let issued = token(&first);
        let fan_out = seating.establish(OLD, first);

        let died = seating.admit(HELD_SLOT, Some(issued));
        let was_admitted = died.is_ok();
        drop(died);
        let after_death = seating.taken();
        let unheld = seating.admit(UNHELD_SLOT, Some(issued)).err();
        let after_refusal = seating.taken();
        let again = seating.admit(HELD_SLOT, Some(issued)).is_ok();
        seating.admission.seats.vacate(OLD);
        drop(fan_out);

        assert!(was_admitted && again);
        assert!(matches!(
            unheld,
            Some(Refusal::Incomplete(Incomplete { .. }))
        ));
        assert_eq!((after_death, after_refusal), (1, 1));
        assert_eq!(seating.taken(), 0);
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_reader_that_dies_while_it_is_replaced_leaves_one_seat_to_its_replacement_and_then_none() {
        let mut seating = OneSeat::over("dead-reader");
        let first = seating.admit(HELD_SLOT, None).unwrap();
        let issued = token(&first);
        let fan_out = seating.establish(OLD, first);
        let replacement = seating.admit(HELD_SLOT, Some(issued)).unwrap();

        seating.admission.seats.vacate(OLD);
        drop(fan_out);
        let orphaned = seating.taken();
        let newcomer = seating.admit(HELD_SLOT, None).err();
        let fan_out = seating.establish(NEW, replacement);
        let stale = seating.admit(HELD_SLOT, Some(issued)).err();
        let switched = seating.taken();
        seating.admission.seats.vacate(NEW);
        drop(fan_out);
        let left = seating.taken();
        let free = seating.admit(HELD_SLOT, None).is_ok();

        assert_eq!((orphaned, switched, left), (1, 1, 0));
        assert_eq!(newcomer, Some(Refusal::Busy));
        assert_eq!(stale, Some(Refusal::Busy));
        assert!(free);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri has no TCP keepalive socket options")]
    fn a_reader_proving_the_secret_reaches_the_journal() {
        let honest = answered(secret(SECRET_BYTE), |proof| proof);

        assert_ne!(honest.why, unauthenticated());
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri has no TCP keepalive socket options")]
    fn a_wrong_or_missing_proof_is_refused_before_anything_is_attached() {
        let wrong = answered(secret(WRONG_BYTE), |proof| proof);
        let missing = answered(secret(SECRET_BYTE), |mut proof| {
            let len = proof.len();
            proof[len - TAG..].fill(0);
            proof
        });

        for refused in [wrong, missing] {
            assert_eq!(refused.why, unauthenticated());
            assert!(refused.admission.devices.is_empty());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri has no TCP keepalive socket options")]
    fn a_replayed_hello_and_proof_are_refused_before_anything_is_attached() {
        let recorded = answered(secret(SECRET_BYTE), |proof| proof);
        let mut admission = guarded();
        let (mut replayer, greeting) = greeted(secret(WRONG_BYTE));
        replayer.stream.write_all(&recorded.hello).unwrap();
        replayer.stream.write_all(&recorded.proof).unwrap();

        let why = refusal(greeting, &mut admission);

        assert_eq!(why, unauthenticated());
        assert!(admission.devices.is_empty());
    }
}
