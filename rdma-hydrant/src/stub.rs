use {
    super::{ConnectError, Counters, Pace, Secret, SeekError, Stop},
    hydrant::journal::{Copied, Incomplete, Next, Parked, Plain, Schema, Source},
    std::{
        io,
        marker::PhantomData,
        net::{SocketAddr, ToSocketAddrs},
        ops::Range,
        path::Path,
        time::Duration,
    },
};

enum Absent {}

fn unsupported() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, "RDMA is Linux only")
}

pub struct Binding<M: Plain>(PhantomData<fn() -> M>);

impl<M: Plain> Binding<M> {
    pub fn secret(self, _secret: &Secret) -> Self {
        self
    }

    pub fn slot_readers(self, _most: usize) -> Self {
        self
    }

    pub fn handshakes(self, _most: usize) -> Self {
        self
    }

    pub fn replaced_within(self, _within: Duration) -> Self {
        self
    }

    pub fn bind(self, _addr: impl ToSocketAddrs) -> io::Result<Exporter<M>> {
        Err(unsupported())
    }
}

pub struct Exporter<M: Plain>(Absent, PhantomData<fn() -> M>);

impl<M: Plain> Exporter<M> {
    pub fn binding(_dir: &Path) -> Binding<M> {
        Binding(PhantomData)
    }

    pub fn bind(dir: &Path, addr: impl ToSocketAddrs) -> io::Result<Self> {
        Self::binding(dir).bind(addr)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self.0 {}
    }

    pub fn stopper(&self) -> Stop {
        match self.0 {}
    }

    pub fn counters(&self) -> Counters {
        match self.0 {}
    }

    pub fn serve(self, _pace: Pace) -> io::Result<()> {
        match self.0 {}
    }
}

pub struct Dialing<M: Schema, A>(PhantomData<fn() -> (M, A)>);

impl<M: Schema, A: ToSocketAddrs> Dialing<M, A> {
    pub fn secret(self, _secret: &Secret) -> Self {
        self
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
        self
    }

    pub fn connect(self) -> Result<Remote<M>, ConnectError> {
        Err(ConnectError::Io(unsupported()))
    }
}

pub struct Remote<M: Schema>(Absent, PhantomData<fn() -> M>);

impl<M: Schema> Remote<M> {
    pub fn dialing<A: ToSocketAddrs>(_addr: A) -> Dialing<M, A> {
        Dialing(PhantomData)
    }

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

    /// What tells the journal this reader was admitted to from every other one.
    pub fn generation(&self) -> u64 {
        match self.0 {}
    }

    pub fn seek_to(&mut self, _slot: u64) -> Result<(), SeekError> {
        match self.0 {}
    }
}

impl<M: Schema> Source<M> for Remote<M> {
    fn next(&mut self) -> Next<'_, M> {
        match self.0 {}
    }

    fn copy(&mut self, _range: Range<usize>, _out: &mut [u8]) -> Copied {
        match self.0 {}
    }

    fn copy_into(&mut self, _range: Range<usize>, _out: &mut Vec<u8>) -> Copied {
        match self.0 {}
    }

    fn park(&mut self) -> Parked {
        match self.0 {}
    }

    fn seek(&mut self, _slot: u64) -> Result<(), Incomplete> {
        match self.0 {}
    }
}
