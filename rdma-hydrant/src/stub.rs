use {
    super::{ConnectError, Counters, Pace, Secret, SeekError, Stop},
    hydrant::journal::{Copied, Incomplete, Next, Parked, Plain, Schema, Source},
    std::{
        io,
        marker::PhantomData,
        net::{SocketAddr, ToSocketAddrs},
        ops::Range,
        path::Path,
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

    /// # Safety
    ///
    /// The exporter must be trusted to honour flow control: never to write over bytes of the ring this reader has not consumed. A faulty or hostile exporter could otherwise change the bytes behind a lent payload.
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

    /// # Safety
    ///
    /// The exporter at `addr` must be trusted to honour flow control: never to write over bytes of the ring this reader has not consumed. A faulty or hostile exporter could otherwise change the bytes behind a lent payload.
    pub unsafe fn connect_trusting(addr: impl ToSocketAddrs) -> Result<Self, ConnectError> {
        // SAFETY: the caller upholds `trusting`'s contract, which is this function's
        unsafe { Self::dialing(addr).trusting() }.connect()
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
