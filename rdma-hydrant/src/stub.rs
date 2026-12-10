use {
    super::{ConnectError, Counters, Pace, Stop},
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

pub struct Exporter<M: Plain>(Absent, PhantomData<fn() -> M>);

impl<M: Plain> Exporter<M> {
    pub fn bind(_dir: &Path, _addr: impl ToSocketAddrs) -> io::Result<Self> {
        Err(unsupported())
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

pub struct Remote<M: Schema>(Absent, PhantomData<fn() -> M>);

impl<M: Schema> Remote<M> {
    pub fn connect(_addr: impl ToSocketAddrs) -> Result<Self, ConnectError> {
        Err(ConnectError::Io(unsupported()))
    }

    /// # Safety
    ///
    /// The exporter at `addr` must be trusted to honour flow control: never to write over bytes of the ring this reader has not consumed. A faulty or hostile exporter could otherwise change the bytes behind a lent payload.
    pub unsafe fn connect_trusting(_addr: impl ToSocketAddrs) -> Result<Self, ConnectError> {
        Err(ConnectError::Io(unsupported()))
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
