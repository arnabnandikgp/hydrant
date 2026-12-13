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

/// The settings of an [`Exporter`], started by [`Exporter::binding`] and finished by [`Binding::bind`].
///
/// This is the stand-in for platforms other than Linux. The settings are accepted and ignored, and [`Binding::bind`] returns an error of kind `Unsupported`.
pub struct Binding<M: Plain>(PhantomData<fn() -> M>);

impl<M: Plain> Binding<M> {
    /// Admits only readers that prove they hold `secret`, and proves it to them. Without one, any caller that reaches the address is admitted. The secret is cloned, and the clone is wiped when the exporter is done with it.
    pub fn secret(self, _secret: &Secret) -> Self {
        self
    }

    /// How many readers that started from a slot are served at once, 32 unless set; one more is refused as busy. Each pins a staging buffer the size of its ring.
    pub fn slot_readers(self, _most: usize) -> Self {
        self
    }

    /// How many handshakes run at once, 256 unless set and never fewer than one; a caller past that waits to be accepted.
    pub fn handshakes(self, _most: usize) -> Self {
        self
    }

    /// How long a reader that seeks may keep the connection it replaced open once the new one is up, 10 s unless set. `Remote` closes it at once; the exporter cuts one still open after this long, so a seat pins two staging buffers no longer. A time too long for the clock to count, such as `Duration::MAX`, means it is never cut.
    pub fn replaced_within(self, _within: Duration) -> Self {
        self
    }

    /// Binds the TCP listener that readers call. `addr` is a concrete address of the RDMA interface, or `0.0.0.0` or `::`: the exporter finds the device from the local address of each connection.
    ///
    /// No RDMA device is opened and the journal is not attached before a reader calls, so the journal need not be served yet. A reader that calls before it is gets [`ConnectError::NotServing`](crate::ConnectError::NotServing).
    ///
    /// # Errors
    ///
    /// The error of binding the listener. On platforms other than Linux, always an error of kind `Unsupported`.
    pub fn bind(self, _addr: impl ToSocketAddrs) -> io::Result<Exporter<M>> {
        Err(unsupported())
    }
}

/// The exporting end: follows the journal shared in a directory and pushes its events into the ring of every [`Remote`](crate::Remote) that connects.
///
/// `M` is the metadata type of the journal's records. A reader names the schema of its own type in the handshake, and is refused with [`ConnectError::Mismatch`](crate::ConnectError::Mismatch) when the journal was shared under another.
///
/// One thread serves every reader from one copy of each event. Readers at the head of the journal are not capped. Readers that started from a slot each take a seat, and [`Binding::slot_readers`] caps the seats.
///
/// This is the stand-in for platforms other than Linux. It has no value: [`Binding::bind`] always fails, so none of its methods that take `self` can be called.
pub struct Exporter<M: Plain>(Absent, PhantomData<fn() -> M>);

impl<M: Plain> Exporter<M> {
    /// Starts the settings of an exporter of the journal shared in `dir`, the directory the journal's owner shares it in, for example with `hydrant::Pumped::shared`. No secret and the default limits unless set.
    pub fn binding(_dir: &Path) -> Binding<M> {
        Binding(PhantomData)
    }

    /// An exporter with no secret and the default limits: `Exporter::binding(dir).bind(addr)`. See [`Binding::bind`].
    pub fn bind(dir: &Path, addr: impl ToSocketAddrs) -> io::Result<Self> {
        Self::binding(dir).bind(addr)
    }

    /// The address the listener is bound to, which tells the port when the exporter was bound to port 0.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        match self.0 {}
    }

    /// A handle that stops this exporter from another thread. Take it before [`Exporter::serve`], which consumes the exporter.
    pub fn stopper(&self) -> Stop {
        match self.0 {}
    }

    /// A handle that reads what this exporter counts. Take it before [`Exporter::serve`], which consumes the exporter.
    pub fn counters(&self) -> Counters {
        match self.0 {}
    }

    /// Serves until stopped or until serving fails. Once stopped it returns within a bounded time: readers get about a second to take the end, after about a second more to take the rest of their journal when it was asked to finish, and a reader's queue pair the device does not destroy is waited for only while others still are.
    ///
    /// Blocks the calling thread, which serves every reader, and runs two more threads until it returns: one for the handshakes and the liveness of the connections, one that destroys the queue pairs of the readers that left. A reader that cannot be served is dropped, with a line on standard error, and the serving goes on. A reader let go at the end of its journal or at a stop gets no such line.
    ///
    /// # Errors
    ///
    /// An error of the device or of spawning a thread ends the serving. After a stop, an error of kind `TimedOut` means the device destroyed no queue pair for two seconds, and the memory those queue pairs used is left mapped.
    pub fn serve(self, _pace: Pace) -> io::Result<()> {
        match self.0 {}
    }
}

/// The settings of a [`Remote`], started by [`Remote::dialing`] and finished by [`Dialing::connect`].
///
/// This is the stand-in for platforms other than Linux. The settings are accepted and ignored, and [`Dialing::connect`] returns an error of kind `Unsupported`.
pub struct Dialing<M: Schema, A>(PhantomData<fn() -> (M, A)>);

impl<M: Schema, A: ToSocketAddrs> Dialing<M, A> {
    /// Proves `secret` to the exporter and makes the exporter prove it. Both ends hold the same secret or neither does: otherwise connecting fails with [`ConnectError::Unauthenticated`]. The secret is cloned, and the reader keeps the clone for its seeks.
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

    /// Connects to the exporter and returns a reader at the head of the stream: it receives the events exported from then on.
    ///
    /// Blocks for the TCP connection, the handshake, the registration of the ring with the device and the exporter's first write into the ring. Each wait is bounded by the handshake deadline.
    ///
    /// # Errors
    ///
    /// A [`ConnectError`] says why. On platforms other than Linux, always [`ConnectError::Io`] of kind `Unsupported`.
    pub fn connect(self) -> Result<Remote<M>, ConnectError> {
        Err(ConnectError::Io(unsupported()))
    }
}

/// The reading end: a [`Source`] over a ring in this process that an exporter fills with RDMA writes.
///
/// `next` polls the ring and never blocks or sends anything. `park` spins for up to 20 ms instead of sleeping, because nothing wakes a reader when its ring is written. A reader that falls a whole ring behind is lapped, and `Next::Lapped` says where it resumes. `Next::Gone` means the exporter went away, or the ring held a frame that was sealed and malformed or whose checksum still failed after one second. `seek` is [`Remote::seek_to`] without the reason. Dropping the reader closes its connection, which the exporter takes as its leaving.
///
/// A frame is delivered only once the seal at each of its ends and its keyed 64-bit checksum match, so an event is never delivered half-landed or taken for another. The checksum is not a message authentication code: someone who watches the data path can work the key out, so it does not prove who wrote a frame, and the events cross the network in clear.
///
/// The reader [`Remote::connect`] returns copies each frame out of its ring once, checks that copy and lends payloads from it, so a later write to the ring cannot change what it delivered. The reader of [`Remote::connect_trusting`] lends from the ring itself.
///
/// This is the stand-in for platforms other than Linux. It has no value: [`Dialing::connect`] always fails, so none of its methods that take `self` can be called.
pub struct Remote<M: Schema>(Absent, PhantomData<fn() -> M>);

impl<M: Schema> Remote<M> {
    /// Starts the settings of a reader of the exporter at `addr`: no secret, and payloads copied out of the ring, unless set.
    pub fn dialing<A: ToSocketAddrs>(_addr: A) -> Dialing<M, A> {
        Dialing(PhantomData)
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

    /// What tells the journal this reader was admitted to from every other one.
    pub fn generation(&self) -> u64 {
        match self.0 {}
    }

    /// Moves to `slot` as `seek` does, and says why when it could not: `SeekError::Busy` is worth another try, since a seat frees when a reader that started from a slot leaves. A reader that started from a slot keeps its seat, and waits up to half a second here when the exporter has not yet let go of the connection its last seek replaced. It does not wait when another connection is replacing it on its seat, which it did not open itself: that is `SeekError::Contested`, at once.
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
