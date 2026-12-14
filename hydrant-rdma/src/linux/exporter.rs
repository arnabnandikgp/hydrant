use {
    super::{
        door::{Door, Inside, Limits, MOST_GREETINGS, MOST_SLOT_READERS},
        ffi,
        reaper::{Linger, Reaper},
        seats::SWITCH_WITHIN,
        serving::{Parted, Serving},
    },
    crate::{Counters, Pace, Secret, Stop, landing::Key},
    hydrant::journal::Plain,
    std::{
        io,
        marker::PhantomData,
        net::{SocketAddr, TcpListener, ToSocketAddrs},
        path::{Path, PathBuf},
        sync::mpsc,
        thread,
        time::Duration,
    },
};

const DOOR_THREAD: &str = "hydrant-rdma-door";
const REAPER_THREAD: &str = "hydrant-rdma-reaper";

/// The settings of an [`Exporter`], started by [`Exporter::binding`] and finished by [`Binding::bind`].
pub struct Binding<M: Plain> {
    share: PathBuf,
    secret: Option<Secret>,
    limits: Limits,
    linger: Linger,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain> Binding<M> {
    /// Makes the exporter keep a closed reader's queue pair, and so its pinned staging, for `linger` before it destroys it.
    #[cfg(test)]
    pub(super) fn lingering(self, linger: Duration) -> Self {
        Self {
            linger: Linger(linger),
            ..self
        }
    }

    /// Admits only readers that prove they hold `secret`, and proves it to them. Without one, any caller that reaches the address is admitted. The secret is cloned, and the clone is wiped when the exporter is done with it.
    pub fn secret(self, secret: &Secret) -> Self {
        Self {
            secret: Some(secret.clone()),
            ..self
        }
    }

    /// How many readers that started from a slot are served at once, 32 unless set; one more is refused as busy. Each pins a staging buffer the size of its ring.
    pub fn slot_readers(self, most: usize) -> Self {
        let limits = Limits {
            slot_readers: most,
            ..self.limits
        };
        Self { limits, ..self }
    }

    /// How many handshakes run at once, 256 unless set and never fewer than one; a caller past that waits to be accepted.
    pub fn handshakes(self, most: usize) -> Self {
        let limits = Limits {
            greetings: most.max(1),
            ..self.limits
        };
        Self { limits, ..self }
    }

    /// How long a reader that seeks may keep the connection it replaced open once the new one is up, 10 s unless set. `Remote` closes it at once; the exporter cuts one still open after this long, so a seat pins two staging buffers no longer. A time too long for the clock to count, such as `Duration::MAX`, means it is never cut.
    pub fn replaced_within(self, within: Duration) -> Self {
        let limits = Limits {
            switch_within: within,
            ..self.limits
        };
        Self { limits, ..self }
    }

    /// Binds the TCP listener that readers call. `addr` is a concrete address of the RDMA interface, or `0.0.0.0` or `::`: the exporter finds the device from the local address of each connection.
    ///
    /// No RDMA device is opened and the journal is not attached before a reader calls, so the journal need not be served yet. A reader that calls before it is gets [`ConnectError::NotServing`](crate::ConnectError::NotServing). `libibverbs.so.1` is opened here, so an exporter on a machine without it fails at once and not at its first reader.
    ///
    /// # Errors
    ///
    /// An error of kind `NotFound` that names the library when `libibverbs.so.1` or one of its verbs is missing, or the error of binding the listener. On platforms other than Linux, always an error of kind `Unsupported`.
    pub fn bind(self, addr: impl ToSocketAddrs) -> io::Result<Exporter<M>> {
        ffi::load()?;
        let addrs: Vec<SocketAddr> = addr.to_socket_addrs()?.collect();
        let listener = TcpListener::bind(&addrs[..]).map_err(|error| {
            io::Error::new(error.kind(), format!("cannot listen on {addrs:?}: {error}"))
        })?;
        listener.set_nonblocking(true)?;
        Ok(Exporter {
            listener,
            share: self.share,
            secret: self.secret,
            limits: self.limits,
            linger: self.linger,
            stop: Stop::default(),
            counters: Counters::default(),
            meta: PhantomData,
        })
    }
}

/// The exporting end: follows the journal shared in a directory and pushes its events into the ring of every [`Remote`](crate::Remote) that connects.
///
/// `M` is the metadata type of the journal's records. A reader names the schema of its own type in the handshake, and is refused with [`ConnectError::Mismatch`](crate::ConnectError::Mismatch) when the journal was shared under another.
///
/// One thread serves every reader from one copy of each event. Readers at the head of the journal are not capped. Readers that started from a slot each take a seat, and [`Binding::slot_readers`] caps the seats.
pub struct Exporter<M: Plain> {
    listener: TcpListener,
    share: PathBuf,
    secret: Option<Secret>,
    limits: Limits,
    linger: Linger,
    stop: Stop,
    counters: Counters,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain> Exporter<M> {
    /// Starts the settings of an exporter of the journal shared in `dir`, the directory the journal's owner shares it in, for example with `hydrant::Pumped::shared`. No secret and the default limits unless set.
    pub fn binding(dir: &Path) -> Binding<M> {
        Binding {
            share: dir.to_path_buf(),
            secret: None,
            limits: Limits {
                greetings: MOST_GREETINGS,
                slot_readers: MOST_SLOT_READERS,
                switch_within: SWITCH_WITHIN,
            },
            linger: Linger::default(),
            meta: PhantomData,
        }
    }

    /// An exporter with no secret and the default limits: `Exporter::binding(dir).bind(addr)`. See [`Binding::bind`].
    pub fn bind(dir: &Path, addr: impl ToSocketAddrs) -> io::Result<Self> {
        Self::binding(dir).bind(addr)
    }

    /// The address the listener is bound to, which tells the port when the exporter was bound to port 0.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// A handle that stops this exporter from another thread. Take it before [`Exporter::serve`], which consumes the exporter.
    pub fn stopper(&self) -> Stop {
        self.stop.clone()
    }

    /// A handle that reads what this exporter counts. Take it before [`Exporter::serve`], which consumes the exporter.
    pub fn counters(&self) -> Counters {
        self.counters.clone()
    }

    /// Serves until stopped or until serving fails. Once stopped it returns within a bounded time: readers get about a second to take the end, after about a second more to take the rest of their journal when it was asked to finish, and a reader's queue pair the device does not destroy is waited for only while others still are.
    ///
    /// Blocks the calling thread, which serves every reader, and runs two more threads until it returns: one for the handshakes and the liveness of the connections, one that destroys the queue pairs of the readers that left. A reader that cannot be served is dropped, with a line on standard error, and the serving goes on. A reader let go at the end of its journal or at a stop gets no such line.
    ///
    /// # Errors
    ///
    /// An error of the device or of spawning a thread ends the serving. After a stop, an error of kind `TimedOut` means the device destroyed no queue pair for two seconds, and the memory those queue pairs used is left mapped.
    pub fn serve(self, pace: Pace) -> io::Result<()> {
        let key = Key::random();
        let (arrive, arrivals) = mpsc::channel();
        let (gone, heard) = mpsc::channel();
        let (closing, closings) = mpsc::channel();
        let reaper = Reaper::new(closings, gone.clone(), self.linger);
        let ended = Stop::default();
        let door = Door::<M>::new(
            self.listener,
            self.share,
            key,
            self.secret,
            self.stop.clone(),
            self.limits,
            Inside {
                arrivals: arrive,
                gone: heard,
                ended: ended.clone(),
                counters: self.counters.clone(),
            },
        );
        let door = thread::Builder::new()
            .name(DOOR_THREAD.to_owned())
            .spawn(move || door.run())?;
        let reaper = thread::Builder::new()
            .name(REAPER_THREAD.to_owned())
            .spawn(move || reaper.run());
        let serving = Serving::new(arrivals, gone, closing, key, self.stop, self.counters);
        let (served, parted) = match reaper.is_ok() {
            true => serving.run(pace),
            false => (Ok(()), Parted::Whole),
        };
        ended.stop();
        let reaped = match parted {
            Parted::Whole => reaper.and_then(|reaper| {
                reaper
                    .join()
                    .map_err(|_| io::Error::other("the reaper thread panicked"))
            }),
            Parted::Stuck => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the device did not destroy a reader's queue pair; its staging stays mapped",
            )),
        };
        let opened = door
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("the door thread panicked")));
        served.and(reaped).and(opened)
    }
}
