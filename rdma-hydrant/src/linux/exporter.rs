use {
    super::{
        door::{Door, Inside, Limits, MOST_GREETINGS, MOST_SLOT_READERS},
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

const DOOR_THREAD: &str = "rdma-hydrant-door";
const REAPER_THREAD: &str = "rdma-hydrant-reaper";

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

    pub fn bind(self, addr: impl ToSocketAddrs) -> io::Result<Exporter<M>> {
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

    pub fn bind(dir: &Path, addr: impl ToSocketAddrs) -> io::Result<Self> {
        Self::binding(dir).bind(addr)
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    pub fn stopper(&self) -> Stop {
        self.stop.clone()
    }

    pub fn counters(&self) -> Counters {
        self.counters.clone()
    }

    /// Serves until stopped or until serving fails. Once stopped it returns within a bounded time: readers get about a second to take the end, and a reader's queue pair the device does not destroy is waited for only while others still are.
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
