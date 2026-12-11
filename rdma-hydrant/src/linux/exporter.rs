use {
    super::{
        door::{Door, Inside, Sharing},
        reaper::Reaper,
        serving::Serving,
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
    },
};

const DOOR_THREAD: &str = "rdma-hydrant-door";
const REAPER_THREAD: &str = "rdma-hydrant-reaper";

pub struct Binding<M: Plain> {
    share: PathBuf,
    secret: Option<Secret>,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain> Binding<M> {
    pub fn secret(self, secret: &Secret) -> Self {
        Self {
            secret: Some(secret.clone()),
            ..self
        }
    }

    pub fn bind(self, addr: impl ToSocketAddrs) -> io::Result<Exporter<M>> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        Ok(Exporter {
            listener,
            share: self.share,
            secret: self.secret,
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
    stop: Stop,
    counters: Counters,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain> Exporter<M> {
    pub fn binding(dir: &Path) -> Binding<M> {
        Binding {
            share: dir.to_path_buf(),
            secret: None,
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

    pub fn serve(self, pace: Pace) -> io::Result<()> {
        let key = Key::random();
        let (arrive, arrivals) = mpsc::channel();
        let (gone, heard) = mpsc::channel();
        let (closing, closings) = mpsc::channel();
        let reaper = Reaper::new(closings, gone.clone());
        let sharing = Sharing::new();
        let door = Door::<M>::new(
            self.listener,
            self.share,
            key,
            self.secret,
            self.stop.clone(),
            Inside {
                arrivals: arrive,
                gone: heard,
                shared: sharing.clone(),
            },
        );
        let door = thread::Builder::new()
            .name(DOOR_THREAD.to_owned())
            .spawn(move || door.run())?;
        let reaper = thread::Builder::new()
            .name(REAPER_THREAD.to_owned())
            .spawn(move || reaper.run());
        let serving = Serving::new(
            arrivals,
            gone,
            closing,
            sharing,
            key,
            self.stop,
            self.counters,
        );
        let served = match reaper.is_ok() {
            true => serving.run(pace),
            false => Ok(()),
        };
        let reaped = reaper.and_then(|reaper| {
            reaper
                .join()
                .map_err(|_| io::Error::other("the reaper thread panicked"))
        });
        let opened = door
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("the door thread panicked")));
        served.and(reaped).and(opened)
    }
}
