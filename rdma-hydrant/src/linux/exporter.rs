use {
    super::{door::Door, reaper::Reaper, serving::Serving},
    crate::{Counters, Pace, Stop, landing::Key},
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

pub struct Exporter<M: Plain> {
    listener: TcpListener,
    share: PathBuf,
    stop: Stop,
    counters: Counters,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain> Exporter<M> {
    pub fn bind(dir: &Path, addr: impl ToSocketAddrs) -> io::Result<Self> {
        let listener = TcpListener::bind(addr)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            share: dir.to_path_buf(),
            stop: Stop::default(),
            counters: Counters::default(),
            meta: PhantomData,
        })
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
        let door = Door::<M>::new(
            self.listener,
            self.share,
            key,
            self.stop.clone(),
            arrive,
            heard,
        );
        let door = thread::Builder::new()
            .name(DOOR_THREAD.to_owned())
            .spawn(move || door.run())?;
        let reaper = thread::Builder::new()
            .name(REAPER_THREAD.to_owned())
            .spawn(move || reaper.run())?;
        let served = Serving::new(arrivals, gone, closing, key, self.stop, self.counters).run(pace);
        let reaped = reaper
            .join()
            .map_err(|_| io::Error::other("the reaper thread panicked"));
        let opened = door
            .join()
            .unwrap_or_else(|_| Err(io::Error::other("the door thread panicked")));
        served.and(reaped).and(opened)
    }
}
