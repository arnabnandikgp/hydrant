use {
    crate::{
        Events,
        serve::{self, ServeConfig, ServeReport},
    },
    hydrant::{
        Event, StartError,
        acceptor::Endpoint,
        journal::JournalConfig,
        shutdown::{ShutdownSignal, Signals},
    },
    std::{error::Error, fmt, io, marker::PhantomData, net::SocketAddr, path::Path},
};

/// Serves the events of `E` in the wire format of [`Events<E>`](crate::Events).
pub struct Server<E>(PhantomData<fn() -> E>);

/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum ServeError {
    /// The events directory could not be read as a stream of `E`.
    Start(StartError),
    /// The signal thread, a listener or a server thread could not be started, or a server thread panicked or failed.
    Io(io::Error),
}

impl<E: Event> Server<E> {
    /// Serves the events a `Publisher<E>` writes to the directory `events` on the TCP address `listen`, and blocks until SIGINT or SIGTERM. It then drains for up to 5 s and returns what the threads counted.
    ///
    /// It blocks both signals in the calling thread and handles them on a thread of its own; a second signal exits the process. It runs one shard per available CPU beyond three, at least one, over a journal sized for `E::MAX_PAYLOAD`, with the defaults of [`ServeConfig`]: no TLS, no metrics endpoint, no token. Use [`serve::start`] to set those.
    ///
    /// # Errors
    ///
    /// [`ServeError::Start`] when `events` cannot be read as a stream of `E`, [`ServeError::Io`] for everything [`serve::start`] and [`serve::Server::join`] refuse.
    pub fn serve(events: &Path, listen: SocketAddr) -> Result<ServeReport, ServeError> {
        let shutdown = Signals::spawn()?.signal();
        Ok(Self::start(events, Endpoint::Tcp(listen), shutdown)?.join()?)
    }

    fn start(
        events: &Path,
        listen: Endpoint,
        shutdown: ShutdownSignal,
    ) -> Result<serve::Server, ServeError> {
        let source = hydrant::source::<E>(events)?;
        Ok(serve::start(source, shutdown, Self::config(listen))?)
    }

    fn config(listen: Endpoint) -> ServeConfig<Events<E>> {
        let journal = JournalConfig::sized_for(E::MAX_PAYLOAD, E::RING.publishing_threads);
        let mut config = ServeConfig::new(vec![listen], journal);
        config.fit_shards_to_cpus();
        config
    }
}

impl From<StartError> for ServeError {
    fn from(error: StartError) -> Self {
        Self::Start(error)
    }
}

impl From<io::Error> for ServeError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl fmt::Display for ServeError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Start(error) => write!(out, "cannot read the events: {error}"),
            Self::Io(error) => write!(out, "cannot serve: {error}"),
        }
    }
}

impl Error for ServeError {}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use {
        super::*,
        crate::client::Client,
        hydrant::{
            Publisher,
            wincode::{SchemaRead, SchemaWrite},
        },
        std::{fs, path::PathBuf, process},
    };

    const EVENTS: u64 = 100;
    const FIRST_REPLAYABLE: u64 = 1;
    const MAX_PAYLOAD: usize = 64;

    #[derive(Clone, Copy, Debug, PartialEq, SchemaRead, SchemaWrite)]
    #[wincode(crate = "hydrant::wincode")]
    struct Tick {
        id: u64,
    }

    impl Event for Tick {
        const STREAM: &str = "server.ticks";
        const MAX_PAYLOAD: usize = MAX_PAYLOAD;

        fn position(&self) -> u64 {
            self.id
        }
    }

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("grpc-hydrant-server-{}", process::id()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn payload(id: u64) -> Vec<u8> {
        format!("tick {id}").into_bytes()
    }

    fn address(server: &serve::Server) -> String {
        match &server.endpoints()[0] {
            Endpoint::Tcp(address) => format!("http://{address}"),
            Endpoint::Unix(path) => panic!("bound to {}", path.display()),
        }
    }

    async fn receive(address: String) -> Vec<(Tick, Vec<u8>)> {
        let mut client = Client::<Tick>::connect(&address).await.unwrap();
        let mut updates = client.subscribe(Some(FIRST_REPLAYABLE)).await.unwrap();
        let mut received = Vec::new();
        while received.len() < EVENTS as usize {
            let update = updates.next().await.unwrap().expect("the stream is open");
            received.push((update.header, update.payload.to_vec()));
        }
        received
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_client_receives_every_published_event_in_order() {
        let scratch = Scratch::new();
        let mut publisher = Publisher::<Tick>::create(&scratch.0).unwrap();
        let (shutdown, stop) = ShutdownSignal::manual();
        let listen = Endpoint::Tcp(SocketAddr::from(([127, 0, 0, 1], 0)));
        let server = Server::<Tick>::start(&scratch.0, listen, shutdown).unwrap();
        (0..FIRST_REPLAYABLE + EVENTS)
            .for_each(|id| publisher.publish(&Tick { id }, &payload(id)).unwrap());

        let received = receive(address(&server)).await;

        let expected: Vec<_> = (FIRST_REPLAYABLE..FIRST_REPLAYABLE + EVENTS)
            .map(|id| (Tick { id }, payload(id)))
            .collect();
        assert_eq!(received, expected);
        stop.request();
        tokio::task::spawn_blocking(move || server.join().unwrap())
            .await
            .unwrap();
    }
}
