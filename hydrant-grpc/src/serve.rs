//! Starts and joins the threads of a server for any [`Protocol`]: one pump, one acceptor, the shards and, when asked for, the metrics endpoint.

mod drain;
mod shard;

use {
    crate::{
        connection::Keepalive,
        drain::{Listeners, Open},
        log,
        metrics::{Audience, Discarded, Extra, Scrapes, Stats, Subscribers},
        protocol::{Limits, Meta, Protocol},
        quota::{QuotaConfig, Quotas},
        service::ServicePolicy,
        start_gate::StartGate,
        tls,
    },
    hydrant::{
        acceptor::{Acceptor, DroppedConnections, Endpoint, Load, ShardSlot},
        journal::{JournalConfig, Opened, open},
        pump::{self, Source},
        shard::ShardReport,
        shutdown::{ShutdownSignal, Trigger},
    },
    shard::{ShardPolicy, ShardThread},
    std::{
        io,
        net::SocketAddr,
        num::NonZeroUsize,
        thread::{self, JoinHandle},
        time::Duration,
    },
    tokio::{
        runtime::{Builder, Runtime},
        sync::mpsc::unbounded_channel,
    },
    tonic::metadata::AsciiMetadataValue,
};

const FIXED_THREADS: usize = 3;
const DRAIN: Duration = Duration::from_secs(5);
const PING_INTERVAL: Duration = Duration::from_secs(10);

/// A later version may add a setting: start from `new` and change settings with the `with_` methods or by assigning the fields.
#[non_exhaustive]
pub struct ServeConfig<P: Protocol> {
    /// The endpoints to listen on: TCP addresses and Unix socket paths. TLS applies to the TCP ones only.
    pub listen: Vec<Endpoint>,
    /// At least one: a server without a shard has nowhere to hand its connections.
    pub shards: NonZeroUsize,
    /// The journal the pump writes and the shards read. [`start`] gives it one port per shard.
    pub journal: JournalConfig,
    /// The source is not read until this many subscribers have a subscription open. A shutdown request ends the wait. Default 0, which is no wait.
    pub wait_for: usize,
    /// How long after a shutdown request a shard goes on serving before it resets the connections still open. Default 5 s.
    pub drain: Duration,
    /// The interval of the keepalive pings on a stream. A shard looks at its sessions four times per interval. Default 10 s.
    pub ping_interval: Duration,
    /// The address of the Prometheus endpoint. Default `None`, which is no endpoint.
    pub metrics: Option<SocketAddr>,
    /// Series the endpoint writes after the server's own, for what the process runs beside the server. Default empty.
    pub extra_series: Vec<Extra>,
    /// The CPU the pump thread is pinned to. Default `None`, which is not pinned.
    pub pump_cpu: Option<usize>,
    /// The CPU each shard thread is pinned to, by shard index. A shard past the end of the list is not pinned. Default empty.
    pub shard_cpus: Vec<usize>,
    /// The HTTP/2 keepalive and the timeouts of a connection.
    pub keepalive: Keepalive,
    /// The protocol's limits on what a client may send. Default `P::Limits::default()`.
    pub limits: P::Limits,
    /// The quotas on subscriptions and connections.
    pub quotas: QuotaConfig,
    /// The counter of events dropped before the journal, exposed under the protocol's name for it. Give a clone to whatever drops them.
    pub discarded: Discarded,
    /// The census of subscribers the server counts into and the metrics read. Default a new one.
    pub subscribers: Subscribers,
    /// When set, a request to a method of the protocol's service must carry this value in the `x-token` header, or it is refused with `UNAUTHENTICATED`. The health service is not guarded. Default `None`.
    pub x_token: Option<AsciiMetadataValue>,
    /// The certificate and key to serve TLS with on the TCP listeners. Off Linux a `Some` makes [`start`] fail with `Unsupported`. Default `None`, which is plain TCP.
    pub tls: Option<tls::TlsConfig>,
}

impl<P: Protocol> ServeConfig<P> {
    /// The defaults for a server that listens on `listen` over the journal `journal`: one shard, nothing pinned, no metrics endpoint, no token, no TLS.
    pub fn new(listen: Vec<Endpoint>, journal: JournalConfig) -> Self {
        Self {
            listen,
            shards: NonZeroUsize::MIN,
            journal,
            wait_for: 0,
            drain: DRAIN,
            ping_interval: PING_INTERVAL,
            metrics: None,
            extra_series: Vec::new(),
            pump_cpu: None,
            shard_cpus: Vec::new(),
            keepalive: Keepalive::default(),
            limits: P::Limits::default(),
            quotas: QuotaConfig::default(),
            discarded: Discarded::default(),
            subscribers: Subscribers::default(),
            x_token: None,
            tls: None,
        }
    }

    /// Sets [`listen`](Self::listen).
    pub fn with_listen(self, listen: Vec<Endpoint>) -> Self {
        Self { listen, ..self }
    }

    /// Sets [`shards`](Self::shards).
    pub fn with_shards(self, shards: NonZeroUsize) -> Self {
        Self { shards, ..self }
    }

    /// Sets [`journal`](Self::journal).
    pub fn with_journal(self, journal: JournalConfig) -> Self {
        Self { journal, ..self }
    }

    /// Sets [`wait_for`](Self::wait_for).
    pub fn with_wait_for(self, wait_for: usize) -> Self {
        Self { wait_for, ..self }
    }

    /// Sets [`drain`](Self::drain).
    pub fn with_drain(self, drain: Duration) -> Self {
        Self { drain, ..self }
    }

    /// Sets [`ping_interval`](Self::ping_interval).
    pub fn with_ping_interval(self, ping_interval: Duration) -> Self {
        Self {
            ping_interval,
            ..self
        }
    }

    /// Sets [`metrics`](Self::metrics).
    pub fn with_metrics(self, metrics: Option<SocketAddr>) -> Self {
        Self { metrics, ..self }
    }

    /// Sets [`extra_series`](Self::extra_series).
    pub fn with_extra_series(self, extra_series: Vec<Extra>) -> Self {
        Self {
            extra_series,
            ..self
        }
    }

    /// Sets [`pump_cpu`](Self::pump_cpu).
    pub fn with_pump_cpu(self, pump_cpu: Option<usize>) -> Self {
        Self { pump_cpu, ..self }
    }

    /// Sets [`shard_cpus`](Self::shard_cpus).
    pub fn with_shard_cpus(self, shard_cpus: Vec<usize>) -> Self {
        Self { shard_cpus, ..self }
    }

    /// Sets [`keepalive`](Self::keepalive).
    pub fn with_keepalive(self, keepalive: Keepalive) -> Self {
        Self { keepalive, ..self }
    }

    /// Sets [`limits`](Self::limits).
    pub fn with_limits(self, limits: P::Limits) -> Self {
        Self { limits, ..self }
    }

    /// Sets [`quotas`](Self::quotas).
    pub fn with_quotas(self, quotas: QuotaConfig) -> Self {
        Self { quotas, ..self }
    }

    /// Sets [`discarded`](Self::discarded).
    pub fn with_discarded(self, discarded: Discarded) -> Self {
        Self { discarded, ..self }
    }

    /// Sets [`subscribers`](Self::subscribers).
    pub fn with_subscribers(self, subscribers: Subscribers) -> Self {
        Self {
            subscribers,
            ..self
        }
    }

    /// Sets [`x_token`](Self::x_token).
    pub fn with_x_token(self, x_token: Option<AsciiMetadataValue>) -> Self {
        Self { x_token, ..self }
    }

    /// Sets [`tls`](Self::tls).
    pub fn with_tls(self, tls: Option<tls::TlsConfig>) -> Self {
        Self { tls, ..self }
    }

    /// Sets [`shards`](Self::shards) to the length of [`shard_cpus`](Self::shard_cpus) when it names CPUs, otherwise to the CPUs available minus three for the other threads. At least one.
    pub fn fit_shards_to_cpus(&mut self) {
        let shards = match self.shard_cpus.len() {
            0 => {
                let cpus = thread::available_parallelism().map_or(1, NonZeroUsize::get);
                cpus.saturating_sub(FIXED_THREADS)
            }
            pinned => pinned,
        };
        self.shards = NonZeroUsize::new(shards).unwrap_or(NonZeroUsize::MIN);
    }
}

/// A later version may add a field: it is built with `new` and read by field.
#[derive(Debug)]
#[non_exhaustive]
pub struct ServeReport {
    /// What the pump thread counted.
    pub pump: pump::PumpReport,
    /// What each shard thread counted, by shard index.
    pub shards: Vec<ShardReport>,
}

impl ServeReport {
    /// Builds a report from its parts.
    pub fn new(pump: pump::PumpReport, shards: Vec<ShardReport>) -> Self {
        Self { pump, shards }
    }
}

/// A running server: the threads [`start`] spawned. Dropping it leaves them running until the shutdown signal.
pub struct Server {
    endpoints: Vec<Endpoint>,
    pump: JoinHandle<pump::PumpReport>,
    stop_accepting: Trigger,
    acceptor: JoinHandle<()>,
    shards: Vec<JoinHandle<io::Result<ShardReport>>>,
}

/// Starts a server of the protocol `P` and returns once every listener is bound and every thread is spawned.
///
/// A pump thread reads `source` into the journal of `config`, an acceptor thread hands each connection to the least loaded shard, and each shard serves its connections. After a request on `shutdown` the pump ends, the listeners close, each stream is closed with `UNAVAILABLE` and the position to resume from, and the connections still open after [`ServeConfig::drain`] are reset. With a metrics endpoint it prints the address it bound on standard output.
///
/// # Errors
///
/// An address that cannot be bound, a certificate or key that cannot be loaded, TLS asked for where the kernel has none, a journal the configuration cannot open, a source whose largest draft the journal has no place for, or a thread that cannot be spawned.
pub fn start<P: Protocol>(
    source: impl Source<Meta = Meta<P>>,
    shutdown: ShutdownSignal,
    config: ServeConfig<P>,
) -> io::Result<Server> {
    let shards = config.shards.get();
    let tls = prepare_tls(&config)?;
    let Opened {
        writer,
        ports,
        observer,
        ..
    } = open(config.journal.clone().with_ports(shards)).map_err(io::Error::other)?;
    let subscribers = config.subscribers.clone();
    let quotas = Quotas::new(&config.quotas);
    let (accepting, stop_accepting) = ShutdownSignal::manual();
    let (listeners, open) = Listeners::stopped_by(stop_accepting.clone());
    let source = StartGate::new(
        source,
        subscribers.clone(),
        config.wait_for,
        shutdown.clone(),
        listeners,
    );
    let pump = pump::Pump::new(source, writer, shutdown.clone()).map_err(io::Error::other)?;
    let dropped = DroppedConnections::default();
    let loads: Vec<Load> = (0..shards).map(|_| Load::default()).collect();
    let stats = Stats {
        observer: observer.clone(),
        subscribers: subscribers.clone(),
        dropped: dropped.clone(),
        discarded: config.discarded.clone(),
        loads: loads.clone(),
        audience: Audience::Grpc,
        vocabulary: P::VOCABULARY,
        extra: config.extra_series.clone().into(),
    };
    let scrapes = config
        .metrics
        .map(|address| Scrapes::bind(address, stats, shutdown.clone()))
        .transpose()?;

    let policy = ShardPolicy {
        service: ServicePolicy {
            subscribers,
            message_bytes: config.limits.message_bytes(),
            limits: config.limits,
            token: config.x_token.clone(),
            quotas,
        },
        ping_interval: config.ping_interval,
        drain: config.drain,
        keepalive: config.keepalive,
        tls,
        dropped: dropped.clone(),
        shutdown: shutdown.clone(),
    };
    let mut connections = Vec::new();
    let mut shards = Vec::new();
    for (index, (load, port)) in loads.into_iter().zip(ports).enumerate() {
        let (sender, receiver) = unbounded_channel();
        connections.push(ShardSlot {
            connections: sender,
            load: load.clone(),
        });
        let thread = ShardThread::<P> {
            port,
            load,
            connections: receiver,
            policy: policy.clone(),
        };
        shards.push(shard::spawn(
            index,
            config.shard_cpus.get(index).copied(),
            thread,
        )?);
    }

    let runtime = Builder::new_current_thread().enable_all().build()?;
    let bound = {
        let _entered = runtime.enter();
        config
            .listen
            .iter()
            .map(Endpoint::bind)
            .collect::<io::Result<Vec<_>>>()?
    };
    if let Some(scrapes) = scrapes {
        scrapes.spawn_holding(Some(open.clone()))?;
    }
    let endpoints = bound.iter().map(|bound| bound.local.clone()).collect();
    let listeners = bound.into_iter().map(|bound| bound.listener).collect();
    shutdown.on_request({
        let stop_accepting = stop_accepting.clone();
        move || stop_accepting.request()
    });
    let acceptor = spawn_acceptor(Doors {
        runtime,
        serving: Acceptor::new(listeners, connections, accepting, dropped),
        open,
    })?;

    let pump = pump.spawn(config.pump_cpu)?;
    Ok(Server {
        endpoints,
        pump,
        stop_accepting,
        acceptor,
        shards,
    })
}

/// Spawns the metrics endpoint of a process that serves no gRPC listener, and wraps `source` as [`start`] wraps its own: once a stop is requested, the source ends and its finish waits for the endpoint to close before the pump drops it.
///
/// A source that holds a lock, such as the reader lock of a ring, so releases it only after the metrics address is free, and a successor that takes the lock can bind the same address.
///
/// # Errors
///
/// When the endpoint's thread cannot be started.
pub fn closing_scrapes_first<S: Source, M: Send + Sync + 'static>(
    source: S,
    scrapes: Option<Scrapes<M>>,
    shutdown: ShutdownSignal,
) -> io::Result<impl Source<Meta = S::Meta>> {
    // the endpoint is the only listener, and it closes on `shutdown`: nothing waits on this trigger
    let (_, unused) = ShutdownSignal::manual();
    let (listeners, open) = Listeners::stopped_by(unused);
    if let Some(scrapes) = scrapes {
        scrapes.spawn_holding(Some(open))?;
    }
    Ok(StartGate::new(
        source,
        Subscribers::default(),
        0,
        shutdown,
        listeners,
    ))
}

#[cfg(target_os = "linux")]
type Tls = Option<tls::Certified>;
#[cfg(not(target_os = "linux"))]
type Tls = PlainOnly;

#[cfg(not(target_os = "linux"))]
#[derive(Clone, Default)]
pub(crate) struct PlainOnly;

#[cfg(target_os = "linux")]
fn prepare_tls<P: Protocol>(config: &ServeConfig<P>) -> io::Result<Tls> {
    tls::prepare(config.tls.as_ref())
}

#[cfg(not(target_os = "linux"))]
fn prepare_tls<P: Protocol>(config: &ServeConfig<P>) -> io::Result<Tls> {
    tls::refuse(config.tls.as_ref()).map(|()| PlainOnly)
}

struct Doors {
    runtime: Runtime,
    serving: Acceptor,
    open: Open,
}

impl Doors {
    fn serve_until_stopped(self) {
        self.runtime.block_on(self.serving);
        drop(self.runtime);
        drop(self.open);
    }
}

fn spawn_acceptor(doors: Doors) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("hydrant-acceptor".into())
        .spawn(move || doors.serve_until_stopped())
}

impl Server {
    /// The endpoints bound, in the order of [`ServeConfig::listen`]. A TCP address given with port 0 carries the port the system chose.
    pub fn endpoints(&self) -> &[Endpoint] {
        &self.endpoints
    }

    /// Blocks until the pump thread ends, which it does after a shutdown request or at the end of the source, then closes the listeners and waits for the acceptor and the shards. Returns what the threads counted.
    ///
    /// # Errors
    ///
    /// A thread that panicked, or the error a shard ended with.
    pub fn join(self) -> io::Result<ServeReport> {
        let pump = joined(self.pump, "pump")?;
        self.stop_accepting.request();
        joined(self.acceptor, "acceptor")?;
        let shards = self
            .shards
            .into_iter()
            .map(|thread| joined(thread, "shard")?)
            .collect::<io::Result<Vec<_>>>()?;
        log::flush();
        Ok(ServeReport { pump, shards })
    }
}

fn joined<T>(thread: JoinHandle<T>, name: &str) -> io::Result<T> {
    thread
        .join()
        .map_err(|_| io::Error::other(format!("{name} thread panicked")))
}
