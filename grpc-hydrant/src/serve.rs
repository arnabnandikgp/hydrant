mod drain;
mod shard;

use {
    crate::{
        connection::Keepalive,
        drain::{Listeners, Open},
        log,
        metrics::{Audience, Discarded, Scrapes, Stats, Subscribers},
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
const NO_SHARDS: &str = "a server needs at least one shard to hand its connections to";

/// A later version may add a setting: start from `new` and change settings with the `with_` methods or by assigning the fields.
#[non_exhaustive]
pub struct ServeConfig<P: Protocol> {
    pub listen: Vec<Endpoint>,
    pub shards: usize,
    pub journal: JournalConfig,
    pub wait_for: usize,
    pub drain: Duration,
    pub ping_interval: Duration,
    pub metrics: Option<SocketAddr>,
    pub pump_cpu: Option<usize>,
    pub shard_cpus: Vec<usize>,
    pub keepalive: Keepalive,
    pub limits: P::Limits,
    pub quotas: QuotaConfig,
    pub discarded: Discarded,
    pub subscribers: Subscribers,
    pub x_token: Option<AsciiMetadataValue>,
    pub tls: Option<tls::TlsConfig>,
}

impl<P: Protocol> ServeConfig<P> {
    pub fn new(listen: Vec<Endpoint>, journal: JournalConfig) -> Self {
        Self {
            listen,
            shards: 1,
            journal,
            wait_for: 0,
            drain: DRAIN,
            ping_interval: PING_INTERVAL,
            metrics: None,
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

    pub fn with_listen(self, listen: Vec<Endpoint>) -> Self {
        Self { listen, ..self }
    }

    pub fn with_shards(self, shards: usize) -> Self {
        Self { shards, ..self }
    }

    pub fn with_journal(self, journal: JournalConfig) -> Self {
        Self { journal, ..self }
    }

    pub fn with_wait_for(self, wait_for: usize) -> Self {
        Self { wait_for, ..self }
    }

    pub fn with_drain(self, drain: Duration) -> Self {
        Self { drain, ..self }
    }

    pub fn with_ping_interval(self, ping_interval: Duration) -> Self {
        Self {
            ping_interval,
            ..self
        }
    }

    pub fn with_metrics(self, metrics: Option<SocketAddr>) -> Self {
        Self { metrics, ..self }
    }

    pub fn with_pump_cpu(self, pump_cpu: Option<usize>) -> Self {
        Self { pump_cpu, ..self }
    }

    pub fn with_shard_cpus(self, shard_cpus: Vec<usize>) -> Self {
        Self { shard_cpus, ..self }
    }

    pub fn with_keepalive(self, keepalive: Keepalive) -> Self {
        Self { keepalive, ..self }
    }

    pub fn with_limits(self, limits: P::Limits) -> Self {
        Self { limits, ..self }
    }

    pub fn with_quotas(self, quotas: QuotaConfig) -> Self {
        Self { quotas, ..self }
    }

    pub fn with_discarded(self, discarded: Discarded) -> Self {
        Self { discarded, ..self }
    }

    pub fn with_subscribers(self, subscribers: Subscribers) -> Self {
        Self {
            subscribers,
            ..self
        }
    }

    pub fn with_x_token(self, x_token: Option<AsciiMetadataValue>) -> Self {
        Self { x_token, ..self }
    }

    pub fn with_tls(self, tls: Option<tls::TlsConfig>) -> Self {
        Self { tls, ..self }
    }

    pub fn fit_shards_to_cpus(&mut self) {
        self.shards = match self.shard_cpus.len() {
            0 => {
                let cpus = thread::available_parallelism().map_or(1, NonZeroUsize::get);
                cpus.saturating_sub(FIXED_THREADS).max(1)
            }
            pinned => pinned,
        };
    }
}

/// A later version may add a field: it is built with `new` and read by field.
#[derive(Debug)]
#[non_exhaustive]
pub struct ServeReport {
    pub pump: pump::PumpReport,
    pub shards: Vec<ShardReport>,
}

impl ServeReport {
    pub fn new(pump: pump::PumpReport, shards: Vec<ShardReport>) -> Self {
        Self { pump, shards }
    }
}

pub struct Server {
    endpoints: Vec<Endpoint>,
    pump: JoinHandle<pump::PumpReport>,
    stop_accepting: Trigger,
    acceptor: JoinHandle<()>,
    shards: Vec<JoinHandle<io::Result<ShardReport>>>,
}

pub fn start<P: Protocol>(
    source: impl Source<Meta = Meta<P>>,
    shutdown: ShutdownSignal,
    config: ServeConfig<P>,
) -> io::Result<Server> {
    if config.shards == 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, NO_SHARDS));
    }
    let shards = config.shards;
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
        scrapes.spawn(Some(open.clone()))?;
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
    pub fn endpoints(&self) -> &[Endpoint] {
        &self.endpoints
    }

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
