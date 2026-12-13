use {
    crate::{account::AccountMeta, routes::Routes, subscription::Subscription},
    hydrant::{
        journal::{EventRef, JournalConfig, Observer, Opened, Port, open},
        pump::{Pump, PumpReport, Source},
        shard::{Close, Pulled, SessionHandle, Shard, ShardReport, Sink},
        shutdown::ShutdownSignal,
    },
    std::{
        future::Future,
        io,
        pin::Pin,
        task::{Context, Poll},
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
    tokio::{runtime::Builder, task::LocalSet},
};

/// The journal and the number of shards of an in-process pipeline. Public only for the workspace's benches.
pub struct PipelineConfig {
    /// The journal to open. Its ports are set to one per shard and one spare.
    pub journal: JournalConfig,
    /// The number of shard threads, 1 by default.
    pub shards: usize,
}

impl Default for PipelineConfig {
    fn default() -> Self {
        Self {
            journal: JournalConfig::default(),
            shards: 1,
        }
    }
}

pub struct PipelineReport<T> {
    pub observer: Observer<AccountMeta>,
    pub audit: Port<AccountMeta>,
    pub pump: PumpReport,
    pub shards: Vec<ShardReport>,
    pub closed: Vec<Close>,
    pub received: Vec<Vec<T>>,
    pub elapsed: Duration,
}

type Project<T> = fn(EventRef<'_, AccountMeta>) -> T;

struct Collector<'a, T> {
    project: Project<T>,
    out: &'a mut Vec<T>,
}

impl<T> Sink<Routes> for Collector<'_, T> {
    fn is_full(&self) -> bool {
        false
    }

    fn record(&mut self, _: &Subscription, event: EventRef<'_, AccountMeta>, _: u64) {
        self.out.push((self.project)(event));
    }
}

struct Collect<T> {
    handle: SessionHandle<Routes>,
    project: Project<T>,
    received: Vec<T>,
}

impl<T> Unpin for Collect<T> {}

impl<T> Future for Collect<T> {
    type Output = (Vec<T>, Close);

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        let mut sink = Collector {
            project: this.project,
            out: &mut this.received,
        };
        match this.handle.pull(cx, &mut sink) {
            Pulled::Closed(close) => Poll::Ready((std::mem::take(&mut this.received), close)),
            Pulled::Full | Pulled::Idle | Pulled::Yielded => Poll::Pending,
        }
    }
}

type Collected<T> = (ShardReport, Vec<T>, Close);

/// Runs `source` through a pump, a journal and shard threads in this process until the source ends, and returns what each shard's one session received, mapped by `project`. Public only for the workspace's benches.
///
/// Each session subscribes to everything. It blocks until the pump and every shard have finished.
///
/// # Panics
///
/// If the pump thread or a shard thread panicked: the panic is passed on.
pub fn run<T: Send + 'static>(
    source: impl Source<Meta = AccountMeta>,
    config: PipelineConfig,
    project: Project<T>,
) -> io::Result<PipelineReport<T>> {
    let Opened {
        writer,
        mut ports,
        observer,
        ..
    } = open(config.journal.with_ports(config.shards + 1)).map_err(io::Error::other)?;
    let audit = ports.pop().expect("a spare port");
    let pump = Pump::new(source, writer, ShutdownSignal::process()).map_err(io::Error::other)?;

    let started = Instant::now();
    let shard_threads = ports
        .into_iter()
        .enumerate()
        .map(|(index, port)| spawn_shard(index, port, project))
        .collect::<io::Result<Vec<_>>>()?;
    let pump = pump.spawn(None)?.join().expect("pump thread panicked");
    let collected: Vec<Collected<T>> = shard_threads
        .into_iter()
        .map(|thread| thread.join().expect("shard thread panicked"))
        .collect();
    let elapsed = started.elapsed();
    let mut report = PipelineReport {
        observer,
        audit,
        pump,
        shards: Vec::new(),
        closed: Vec::new(),
        received: Vec::new(),
        elapsed,
    };
    for (shard, received, close) in collected {
        report.shards.push(shard);
        report.received.push(received);
        report.closed.push(close);
    }
    Ok(report)
}

fn spawn_shard<T: Send + 'static>(
    index: usize,
    port: Port<AccountMeta>,
    project: Project<T>,
) -> io::Result<JoinHandle<Collected<T>>> {
    let runtime = Builder::new_current_thread().build()?;
    thread::Builder::new()
        .name(format!("hydrant-shard-{index}"))
        .spawn(move || {
            LocalSet::new().block_on(&runtime, async move {
                let (shard, opener) = Shard::new(port, Routes::default());
                let handle = opener
                    .open(Subscription::everything(), None)
                    .expect("a live session");
                let collecting = tokio::task::spawn_local(Collect {
                    handle,
                    project,
                    received: Vec::new(),
                });
                let report = shard.await;
                let (received, close) = collecting.await.expect("collector task");
                (report, received, close)
            })
        })
}
