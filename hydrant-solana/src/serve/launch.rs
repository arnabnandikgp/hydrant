use {
    super::{
        Realtime, ServeConfig, ServeReport, Server,
        export::{Export, Exported},
        start, start_ring,
    },
    crate::{
        account::AccountMeta,
        capture_source::CaptureSource,
        rejecting::{self, Rejection},
    },
    hydrant::{
        pump::{Source, SourceState},
        ring::RingDirs,
        shutdown::{ShutdownSignal, Signals},
    },
    std::{
        fmt, io,
        num::NonZeroUsize,
        path::{Path, PathBuf},
        time::Duration,
    },
};

/// The daemon's origin, its settings and the RDMA export it runs beside them, if any.
pub struct Launch {
    pub origin: Origin,
    pub config: ServeConfig,
    pub export: Option<Export>,
}

/// What a daemon that stopped cleanly reports: the server's counts, and the exporter's when it exported over RDMA.
pub struct Stopped {
    /// What the pump and the shards counted.
    pub serve: ServeReport,
    /// What the RDMA exporter counted, when the daemon ran one.
    pub exported: Option<Exported>,
}

impl Launch {
    /// Takes SIGINT and SIGTERM on a thread of its own, then serves until a stop, the end of a capture or an error, beside the RDMA exporter when there is one.
    pub fn run(self) -> io::Result<Stopped> {
        let process = Signals::spawn()?.signal();
        let Self {
            origin,
            config,
            export,
        } = self;
        match export {
            None => Ok(Stopped {
                serve: origin.run(config, process)?,
                exported: None,
            }),
            Some(export) => {
                let (serve, exported) =
                    export.alongside(&process, config, |shutdown, config| {
                        origin.run(config, shutdown)
                    })?;
                Ok(Stopped {
                    serve,
                    exported: Some(exported),
                })
            }
        }
    }
}

impl fmt::Display for Stopped {
    /// The server's report, and on a line of its own the exporter's, each as its `Debug` text.
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "{:?}", self.serve)?;
        match &self.exported {
            Some(exported) => write!(out, "\nrdma: {exported:?}"),
            None => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum Pace {
    Max,
    Realtime,
}

pub enum Origin {
    Capture {
        path: PathBuf,
        pace: Pace,
        serving: Serving,
    },
    Ring {
        dirs: RingDirs,
        serving: Serving,
        /// For how long the pump polls the ring after the last update before it sleeps on it, when the reader's own 12 µs are not wanted.
        spin: Option<Duration>,
        /// Maximum live cells per reservation, or the original scalar reader.
        batch: Option<NonZeroUsize>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Serving {
    Grpc,
    RingOnly,
}

impl Origin {
    pub fn run(self, config: ServeConfig, shutdown: ShutdownSignal) -> io::Result<ServeReport> {
        match self {
            Self::Capture {
                path,
                pace,
                serving,
            } => {
                let source = CaptureSource::open(&path)?;
                match pace {
                    Pace::Max => serving.serve(source, shutdown, config),
                    Pace::Realtime => serving.serve(Realtime::new(source), shutdown, config),
                }
            }
            Self::Ring {
                dirs,
                serving,
                spin,
                batch,
            } => {
                let report = serve_ring(dirs, serving, spin, batch, shutdown.clone(), config)?;
                stopped(report, &shutdown)
            }
        }
    }
}

impl Serving {
    fn serve(
        self,
        source: impl Source<Meta = AccountMeta>,
        shutdown: ShutdownSignal,
        config: ServeConfig,
    ) -> io::Result<ServeReport> {
        match self {
            Self::Grpc => served(start(source, shutdown, config)?),
            Self::RingOnly => start_ring(source, shutdown, config)?.join(),
        }
    }
}

fn serve_ring(
    dirs: RingDirs,
    serving: Serving,
    spin: Option<Duration>,
    batch: Option<NonZeroUsize>,
    shutdown: ShutdownSignal,
    config: ServeConfig,
) -> io::Result<ServeReport> {
    if !cfg!(target_os = "linux") {
        eprintln!("warning: the event system is a no-op off Linux; nothing reaches a reader");
    }
    let events = dirs.events().to_owned();
    match config.limits.rejected_owners.listed() {
        None => {
            let source = rejecting::live(dirs, spin, batch).map_err(io::Error::other)?;
            serving.serve(announced(source, &events), shutdown, config)
        }
        Some(owners) => {
            let rejected = config.discarded.clone();
            let rejection = Rejection { owners, rejected };
            let source = rejecting::live_rejecting(dirs, rejection, spin, batch)
                .map_err(io::Error::other)?;
            serving.serve(announced(source, &events), shutdown, config)
        }
    }
}

/// `source`, after saying on standard error that the daemon waits for the stream when the validator has not published it yet, so that a daemon started first is not silent.
fn announced<S: Source>(source: S, events: &Path) -> S {
    if source.state() == SourceState::Absent {
        eprintln!(
            "waiting for the validator to create the account stream in {}",
            events.display()
        );
    }
    source
}

fn served(server: Server) -> io::Result<ServeReport> {
    for endpoint in server.endpoints() {
        println!("listening on {endpoint}");
    }
    server.join()
}

fn stopped(report: ServeReport, shutdown: &ShutdownSignal) -> io::Result<ServeReport> {
    if shutdown.requested() {
        return Ok(report);
    }
    Err(io::Error::other(
        "the ring can no longer be read, every stream was closed",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report() -> ServeReport {
        ServeReport::new(Default::default(), Vec::new())
    }

    #[test]
    fn a_ring_that_ends_without_a_stop_request_is_an_error() {
        let (shutdown, stop) = ShutdownSignal::manual();
        assert!(stopped(report(), &shutdown).is_err());
        stop.request();
        assert!(stopped(report(), &shutdown).is_ok());
    }
}
