use {
    super::{Realtime, ServeConfig, ServeReport, Server, start, start_ring},
    crate::{
        account::AccountMeta,
        account_event::AccountUpdate,
        capture_source::CaptureSource,
        rejecting::{self, Rejection},
    },
    hydrant::{
        pump::Source,
        ring::RingDirs,
        shutdown::{ShutdownSignal, Signals},
    },
    std::{io, path::PathBuf},
};

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum Pace {
    Max,
    Realtime,
}

pub enum Origin {
    Capture { path: PathBuf, pace: Pace },
    Ring { dirs: RingDirs, serving: Serving },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Serving {
    Grpc,
    RingOnly,
}

impl Origin {
    pub fn run(self, config: ServeConfig) -> io::Result<ServeReport> {
        let shutdown = Signals::spawn()?.signal();
        match self {
            Self::Capture { path, pace } => {
                let source = CaptureSource::open(&path)?;
                served(match pace {
                    Pace::Max => start(source, shutdown, config)?,
                    Pace::Realtime => start(Realtime::new(source), shutdown, config)?,
                })
            }
            Self::Ring { dirs, serving } => {
                let report = serve_ring(dirs, serving, shutdown.clone(), config)?;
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
    shutdown: ShutdownSignal,
    config: ServeConfig,
) -> io::Result<ServeReport> {
    if !cfg!(target_os = "linux") {
        eprintln!("warning: the event system is a no-op off Linux; nothing reaches a reader");
    }
    match config.limits.rejected_owners.listed() {
        None => {
            let source = hydrant::ring::live::<AccountUpdate>(dirs).map_err(io::Error::other)?;
            serving.serve(source, shutdown, config)
        }
        Some(owners) => {
            let rejected = config.discarded.clone();
            let rejection = Rejection { owners, rejected };
            let source = rejecting::live_rejecting(dirs, rejection).map_err(io::Error::other)?;
            serving.serve(source, shutdown, config)
        }
    }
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
        ServeReport {
            pump: Default::default(),
            shards: Vec::new(),
        }
    }

    #[test]
    fn a_ring_that_ends_without_a_stop_request_is_an_error() {
        let (shutdown, stop) = ShutdownSignal::manual();
        assert!(stopped(report(), &shutdown).is_err());
        stop.request();
        assert!(stopped(report(), &shutdown).is_ok());
    }
}
