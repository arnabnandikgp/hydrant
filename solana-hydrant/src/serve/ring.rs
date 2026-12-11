use {
    super::{ServeConfig, ServeReport},
    crate::{account::AccountMeta, grpc::Yellowstone},
    grpc_hydrant::{
        metrics::{Scrapes, Stats},
        protocol::Protocol,
    },
    hydrant::{
        journal::{Opened, open},
        pump::{Pump, PumpReport, Source},
        shutdown::ShutdownSignal,
    },
    std::{io, thread::JoinHandle},
};

pub struct RingServer {
    pump: JoinHandle<PumpReport>,
}

pub fn start_ring(
    source: impl Source<Meta = AccountMeta>,
    shutdown: ShutdownSignal,
    config: ServeConfig,
) -> io::Result<RingServer> {
    let Opened {
        writer, observer, ..
    } = open(hydrant::journal::JournalConfig {
        ports: 0,
        ..config.journal.clone()
    })
    .map_err(io::Error::other)?;
    if let Some(address) = config.metrics {
        let rejected = config.discarded.clone();
        let stats = Stats::journal_only(observer, rejected, Yellowstone::VOCABULARY);
        Scrapes::bind(address, stats, shutdown.clone())?.spawn(None)?;
    }
    let pump = Pump::new(source, writer, shutdown)
        .map_err(io::Error::other)?
        .spawn(config.pump_cpu)?;
    Ok(RingServer { pump })
}

impl RingServer {
    pub fn join(self) -> io::Result<ServeReport> {
        let pump = self
            .pump
            .join()
            .map_err(|_| io::Error::other("pump thread panicked"))?;
        Ok(ServeReport {
            pump,
            shards: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            capture_source::CaptureSource,
            tests::support::{capture, free_address, scrape, series},
        },
    };

    #[test]
    fn a_ring_only_daemon_journals_the_capture_without_shards_and_scrapes_only_journal_series() {
        let (shutdown, stop) = ShutdownSignal::manual();
        let metrics = free_address();
        let config = ServeConfig {
            metrics: Some(metrics),
            ..crate::serve::defaults()
        };

        let server = start_ring(CaptureSource::open(&capture()).unwrap(), shutdown, config);
        let report = server.unwrap().join().unwrap();

        assert!(report.shards.is_empty());
        assert!(report.pump.events > 0);
        let text = scrape(metrics);
        assert_eq!(series(&text, "hydrant_events_total"), report.pump.events);
        assert!(!text.contains("hydrant_subscribers_active"));
        assert!(!text.contains("hydrant_open_connections"));
        assert!(!text.contains("hydrant_session_closes_total"));
        stop.request();
    }
}
