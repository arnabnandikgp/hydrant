use {
    super::{ServeConfig, ServeReport},
    crate::{account::AccountMeta, grpc::Yellowstone},
    hydrant::{
        journal::{Opened, open},
        pump::{Pump, PumpReport, Source},
        shutdown::ShutdownSignal,
    },
    hydrant_grpc::{
        metrics::{Scrapes, Stats},
        protocol::Protocol,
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
    } = open(config.journal.clone().with_ports(0)).map_err(io::Error::other)?;
    if let Some(address) = config.metrics {
        let rejected = config.discarded.clone();
        let stats = Stats::journal_only(observer, rejected, Yellowstone::VOCABULARY)
            .with_extra(config.extra_series.clone());
        Scrapes::bind(address, stats, shutdown.clone())?.spawn()?;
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
        Ok(ServeReport::new(pump, Vec::new()))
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
        let config = crate::serve::defaults().with_metrics(Some(metrics));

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
