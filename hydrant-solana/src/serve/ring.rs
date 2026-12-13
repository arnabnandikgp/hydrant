use {
    super::{ServeConfig, ServeReport},
    crate::{account::AccountMeta, grpc::Yellowstone},
    hydrant::{
        journal::{Opened, open},
        pump::{Pump, PumpReport, Source},
        shutdown::ShutdownSignal,
    },
    hydrant_grpc::{
        metrics::{ScrapeAddress, Stats},
        protocol::Protocol,
        serve::closing_scrapes_first,
    },
    std::{io, thread::JoinHandle},
};

pub struct RingServer {
    pump: JoinHandle<PumpReport>,
}

/// Serves the journal alone: a pump reads `source` into it, and the metrics endpoint, when the config names one, answers with the journal series.
///
/// The metrics address is bound before the journal opens, so an address in use refuses the start before the links of a shared journal are replaced. On a stop the endpoint closes before the pump drops `source`, so a successor that takes the source's reader lock can bind the same address.
pub fn start_ring(
    source: impl Source<Meta = AccountMeta>,
    shutdown: ShutdownSignal,
    config: ServeConfig,
) -> io::Result<RingServer> {
    let metrics = config.metrics.map(ScrapeAddress::bind).transpose()?;
    let Opened {
        writer, observer, ..
    } = open(config.journal.clone().with_ports(0)).map_err(io::Error::other)?;
    let scrapes = metrics.map(|address| {
        let rejected = config.discarded.clone();
        let stats = Stats::journal_only(observer, rejected, Yellowstone::VOCABULARY)
            .with_extra(config.extra_series.clone());
        address.serving(stats, shutdown.clone())
    });
    let source = closing_scrapes_first(source, scrapes, shutdown.clone())?;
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
        hydrant::{
            journal::Writer,
            pump::{Polled, SourceState, SourceStats},
        },
        std::{
            net::{SocketAddr, TcpListener},
            sync::{Arc, Mutex},
            thread,
            time::Duration,
        },
    };

    const NAP: Duration = Duration::from_millis(1);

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

    /// A source that never ends by itself, as a ring does, and that tries the metrics address when the pump drops it, where a ring releases its reader lock.
    struct Probing {
        metrics: SocketAddr,
        freed: Arc<Mutex<Option<bool>>>,
    }

    impl Source for Probing {
        type Meta = AccountMeta;
        const LARGEST_DRAFT: usize = 1 << 10;

        fn poll(&mut self, _: &mut Writer<AccountMeta>) -> Polled {
            Polled::Empty
        }

        fn idle(&mut self) {
            thread::sleep(NAP);
        }

        fn state(&self) -> SourceState {
            SourceState::Live
        }

        fn stats(&self) -> SourceStats {
            SourceStats::default()
        }
    }

    impl Drop for Probing {
        fn drop(&mut self) {
            let free = TcpListener::bind(self.metrics).is_ok();
            *self.freed.lock().unwrap() = Some(free);
        }
    }

    #[test]
    fn on_a_stop_the_metrics_address_is_free_before_the_source_and_its_lock_are_dropped() {
        let (shutdown, stop) = ShutdownSignal::manual();
        let metrics = free_address();
        let freed = Arc::new(Mutex::new(None));
        let source = Probing {
            metrics,
            freed: freed.clone(),
        };
        let config = crate::serve::defaults().with_metrics(Some(metrics));

        let server = start_ring(source, shutdown, config).unwrap();
        assert!(scrape(metrics).contains("hydrant_events_total"));
        stop.request();
        server.join().unwrap();

        assert_eq!(*freed.lock().unwrap(), Some(true));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_metrics_address_in_use_refuses_the_start_and_leaves_the_shared_journal_another_daemon_serves()
     {
        use {
            crate::{account::SCHEMA, testing::TempPath},
            hydrant::journal::open,
            std::{fs, mem::take},
        };
        let dir = TempPath::new("ring-metrics-taken");
        let mut config = crate::serve::defaults();
        config.journal.budget = 1 << 30;
        config.journal = take(&mut config.journal).shared_at(&*dir, SCHEMA).unwrap();
        let serving = open::<AccountMeta>(config.journal.clone()).unwrap();
        let links = || ["journal", "bell"].map(|link| fs::read_link(dir.join(link)).ok());
        let published = links();
        let taken = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let (shutdown, _stop) = ShutdownSignal::manual();
        let config = config.with_metrics(Some(taken.local_addr().unwrap()));

        let refused = start_ring(CaptureSource::open(&capture()).unwrap(), shutdown, config);

        assert!(refused.is_err());
        assert!(published.iter().all(Option::is_some));
        assert_eq!(links(), published);
        drop(serving);
    }
}
