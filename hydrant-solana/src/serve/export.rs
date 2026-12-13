use {
    super::{ServeConfig, ServeReport},
    hydrant::shutdown::ShutdownSignal,
    std::{io, net::SocketAddr, path::PathBuf},
};

/// How the exporter's serving thread waits when it has nothing to send.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum RdmaPace {
    Spin,
    Park,
}

/// An export of the shared journal over RDMA, as the command line asks for it.
#[derive(Debug, PartialEq, Eq)]
pub struct Export {
    pub addr: SocketAddr,
    pub pace: RdmaPace,
    pub secret_file: Option<PathBuf>,
    pub share: PathBuf,
}

#[cfg(feature = "rdma")]
pub use exporting::Exported;

#[cfg(feature = "rdma")]
mod exporting {
    use {
        super::{Export, RdmaPace, ServeConfig, ServeReport, ShutdownSignal, io},
        crate::account::AccountMeta,
        hydrant_grpc::metrics::Extra,
        hydrant_rdma::{Counters, Exporter, Pace, Secret, Snapshot},
        std::{
            thread,
            time::{Duration, Instant},
        },
    };

    const THREAD: &str = "hydrant-rdma";
    const BIND_PATIENCE: Duration = Duration::from_secs(1);
    const BIND_RETRY: Duration = Duration::from_millis(10);

    /// What the exporter counted, read once it returned.
    pub type Exported = Snapshot;

    type Read = fn(&Snapshot) -> u64;

    #[rustfmt::skip]
    const COUNTERS: [(&str, &str, Read); 6] = [
        ("hydrant_rdma_events_total", "Events staged for RDMA readers: once for all the readers at the head, once more for each reader that started from a slot", |counts| counts.events),
        ("hydrant_rdma_bytes_total", "Bytes posted to the rings of the RDMA readers, framing included, summed over the readers", |counts| counts.bytes),
        ("hydrant_rdma_lapped_total", "Times an RDMA reader fell a whole ring behind", |counts| counts.lapped),
        ("hydrant_rdma_dropped_total", "RDMA readers the exporter cut, not counting those that closed their own connection", |counts| counts.dropped),
        ("hydrant_rdma_busy_total", "RDMA readers refused as busy because every seat was taken", |counts| counts.busy),
        ("hydrant_rdma_contested_total", "RDMA callers refused because another connection was already replacing the reader whose token they showed", |counts| counts.contested),
    ];

    #[rustfmt::skip]
    const GAUGES: [(&str, &str, Read); 5] = [
        ("hydrant_rdma_readers", "RDMA readers being served", |counts| counts.readers),
        ("hydrant_rdma_seats", "Seats taken by RDMA readers that started from a slot", |counts| counts.seats),
        ("hydrant_rdma_replacing", "Seated RDMA readers being replaced by a seek", |counts| counts.replacing),
        ("hydrant_rdma_stagings", "Staging buffers pinned for RDMA readers that started from a slot", |counts| counts.stagings),
        ("hydrant_rdma_staging_bytes", "Bytes those staging buffers pin", |counts| counts.staging_bytes),
    ];

    impl From<RdmaPace> for Pace {
        fn from(pace: RdmaPace) -> Self {
            match pace {
                RdmaPace::Spin => Self::Spinning,
                RdmaPace::Park => Self::Parking,
            }
        }
    }

    impl Export {
        /// Binds the exporter, runs `serve` with a shutdown signal of its own and the exporter's series added to `config`, and serves RDMA readers on a thread meanwhile.
        ///
        /// The signal is requested when `process` is, and when the exporter fails, so the daemon stops either way. Once requested, the exporter closes its listener and serves the readers it has on. Once `serve` returns, having closed the journal, the exporter is asked to finish: it sends every reader the rest of the journal and its end, then returns and is joined.
        pub fn alongside(
            self,
            process: &ShutdownSignal,
            config: ServeConfig,
            serve: impl FnOnce(ShutdownSignal, ServeConfig) -> io::Result<ServeReport>,
        ) -> io::Result<(ServeReport, Exported)> {
            let exporter = self.bind()?;
            println!("rdma: listening on {}", exporter.local_addr()?);
            let (counters, stop) = (exporter.counters(), exporter.stopper());
            let (shutdown, trigger) = ShutdownSignal::manual();
            let relayed = trigger.clone();
            process.on_request(move || relayed.request());
            let closing = stop.clone();
            shutdown.on_request(move || closing.stop_listening());
            let pace = Pace::from(self.pace);
            let exporting = thread::Builder::new()
                .name(THREAD.to_owned())
                .spawn(move || {
                    let exported = exporter.serve(pace);
                    if exported.is_err() {
                        trigger.request();
                    }
                    exported
                })?;
            let mut config = config;
            config.extra_series.extend(series(&counters));
            let served = serve(shutdown, config);
            stop.finish();
            let exported = exporting
                .join()
                .unwrap_or_else(|_| Err(io::Error::other("the exporter thread panicked")));
            let report = served?;
            exported.map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("the RDMA export on {} failed: {error}", self.addr),
                )
            })?;
            Ok((report, counters.snapshot()))
        }

        /// The exporter, bound to the address. An address in use is tried again for a second, the time a predecessor that was asked to stop takes to close it, with room to spare.
        fn bind(&self) -> io::Result<Exporter<AccountMeta>> {
            let secret = self.secret()?;
            let began = Instant::now();
            loop {
                let mut binding = Exporter::<AccountMeta>::binding(&self.share);
                if let Some(secret) = &secret {
                    binding = binding.secret(secret);
                }
                match binding.bind(self.addr) {
                    Err(error)
                        if error.kind() == io::ErrorKind::AddrInUse
                            && began.elapsed() < BIND_PATIENCE =>
                    {
                        thread::sleep(BIND_RETRY);
                    }
                    bound => return bound,
                }
            }
        }

        fn secret(&self) -> io::Result<Option<Secret>> {
            let Some(file) = &self.secret_file else {
                return Ok(None);
            };
            Secret::from_file(file).map(Some).map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("cannot read --rdma-secret-file {}: {error}", file.display()),
                )
            })
        }
    }

    fn series(counters: &Counters) -> Vec<Extra> {
        let counted = COUNTERS.into_iter().map(|(name, help, read)| {
            let counters = counters.clone();
            Extra::counter(name, help, move || read(&counters.snapshot()))
        });
        let gauged = GAUGES.into_iter().map(|(name, help, read)| {
            let counters = counters.clone();
            Extra::gauge(name, help, move || read(&counters.snapshot()))
        });
        counted.chain(gauged).collect()
    }

    #[cfg(all(test, target_os = "linux"))]
    mod tests {
        use {
            super::*,
            crate::testing::TempPath,
            std::{
                fs,
                net::{SocketAddr, TcpListener},
                path::PathBuf,
            },
        };

        fn export(addr: SocketAddr, secret_file: Option<PathBuf>) -> Export {
            Export {
                addr,
                pace: RdmaPace::Park,
                secret_file,
                share: PathBuf::from("unused"),
            }
        }

        #[test]
        fn an_address_still_taken_after_a_second_is_refused_with_its_name() {
            let taken = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = taken.local_addr().unwrap();

            let began = Instant::now();
            let refused = export(addr, None).bind().err().unwrap();

            assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);
            assert!(refused.to_string().contains(&addr.to_string()), "{refused}");
            assert!(began.elapsed() >= BIND_PATIENCE);
        }

        #[test]
        fn an_address_freed_within_the_second_is_bound() {
            let taken = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = taken.local_addr().unwrap();

            let freeing = thread::spawn(move || {
                thread::sleep(BIND_PATIENCE / 4);
                drop(taken);
            });
            let bound = export(addr, None).bind();
            freeing.join().unwrap();

            assert_eq!(bound.unwrap().local_addr().unwrap(), addr);
        }

        #[test]
        fn a_secret_file_that_cannot_be_read_is_refused_with_its_path() {
            let missing = TempPath::new("no-secret");
            let malformed = TempPath::new("short-secret");
            fs::write(&malformed, b"abc").unwrap();

            let absent = export("127.0.0.1:0".parse().unwrap(), Some(missing.to_path_buf())).bind();
            let short = export(
                "127.0.0.1:0".parse().unwrap(),
                Some(malformed.to_path_buf()),
            )
            .bind();

            let absent = absent.err().unwrap();
            let short = short.err().unwrap();
            assert_eq!(absent.kind(), io::ErrorKind::NotFound);
            assert!(absent.to_string().contains(&missing.display().to_string()));
            assert_eq!(short.kind(), io::ErrorKind::InvalidData);
            assert!(short.to_string().contains("--rdma-secret-file"));
        }

        #[test]
        fn every_count_of_the_exporter_is_a_series_named_once() {
            let series = series(&Counters::default());
            let mut names: Vec<String> = series.iter().map(|extra| format!("{extra:?}")).collect();
            names.sort();
            names.dedup();

            assert_eq!(names.len(), COUNTERS.len() + GAUGES.len());
            assert_eq!(
                format!("{:?}", Snapshot::default()).matches(':').count(),
                COUNTERS.len() + GAUGES.len()
            );
        }
    }
}

/// What the exporter counted. Without the `rdma` feature nothing is ever exported, so there is no such value.
#[cfg(not(feature = "rdma"))]
#[derive(Debug)]
pub enum Exported {}

#[cfg(not(feature = "rdma"))]
impl Export {
    /// Fails: the daemon was built without the `rdma` feature. `Args::from_argv` refuses `--rdma-listen` in such a build, so this is not reached.
    pub fn alongside(
        self,
        _process: &ShutdownSignal,
        _config: ServeConfig,
        _serve: impl FnOnce(ShutdownSignal, ServeConfig) -> io::Result<ServeReport>,
    ) -> io::Result<(ServeReport, Exported)> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("cannot export on {}: {NOT_BUILT}", self.addr),
        ))
    }
}

/// Why a daemon built without the `rdma` feature cannot export.
pub const NOT_BUILT: &str = "this daemon was built without RDMA support; build it with `--features rdma` (cargo build --release -p hydrant-solana --features rdma)";
