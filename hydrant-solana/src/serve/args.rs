use {
    super::{
        Endpoint, SERVED_JOURNAL_BYTES, ServeConfig,
        export::{Export, RdmaPace},
        launch::{Launch, Origin, Pace, Serving, Stopped},
    },
    crate::{
        account::SCHEMA,
        request::{MatchAll, Rejected},
    },
    clap::{ArgGroup, CommandFactory, Parser, ValueEnum, error::ErrorKind},
    hydrant::ring::RingDirs,
    hydrant_grpc::quota::Enforcement,
    solana_pubkey::Pubkey,
    std::{
        ffi::OsString,
        io,
        mem::take,
        net::SocketAddr,
        num::{NonZeroU32, NonZeroUsize},
        path::{Path, PathBuf},
        time::Duration,
    },
    tonic::metadata::AsciiMetadataValue,
};

const USAGE: &str = "\
hydrant-solana [--ledger <dir>] [flags]
       hydrant-solana --events-dir <dir> [flags]
       hydrant-solana --capture <file> [--pace realtime|max] [--wait-for <n>] [flags]";
const KIB_BITS: u32 = 10;
const CAPTURE_WAIT_FOR: usize = 1;
/// The directory under the ledger where Agave writes its event ring.
const LEDGER_EVENTS: &str = "events";
/// The ledger read when no origin is given, the one `agave-validator --ledger` defaults to.
const DEFAULT_LEDGER: &str = "ledger";

#[derive(Debug, Parser)]
#[command(name = "hydrant-solana", override_usage = USAGE)]
#[command(group = ArgGroup::new("origin").args(["ledger", "events_dir", "capture"]))]
// clap takes a doc comment on the struct as the text `--help` opens with, and reads only literal doc strings: this one is built by a macro, so the help stays as it was
#[doc = concat!("The daemon's command line, parsed. Public only for the workspace's benches.")]
pub struct Args {
    /// the validator's ledger directory: read the event ring in its events subdirectory, default ledger, as agave-validator
    #[arg(long, value_name = "dir")]
    ledger: Option<PathBuf>,
    /// directory of the validator's event ring, for a ring outside the ledger
    #[arg(long, value_name = "dir")]
    events_dir: Option<PathBuf>,
    /// serve a recorded capture instead of the ring
    #[arg(long, value_name = "file")]
    capture: Option<PathBuf>,
    /// replay the capture as recorded or as fast as possible, default max
    #[arg(long, value_enum, conflicts_with_all = ["ledger", "events_dir"])]
    pace: Option<Pace>,
    /// subscribers to wait for before replaying the capture, default 1
    #[arg(long, value_name = "n", conflicts_with_all = ["ledger", "events_dir"])]
    wait_for: Option<usize>,
    /// serve gRPC on addr, repeatable
    #[arg(long, value_name = "addr", value_parser = endpoint)]
    grpc: Vec<Endpoint>,
    /// share the journal with same-box followers (Linux only)
    #[arg(long, value_name = "dir")]
    shared_ring: Option<PathBuf>,
    /// journal memory budget in bytes
    #[arg(long, value_name = "n", default_value_t = SERVED_JOURNAL_BYTES)]
    journal_bytes: usize,
    /// serve Prometheus metrics on addr
    #[arg(long, value_name = "addr")]
    metrics: Option<SocketAddr>,
    /// pin the pump thread to a cpu
    #[arg(long, value_name = "cpu")]
    pin_pump: Option<usize>,
    /// microseconds the pump polls the live ring after the last update before it sleeps, default 12
    #[arg(long, value_name = "us", conflicts_with = "capture")]
    pump_spin_us: Option<u64>,
    /// read up to 1–32 available cells from one live lane at once, default single-message reads
    #[arg(long, value_name = "cells", value_parser = parse_batch_limit, allow_negative_numbers = true, conflicts_with = "capture")]
    pump_batch_size: Option<NonZeroUsize>,
    /// refuse requests naming these owners, and from a live ring drop their updates
    #[arg(long, value_name = "key,..", value_delimiter = ',')]
    reject_owners: Option<Vec<Pubkey>>,
    /// export the shared journal over RDMA to readers calling addr, with --shared-ring (Linux)
    #[arg(long, value_name = "addr")]
    rdma: Option<SocketAddr>,
    /// spin for the lowest RDMA latency or park when idle to give the core up, default park
    #[arg(long, value_enum, requires = "rdma")]
    rdma_pace: Option<RdmaPace>,
    /// file of the secret every RDMA reader must prove: 64 hex characters or 32 bytes
    #[arg(long, value_name = "file", requires = "rdma")]
    rdma_secret_file: Option<PathBuf>,
    #[command(flatten)]
    grpc_options: GrpcOptions,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Limit {
    Log,
    Enforce,
}

impl From<Limit> for Enforcement {
    fn from(limit: Limit) -> Self {
        match limit {
            Limit::Log => Self::Log,
            Limit::Enforce => Self::Refuse,
        }
    }
}

#[derive(Debug, clap::Args)]
struct GrpcOptions {
    /// pin one shard per cpu, which also sets the shard count
    #[arg(long, value_name = "cpu,..", value_delimiter = ',')]
    pin_shards: Option<Vec<usize>>,
    /// most filters in one request
    #[arg(long, value_name = "n")]
    max_filters: Option<usize>,
    /// most data slices in one request
    #[arg(long, value_name = "n")]
    max_data_slices: Option<usize>,
    /// largest request in KiB
    #[arg(long, value_name = "n")]
    max_request_kib: Option<usize>,
    /// most bytes of one cuckoo filter
    #[arg(long, value_name = "n")]
    max_cuckoo_bytes: Option<usize>,
    /// most account keys in one filter
    #[arg(long, value_name = "n")]
    max_account_keys: Option<usize>,
    /// most owner keys in one filter
    #[arg(long, value_name = "n")]
    max_owner_keys: Option<usize>,
    /// whether a request may match every account
    #[arg(long, value_enum)]
    match_all: Option<MatchAll>,
    /// refuse requests naming these accounts
    #[arg(long, value_name = "key,..", value_delimiter = ',')]
    reject_accounts: Option<Vec<Pubkey>>,
    /// subscriptions of one subscriber before --subscription-limit applies, above zero, default 1000
    #[arg(long, value_name = "n")]
    max_subscriptions: Option<NonZeroUsize>,
    /// above --max-subscriptions: log and serve, or refuse, default log
    #[arg(long, value_enum)]
    subscription_limit: Option<Limit>,
    /// most connections from one IP address
    #[arg(long, value_name = "n")]
    max_ip_connections: Option<usize>,
    /// most open streams on one connection, default 128
    #[arg(long, value_name = "n")]
    max_streams: Option<NonZeroU32>,
    /// key subscribers by the x-subscription-id header instead of the peer IP
    #[arg(long)]
    trust_subscription_id: bool,
    /// require this x-token from gRPC clients
    #[arg(long, value_name = "token")]
    x_token: Option<AsciiMetadataValue>,
    /// TLS certificate chain, with --tls-key
    #[arg(long, value_name = "file", requires = "tls_key")]
    tls_cert: Option<PathBuf>,
    /// TLS private key, with --tls-cert
    #[arg(long, value_name = "file", requires = "tls_cert")]
    tls_key: Option<PathBuf>,
}

impl GrpcOptions {
    fn given(&self) -> [(&'static str, bool); 17] {
        [
            ("--pin-shards", self.pin_shards.is_some()),
            ("--max-filters", self.max_filters.is_some()),
            ("--max-data-slices", self.max_data_slices.is_some()),
            ("--max-request-kib", self.max_request_kib.is_some()),
            ("--max-cuckoo-bytes", self.max_cuckoo_bytes.is_some()),
            ("--max-account-keys", self.max_account_keys.is_some()),
            ("--max-owner-keys", self.max_owner_keys.is_some()),
            ("--match-all", self.match_all.is_some()),
            ("--reject-accounts", self.reject_accounts.is_some()),
            ("--max-subscriptions", self.max_subscriptions.is_some()),
            ("--subscription-limit", self.subscription_limit.is_some()),
            ("--max-ip-connections", self.max_ip_connections.is_some()),
            ("--max-streams", self.max_streams.is_some()),
            ("--trust-subscription-id", self.trust_subscription_id),
            ("--x-token", self.x_token.is_some()),
            ("--tls-cert", self.tls_cert.is_some()),
            ("--tls-key", self.tls_key.is_some()),
        ]
    }

    fn first_given(&self) -> Option<&'static str> {
        self.given()
            .into_iter()
            .find_map(|(flag, given)| given.then_some(flag))
    }

    fn apply(&self, config: &mut ServeConfig) {
        let limits = &mut config.limits;
        set(&mut limits.filters, self.max_filters);
        set(&mut limits.data_slices, self.max_data_slices);
        set(
            &mut limits.message_bytes,
            (self.max_request_kib).map(|kib| kib.saturating_mul(1 << KIB_BITS)),
        );
        set(&mut limits.cuckoo_bytes, self.max_cuckoo_bytes);
        set(&mut limits.account_keys, self.max_account_keys);
        set(&mut limits.owner_keys, self.max_owner_keys);
        set(&mut limits.match_all, self.match_all);
        set(
            &mut limits.rejected_accounts,
            self.reject_accounts.clone().map(Rejected::listing),
        );
        let quotas = &mut config.quotas;
        set(
            &mut quotas.subscriptions,
            self.max_subscriptions.map(NonZeroUsize::get),
        );
        set(
            &mut quotas.enforcement,
            self.subscription_limit.map(Enforcement::from),
        );
        set(&mut quotas.connections_per_ip, self.max_ip_connections);
        quotas.trust_subscription_id = self.trust_subscription_id;
        set(
            &mut config.keepalive.max_streams,
            self.max_streams.map(NonZeroU32::get),
        );
        set(&mut config.shard_cpus, self.pin_shards.clone());
        config.x_token = self.x_token.clone();
        if let (Some(cert), Some(key)) = (&self.tls_cert, &self.tls_key) {
            let tls = config.tls.get_or_insert_default();
            tls.cert = cert.clone();
            tls.key = key.clone();
        }
    }
}

fn set<T>(slot: &mut T, value: Option<T>) {
    if let Some(value) = value {
        *slot = value;
    }
}

fn parse_batch_limit(text: &str) -> Result<NonZeroUsize, &'static str> {
    text.parse::<NonZeroUsize>()
        .ok()
        .filter(|n| n.get() <= crate::account_assembly::AccountReader::MAX_BATCH_CELLS)
        .ok_or("expected a cell count from 1 through 32")
}

fn endpoint(text: &str) -> Result<Endpoint, &'static str> {
    text.parse()
        .map_err(|()| "expected host:port or unix:///path")
}

impl Args {
    /// Parses `argv`, program name first. Fails with clap's error for arguments clap refuses, for a gRPC flag given to a daemon that serves the shared journal only, and for `--rdma` without `--shared-ring` or off Linux.
    pub fn from_argv<I>(argv: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator,
        I::Item: Into<OsString> + Clone,
    {
        let args = Self::try_parse_from(argv)?;
        args.refuse_grpc_options_on_a_ring_only_daemon()?;
        args.refuse_an_export_this_daemon_cannot_run()?;
        Ok(args)
    }

    /// Serves as the arguments say and blocks until the daemon stops, as `run` at the crate root does without printing the report.
    pub fn run(self) -> io::Result<Stopped> {
        self.launch().run()
    }

    /// Refuses a ledger that is not there, or an events directory whose parent is not, before anything is bound or opened: the daemon would otherwise wait for a stream that can never appear. An events directory that is missing is waited for, since the validator wipes and creates it again at start.
    ///
    /// # Errors
    ///
    /// The refusal, naming the path, with clap's status for a refused command line.
    pub fn refuse_a_ledger_that_is_not_there(&self) -> Result<(), clap::Error> {
        if self.capture.is_some() {
            return Ok(());
        }
        if let Some(events) = &self.events_dir {
            let parent = match events.parent() {
                Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
                Some(parent) => parent,
                None => return Ok(()),
            };
            return match parent.is_dir() {
                true => Ok(()),
                false => Err(missing(format!(
                    "no directory at {}, in which --events-dir {} would be: give --events-dir the validator's events directory",
                    parent.display(),
                    events.display()
                ))),
            };
        }
        match &self.ledger {
            Some(ledger) if !ledger.is_dir() => Err(missing(format!(
                "no ledger at {}: give --ledger the directory agave-validator was given as --ledger",
                ledger.display()
            ))),
            None if !Path::new(DEFAULT_LEDGER).is_dir() => Err(missing(format!(
                "no ledger at {DEFAULT_LEDGER}, the default: pass --ledger the directory agave-validator was given as --ledger"
            ))),
            _ => Ok(()),
        }
    }

    fn launch(self) -> Launch {
        let serving = self.serving();
        let mut config = self.config();
        let export = self.export();
        let origin = match (self.capture, self.events_dir) {
            (Some(path), _) => {
                config.wait_for = self.wait_for.unwrap_or(CAPTURE_WAIT_FOR);
                Origin::Capture {
                    path,
                    pace: self.pace.unwrap_or(Pace::Max),
                    serving,
                }
            }
            (None, events_dir) => {
                let ledger = || self.ledger.unwrap_or_else(|| DEFAULT_LEDGER.into());
                let events_dir = events_dir.unwrap_or_else(|| ledger().join(LEDGER_EVENTS));
                Origin::Ring {
                    dirs: RingDirs::from(events_dir),
                    serving,
                    spin: self.pump_spin_us.map(Duration::from_micros),
                    batch: self.pump_batch_size,
                }
            }
        };
        Launch {
            origin,
            config,
            export,
        }
    }

    fn export(&self) -> Option<Export> {
        let (addr, share) = self.rdma.zip(self.shared_ring.clone())?;
        Some(Export {
            addr,
            pace: self.rdma_pace.unwrap_or(RdmaPace::Park),
            secret_file: self.rdma_secret_file.clone(),
            share,
        })
    }

    fn config(&self) -> ServeConfig {
        let mut config = crate::serve::defaults();
        config.journal.budget = self.journal_bytes;
        if let Some(dir) = &self.shared_ring {
            config.journal = take(&mut config.journal)
                .shared_at(dir, SCHEMA)
                .expect("the account ring is shareable");
        }
        config.metrics = self.metrics;
        config.pump_cpu = self.pin_pump;
        if !self.grpc.is_empty() {
            config.listen = self.grpc.clone();
        }
        if let Some(owners) = &self.reject_owners {
            config.limits.rejected_owners = Rejected::listing(owners.clone());
        }
        self.grpc_options.apply(&mut config);
        config.fit_shards_to_cpus();
        config
    }

    fn serving(&self) -> Serving {
        match (self.grpc.is_empty(), self.shared_ring.is_some()) {
            (true, true) => Serving::RingOnly,
            _ => Serving::Grpc,
        }
    }

    fn refuse_grpc_options_on_a_ring_only_daemon(&self) -> Result<(), clap::Error> {
        if self.serving() != Serving::RingOnly {
            return Ok(());
        }
        match self
            .grpc_options
            .first_given()
            .or_else(|| self.capture_grpc_option())
        {
            Some(flag) => Err(refusal(format!(
                "{flag} is a gRPC option but only the shared ring is enabled; add --grpc <addr> to serve gRPC as well"
            ))),
            None => Ok(()),
        }
    }

    /// The first flag given that, with `--capture`, acts on gRPC subscribers alone: the replay waits for them, and the owners are refused in their requests only.
    fn capture_grpc_option(&self) -> Option<&'static str> {
        let capture = self.capture.is_some();
        [
            ("--wait-for", self.wait_for.is_some()),
            ("--reject-owners", capture && self.reject_owners.is_some()),
        ]
        .into_iter()
        .find_map(|(flag, given)| given.then_some(flag))
    }

    fn refuse_an_export_this_daemon_cannot_run(&self) -> Result<(), clap::Error> {
        if self.rdma.is_none() {
            return Ok(());
        }
        if self.shared_ring.is_none() {
            return Err(Args::command().error(
                ErrorKind::MissingRequiredArgument,
                "--rdma exports the journal the daemon shares; add --shared-ring <dir>",
            ));
        }
        if !cfg!(target_os = "linux") {
            return Err(refusal(
                "--rdma needs Linux, where RDMA runs over libibverbs".to_owned(),
            ));
        }
        Ok(())
    }
}

fn refusal(message: String) -> clap::Error {
    Args::command().error(ErrorKind::ArgumentConflict, message)
}

fn missing(message: String) -> clap::Error {
    Args::command().error(ErrorKind::ValueValidation, message)
}

#[cfg(test)]
mod tests {
    use {super::*, hydrant::journal::Share};

    const BIN: &str = "hydrant-solana";

    fn argv<'a>(args: &[&'a str]) -> Vec<&'a str> {
        [&[BIN], args].concat()
    }

    fn parsed(args: &[&str]) -> Launch {
        Args::from_argv(argv(args))
            .expect("valid arguments")
            .launch()
    }

    fn refusal_text(args: &[&str]) -> String {
        Args::from_argv(argv(args)).unwrap_err().to_string()
    }

    impl Launch {
        fn serving(&self) -> Serving {
            match self.origin {
                Origin::Ring { serving, .. } | Origin::Capture { serving, .. } => serving,
            }
        }
    }

    #[test]
    fn the_journal_budget_is_an_argument_and_defaults_to_the_documented_size() {
        let default = parsed(&["--events-dir", "e"]);
        let sized = parsed(&["--events-dir", "e", "--journal-bytes", "123456789"]);

        assert_eq!(default.config.journal.budget, 10 << 30);
        assert_eq!(sized.config.journal.budget, 123_456_789);
        assert!(Args::from_argv(argv(&["--events-dir", "e", "--journal-bytes", "1GiB"])).is_err());
    }

    #[test]
    fn the_shared_ring_directory_is_an_argument_and_the_journal_is_private_without_it() {
        let private = parsed(&["--events-dir", "e"]);
        let shared = parsed(&["--events-dir", "e", "--shared-ring", "/run/hydrant"]);

        assert_eq!(private.config.journal.share, None);
        assert_eq!(
            shared.config.journal.share,
            Some(Share::new("/run/hydrant", SCHEMA))
        );
    }

    #[test]
    fn the_filter_policy_flags_fill_the_limits() {
        let key = Pubkey::new_from_array([3; 32]);
        let launch = parsed(&[
            "--events-dir",
            "e",
            "--match-all",
            "forbid",
            "--max-account-keys",
            "5",
            "--max-owner-keys",
            "6",
            "--reject-owners",
            &key.to_string(),
        ]);

        assert_eq!(launch.config.limits.match_all, MatchAll::Forbidden);
        assert_eq!(launch.config.limits.account_keys, 5);
        assert_eq!(launch.config.limits.owner_keys, 6);
        assert!(
            Args::try_parse_from(argv(&["--events-dir", "e", "--reject-accounts", "nope"]))
                .is_err()
        );
        assert!(
            Args::try_parse_from(argv(&["--events-dir", "e", "--match-all", "maybe"])).is_err()
        );
    }

    #[test]
    fn the_request_limits_default_to_finite_sizes_and_a_request_size_past_the_address_space_saturates()
     {
        let default = parsed(&["--events-dir", "e"]);
        let huge = usize::MAX.to_string();
        let sized = parsed(&[
            "--events-dir",
            "e",
            "--max-filters",
            "1000",
            "--max-cuckoo-bytes",
            "4096",
            "--max-request-kib",
            &huge,
        ]);

        assert_eq!(default.config.limits.filters, 128);
        assert_eq!(default.config.limits.cuckoo_bytes, 1 << 20);
        assert_eq!(default.config.limits.message_bytes, 4 << 20);
        assert_eq!(sized.config.limits.filters, 1_000);
        assert_eq!(sized.config.limits.cuckoo_bytes, 4_096);
        assert_eq!(sized.config.limits.message_bytes, usize::MAX);
    }

    #[test]
    fn the_shards_follow_the_pinned_cpus_and_never_fall_below_one() {
        let pinned = parsed(&["--events-dir", "e", "--pin-shards", "4,5,6"]);

        assert_eq!(pinned.config.shards.get(), 3);
        assert!(parsed(&["--events-dir", "e"]).config.shards.get() >= 1);
        assert!(Args::try_parse_from(argv(&["--events-dir", "e", "--shards", "2"])).is_err());
    }

    #[test]
    fn a_capture_is_served_with_its_own_pace_and_gate_and_the_ring_without() {
        let capture = parsed(&["--capture", "c", "--pace", "realtime", "--wait-for", "2"]);
        let gated = parsed(&["--capture", "c"]);

        assert!(matches!(
            capture.origin,
            Origin::Capture {
                pace: Pace::Realtime,
                ..
            }
        ));
        assert_eq!(capture.config.wait_for, 2);
        assert_eq!(gated.config.wait_for, 1);
        assert_eq!(parsed(&["--events-dir", "e"]).config.wait_for, 0);
        assert!(Args::try_parse_from(argv(&["--capture", "c", "--events-dir", "e"])).is_err());
        assert!(Args::try_parse_from(argv(&["--capture", "c", "--pace", "fast"])).is_err());
        assert!(Args::try_parse_from(argv(&["--events-dir", "e", "--pace", "max"])).is_err());
        assert!(Args::try_parse_from(argv(&["--events-dir", "e", "--wait-for", "1"])).is_err());
    }

    #[test]
    fn a_refusal_names_the_flag_it_refuses() {
        assert!(refusal_text(&["--events-dir", "e", "--x", "1"]).contains("--x"));
        assert!(refusal_text(&["--events-dir", "e", "--metrics", "no"]).contains("--metrics"));
        assert!(refusal_text(&["--events-dir"]).contains("--events-dir"));
        assert!(refusal_text(&["--events-dir", "e", "--pace", "max"]).contains("--pace"));
        assert!(refusal_text(&["--capture", "c", "--events-dir", "e"]).contains("--capture"));
    }

    #[test]
    fn grpc_may_repeat_and_names_unix_sockets() {
        let default = parsed(&["--events-dir", "e"]);
        let several = parsed(&[
            "--events-dir",
            "e",
            "--grpc",
            "127.0.0.1:1",
            "--grpc",
            "unix:///tmp/h.sock",
        ]);

        assert_eq!(default.config.listen.len(), 1);
        assert_eq!(
            several.config.listen,
            [
                Endpoint::Tcp(([127, 0, 0, 1], 1).into()),
                Endpoint::Unix("/tmp/h.sock".into())
            ]
        );
        assert!(Args::try_parse_from(argv(&["--events-dir", "e", "--grpc", "unix://"])).is_err());
    }

    #[test]
    fn the_pump_spins_for_its_own_time_unless_one_is_given_and_a_capture_takes_none() {
        let spin_of = |args: &[&str]| match parsed(args).origin {
            Origin::Ring { spin, .. } => spin,
            Origin::Capture { .. } => panic!("an events directory serves the live ring"),
        };

        assert_eq!(spin_of(&["--events-dir", "e"]), None);
        assert_eq!(
            spin_of(&["--events-dir", "e", "--pump-spin-us", "200"]),
            Some(Duration::from_micros(200))
        );
        let refused = refusal_text(&["--capture", "c", "--pump-spin-us", "200"]);
        assert!(refused.contains("--pump-spin-us"), "{refused}");
    }

    #[test]
    fn pump_batch_size_is_bounded_and_only_for_live_input() {
        let cap = |args: &[&str]| match parsed(args).origin {
            Origin::Ring { batch, .. } => batch.map(NonZeroUsize::get),
            Origin::Capture { .. } => panic!("expected a live ring"),
        };
        assert_eq!(cap(&[]), None);
        assert_eq!(
            cap(&["--events-dir", "e", "--pump-batch-size", "1"]),
            Some(1)
        );
        assert_eq!(cap(&["--ledger", "l", "--pump-batch-size", "32"]), Some(32));
        assert_eq!(
            cap(&["--pump-spin-us", "0", "--pump-batch-size", "16"]),
            Some(16)
        );
        assert_eq!(
            cap(&["--shared-ring", "s", "--pump-batch-size", "8"]),
            Some(8)
        );
        for bad in ["0", "33", "-1", "4096", "x"] {
            assert!(Args::from_argv(argv(&["--pump-batch-size", bad])).is_err());
        }
        let error = refusal_text(&["--capture", "c", "--pump-batch-size", "8"]);
        assert!(error.contains("--pump-batch-size"), "{error}");
    }

    #[test]
    fn the_ledger_names_the_event_ring_agave_writes_in_its_events_directory() {
        let ledger = parsed(&["--ledger", "/mnt/ledger"]);

        match ledger.origin {
            Origin::Ring { dirs, serving, .. } => {
                assert_eq!(dirs.events(), Path::new("/mnt/ledger/events"));
                assert_eq!(serving, Serving::Grpc);
            }
            Origin::Capture { .. } => panic!("--ledger serves the live ring"),
        }
    }

    #[test]
    fn the_ledger_the_events_directory_and_a_capture_exclude_each_other() {
        for other in [["--events-dir", "e"], ["--capture", "c"]] {
            let refused = refusal_text(&[&["--ledger", "l"][..], &other].concat());

            assert!(
                refused.contains("--ledger") && refused.contains(other[0]),
                "{refused}"
            );
        }
        for (flag, value) in [("--pace", "max"), ("--wait-for", "1")] {
            let refused = refusal_text(&["--ledger", "l", flag, value]);

            assert!(refused.contains(flag), "{refused}");
        }
    }

    #[test]
    fn without_an_origin_the_daemon_reads_the_ledger_directory_as_agave_validator_does() {
        let default = parsed(&[]);
        let help = Args::command().render_help().to_string();

        match default.origin {
            Origin::Ring { dirs, serving, .. } => {
                assert_eq!(dirs.events(), Path::new("ledger/events"));
                assert_eq!(serving, Serving::Grpc);
            }
            Origin::Capture { .. } => panic!("the default ledger serves the live ring"),
        }
        assert!(
            help.contains("default ledger, as agave-validator"),
            "{help}"
        );
        assert!(
            help.contains("hydrant-solana [--ledger <dir>] [flags]"),
            "{help}"
        );
    }

    #[test]
    fn the_flags_renamed_before_release_are_unknown() {
        for old in ["--listen", "--share-dir", "--rdma-listen"] {
            let refused = refusal_text(&["--events-dir", "e", old, "127.0.0.1:1"]);

            assert!(
                refused.contains(&format!("unexpected argument '{old}'")),
                "{refused}"
            );
        }
    }

    #[test]
    fn a_subscriber_over_the_limit_is_logged_and_served_by_default_and_the_help_says_so() {
        let default = parsed(&["--events-dir", "e"]).config.quotas;
        let help = Args::command().render_help().to_string();

        assert_eq!(
            (default.subscriptions, default.enforcement),
            (1000, Enforcement::Log)
        );
        assert!(help.contains(
            "subscriptions of one subscriber before --subscription-limit applies, above zero, default 1000"
        ));
        assert!(help.contains("above --max-subscriptions: log and serve, or refuse, default log"));
        assert!(!help.contains("most subscriptions at once"));
    }

    #[test]
    fn the_quota_flags_fill_the_quota_config() {
        let launch = parsed(&[
            "--events-dir",
            "e",
            "--max-subscriptions",
            "7",
            "--subscription-limit",
            "enforce",
            "--max-ip-connections",
            "9",
            "--trust-subscription-id",
        ]);

        assert_eq!(launch.config.quotas.subscriptions, 7);
        assert_eq!(launch.config.quotas.enforcement, Enforcement::Refuse);
        assert_eq!(launch.config.quotas.connections_per_ip, 9);
        assert!(launch.config.quotas.trust_subscription_id);
        assert!(
            !parsed(&["--events-dir", "e"])
                .config
                .quotas
                .trust_subscription_id
        );
        assert!(
            Args::try_parse_from(argv(&["--events-dir", "e", "--max-subscriptions", "0"])).is_err()
        );
        assert!(
            Args::try_parse_from(argv(&[
                "--events-dir",
                "e",
                "--subscription-limit",
                "maybe"
            ]))
            .is_err()
        );
    }

    #[test]
    fn the_stream_limit_is_a_flag_above_zero_and_defaults_to_128() {
        let default = parsed(&["--events-dir", "e"]);
        let raised = parsed(&["--events-dir", "e", "--max-streams", "1000"]);

        assert_eq!(default.config.keepalive.max_streams, 128);
        assert_eq!(raised.config.keepalive.max_streams, 1000);
        assert!(Args::try_parse_from(argv(&["--events-dir", "e", "--max-streams", "0"])).is_err());
    }

    #[test]
    fn an_empty_owner_list_selects_the_plain_path() {
        let launch = parsed(&["--events-dir", "e"]);
        let listed = parsed(&[
            "--events-dir",
            "e",
            "--reject-owners",
            "11111111111111111111111111111111",
        ]);

        assert!(launch.config.limits.rejected_owners.listed().is_none());
        assert!(listed.config.limits.rejected_owners.listed().is_some());
    }

    #[test]
    fn the_tls_flags_name_a_certificate_and_key_pair_and_need_each_other() {
        let plain = parsed(&["--events-dir", "e"]);
        let secured = parsed(&[
            "--events-dir",
            "e",
            "--tls-cert",
            "/etc/hydrant/cert.pem",
            "--tls-key",
            "/etc/hydrant/key.pem",
        ]);

        let mut expected = hydrant_grpc::tls::TlsConfig::default();
        expected.cert = "/etc/hydrant/cert.pem".into();
        expected.key = "/etc/hydrant/key.pem".into();

        assert_eq!(plain.config.tls, None);
        assert_eq!(secured.config.tls, Some(expected));
        assert!(
            refusal_text(&["--events-dir", "e", "--tls-cert", "cert.pem"]).contains("--tls-key")
        );
        assert!(
            refusal_text(&["--events-dir", "e", "--tls-key", "key.pem"]).contains("--tls-cert")
        );
    }

    #[test]
    fn neither_option_serves_grpc_on_the_default_address_and_each_option_adds_its_output() {
        let neither = parsed(&["--events-dir", "e"]);
        let ring = parsed(&["--events-dir", "e", "--shared-ring", "/s"]);
        let both = parsed(&[
            "--events-dir",
            "e",
            "--grpc",
            "127.0.0.1:1",
            "--shared-ring",
            "/s",
        ]);

        assert_eq!(neither.serving(), Serving::Grpc);
        assert_eq!(
            neither.config.listen,
            [Endpoint::Tcp(([127, 0, 0, 1], 10_000).into())]
        );
        assert_eq!(ring.serving(), Serving::RingOnly);
        assert_eq!(
            parsed(&["--capture", "c", "--shared-ring", "/s"]).serving(),
            Serving::RingOnly
        );
        assert_eq!(parsed(&["--capture", "c"]).serving(), Serving::Grpc);
        assert_eq!(both.serving(), Serving::Grpc);
        assert!(both.config.journal.share.is_some());
        assert!(Args::from_argv(argv(&["--events-dir", "e", "--max-filters", "3"])).is_ok());
    }

    #[test]
    fn a_ring_only_daemon_refuses_every_grpc_only_option_by_name() {
        let options = [
            ("--pin-shards", "1"),
            ("--max-filters", "1"),
            ("--max-data-slices", "1"),
            ("--max-request-kib", "1"),
            ("--max-cuckoo-bytes", "1"),
            ("--match-all", "allow"),
            ("--max-account-keys", "1"),
            ("--max-owner-keys", "1"),
            ("--reject-accounts", "11111111111111111111111111111111"),
            ("--max-subscriptions", "1"),
            ("--subscription-limit", "log"),
            ("--max-ip-connections", "1"),
            ("--max-streams", "1"),
            ("--x-token", "secret"),
        ];
        let untested = ["--tls-cert", "--tls-key"];
        let switches = ["--trust-subscription-id"];
        for flag in switches {
            let refused = refusal_text(&["--events-dir", "e", "--shared-ring", "/s", flag]);

            assert!(refused.contains(flag) && refused.contains("gRPC"), "{flag}");
        }
        let grpc_only = <GrpcOptions as clap::Args>::augment_args(clap::Command::new(BIN));
        assert_eq!(
            options.len() + switches.len() + untested.len(),
            grpc_only.get_arguments().count()
        );
        for (flag, value) in options {
            let refused = refusal_text(&["--events-dir", "e", "--shared-ring", "/s", flag, value]);

            assert!(refused.contains(flag) && refused.contains("gRPC"), "{flag}");
        }
        let ring_only = parsed(&[
            "--events-dir",
            "e",
            "--shared-ring",
            "/s",
            "--journal-bytes",
            "1073741824",
        ]);
        assert_eq!(ring_only.serving(), Serving::RingOnly);
    }

    #[test]
    fn a_capture_shared_without_grpc_is_ring_only_and_refuses_what_only_grpc_subscribers_use() {
        let shared = ["--capture", "c", "--shared-ring", "/s"];
        for (flag, value) in [
            ("--max-filters", "3"),
            ("--x-token", "secret"),
            ("--wait-for", "2"),
            ("--reject-owners", "11111111111111111111111111111111"),
        ] {
            let refused = refusal_text(&[&shared[..], &[flag, value]].concat());

            assert!(
                refused.contains(flag) && refused.contains("gRPC"),
                "{refused}"
            );
        }
        assert!(
            Args::from_argv(argv(&[
                "--capture",
                "c",
                "--shared-ring",
                "/s",
                "--grpc",
                "127.0.0.1:1",
                "--wait-for",
                "2",
                "--max-filters",
                "3",
            ]))
            .is_ok()
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_capture_shared_without_grpc_is_journaled_without_a_grpc_subscriber_and_ends_cleanly() {
        use {
            crate::{testing::TempPath, tests::support::capture},
            hydrant::shutdown::ShutdownSignal,
            std::{sync::mpsc, thread},
        };
        let share = TempPath::new("capture-ring-only");
        let capture = capture();
        let launch = parsed(&[
            "--capture",
            capture.to_str().unwrap(),
            "--shared-ring",
            share.to_str().unwrap(),
            "--journal-bytes",
            "1073741824",
        ]);
        let (shutdown, stop) = ShutdownSignal::manual();
        let (done, finished) = mpsc::channel();

        let serving = thread::spawn(move || {
            let _ = done.send(launch.origin.run(launch.config, shutdown));
        });
        let report = finished.recv_timeout(Duration::from_secs(10));
        stop.request();
        serving.join().unwrap();

        let report = report
            .expect("the capture ends without a subscriber")
            .unwrap();
        assert!(report.shards.is_empty());
        assert!(report.pump.events > 0);
    }

    const EXPORTING: [&str; 6] = [
        "--events-dir",
        "e",
        "--shared-ring",
        "/s",
        "--rdma",
        "10.0.0.5:9100",
    ];

    fn exporting(more: &[&str]) -> Vec<String> {
        EXPORTING
            .iter()
            .chain(more)
            .map(|arg| arg.to_string())
            .collect()
    }

    fn refused_export(more: &[&str]) -> String {
        let args = exporting(more);
        refusal_text(&args.iter().map(String::as_str).collect::<Vec<_>>())
    }

    #[test]
    fn an_rdma_export_without_the_shared_ring_it_exports_is_refused_and_none_is_asked_without_the_flag()
     {
        let refused = refusal_text(&["--events-dir", "e", "--rdma", "10.0.0.5:9100"]);

        assert!(
            refused.contains("--rdma") && refused.contains("add --shared-ring"),
            "{refused}"
        );
        assert_eq!(
            parsed(&["--events-dir", "e", "--shared-ring", "/s"]).export,
            None
        );
    }

    #[test]
    fn the_rdma_pace_and_secret_need_an_rdma_address_and_each_flag_takes_only_its_values() {
        let shared = ["--events-dir", "e", "--shared-ring", "/s"];
        let paced = refusal_text(&[&shared[..], &["--rdma-pace", "spin"]].concat());
        let secret = refusal_text(&[&shared[..], &["--rdma-secret-file", "f"]].concat());
        let named = refusal_text(&[&shared[..], &["--rdma", "rdma-host"]].concat());

        assert!(paced.contains("--rdma"), "{paced}");
        assert!(secret.contains("--rdma"), "{secret}");
        assert!(named.contains("--rdma"), "{named}");
        assert!(refused_export(&["--rdma-pace", "fast"]).contains("--rdma-pace"));
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn a_daemon_off_linux_refuses_an_export() {
        let refused = refused_export(&[]);

        assert!(
            refused.contains("--rdma") && refused.contains("needs Linux"),
            "{refused}"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn an_export_takes_the_shared_directory_its_pace_and_its_secret_and_parks_by_default() {
        let args = |more: &[&str]| {
            let args = exporting(more);
            parsed(&args.iter().map(String::as_str).collect::<Vec<_>>())
        };
        let plain = args(&[]);
        let tuned = args(&["--rdma-pace", "spin", "--rdma-secret-file", "/etc/rdma.key"]);

        assert_eq!(
            plain.export,
            Some(Export {
                addr: ([10, 0, 0, 5], 9100).into(),
                pace: RdmaPace::Park,
                secret_file: None,
                share: "/s".into(),
            })
        );
        assert_eq!(plain.serving(), Serving::RingOnly);
        let tuned_export = tuned.export.as_ref().unwrap();
        assert_eq!(tuned_export.pace, RdmaPace::Spin);
        assert_eq!(tuned_export.secret_file, Some("/etc/rdma.key".into()));
    }
}
