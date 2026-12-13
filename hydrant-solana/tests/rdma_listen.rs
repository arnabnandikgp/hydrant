//! The daemon binary with `--rdma-listen`: refused where it cannot export, and on a machine with an RDMA device serving a `Remote` reader the updates a publisher writes until SIGTERM ends the stream and the daemon.
#![cfg(feature = "server")]

use std::process::Command;

const DAEMON: &str = env!("CARGO_BIN_EXE_hydrant-solana");
const CLAP_REFUSAL: i32 = 2;

fn refusal(args: &[&str]) -> (Option<i32>, String) {
    let output = Command::new(DAEMON).args(args).output().unwrap();
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

#[test]
fn the_daemon_refuses_an_export_without_a_share_directory_before_it_starts() {
    let (code, stderr) = refusal(&["--events-dir", "e", "--rdma-listen", "127.0.0.1:0"]);

    assert_eq!(code, Some(CLAP_REFUSAL));
    assert!(stderr.contains("add --share-dir"), "{stderr}");
}

#[cfg(not(feature = "rdma"))]
#[test]
fn the_daemon_built_without_the_rdma_feature_refuses_an_export_and_says_how_to_build_one() {
    let args = [
        "--events-dir",
        "e",
        "--share-dir",
        "s",
        "--rdma-listen",
        "127.0.0.1:0",
    ];
    let (code, stderr) = refusal(&args);

    assert_eq!(code, Some(CLAP_REFUSAL));
    assert!(stderr.contains("--features rdma"), "{stderr}");
}

#[cfg(all(feature = "rdma", not(target_os = "linux")))]
#[test]
fn the_daemon_off_linux_refuses_an_export_though_it_was_built_for_one() {
    let args = [
        "--events-dir",
        "e",
        "--share-dir",
        "s",
        "--rdma-listen",
        "127.0.0.1:0",
    ];
    let (code, stderr) = refusal(&args);

    assert_eq!(code, Some(CLAP_REFUSAL));
    assert!(stderr.contains("needs Linux"), "{stderr}");
}

#[cfg(all(feature = "rdma", target_os = "linux"))]
#[test]
fn the_daemon_exits_with_status_1_naming_an_rdma_address_another_process_holds() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = held.local_addr().unwrap().to_string();
    let capture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/capture-small.bin"
    );
    let share = temp_path::TempPath::new("rdma-listen-held");
    let args = [
        "--capture",
        capture,
        "--share-dir",
        share.to_str().unwrap(),
        "--rdma-listen",
        &addr,
    ];

    let (code, stderr) = refusal(&args);

    assert_eq!(code, Some(1));
    assert!(
        stderr.contains(&format!("cannot listen on [{addr}]")),
        "{stderr}"
    );
}

#[cfg(all(feature = "rdma", target_os = "linux"))]
#[test]
fn a_capture_exported_without_listen_is_replayed_without_grpc_and_the_daemon_exits_at_its_end() {
    use std::{
        process::Stdio,
        thread,
        time::{Duration, Instant},
    };
    let capture = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/capture-small.bin"
    );
    let share = temp_path::TempPath::new("rdma-listen-capture");
    let mut daemon = Command::new(DAEMON)
        .args([
            "--capture",
            capture,
            "--share-dir",
            share.to_str().unwrap(),
            "--journal-bytes",
            "1073741824",
            "--rdma-listen",
            "127.0.0.1:0",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let began = Instant::now();
    while daemon.try_wait().unwrap().is_none() && began.elapsed() < Duration::from_secs(30) {
        thread::sleep(Duration::from_millis(10));
    }
    let _ = daemon.kill();
    let output = daemon.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert_eq!(output.status.code(), Some(0), "{stdout}");
    assert!(!stdout.contains("listening on 127.0.0.1:10000"), "{stdout}");
    assert!(stdout.contains("rdma: listening on 127.0.0.1:"), "{stdout}");
    assert!(
        stdout.contains("ServeReport {") && stdout.contains("shards: []"),
        "{stdout}"
    );
    assert!(stdout.contains("rdma: Snapshot {"), "{stdout}");
}

#[cfg(all(feature = "rdma", target_os = "linux"))]
mod temp_path {
    use std::{
        env, fs,
        ops::Deref,
        path::{Path, PathBuf},
        process,
    };

    /// A path under the system's temporary directory, named after `name` and this process, at which nothing is left once the value drops, whether the test passed or is unwinding from a panic. A test declares it before the daemon it starts over it, so that the daemon is stopped first.
    pub struct TempPath(PathBuf);

    impl TempPath {
        /// The path, cleared of whatever an earlier run left at it. Nothing is created there.
        pub fn new(name: &str) -> Self {
            let path = env::temp_dir().join(format!("hydrant-{name}-{}", process::id()));
            remove(&path);
            Self(path)
        }
    }

    impl Deref for TempPath {
        type Target = Path;

        fn deref(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempPath {
        fn drop(&mut self) {
            remove(&self.0);
        }
    }

    /// Removes what is at `path`: a directory with everything under it, or a file, link or socket.
    fn remove(path: &Path) {
        let _ = fs::remove_dir_all(path).or_else(|_| fs::remove_file(path));
    }
}

#[cfg(all(feature = "rdma", target_os = "linux"))]
mod device {
    use {
        super::{DAEMON, temp_path::TempPath},
        hydrant_rdma::{Remote, Secret},
        hydrant_solana::{AccountHeader, AccountMeta, AccountPublisher, Received, Receiver},
        solana_pubkey::Pubkey,
        std::{
            env, fs,
            io::{BufRead, BufReader, Read, Write},
            net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream},
            path::Path,
            process::{Child, Command, Stdio},
            sync::{
                Arc,
                atomic::{AtomicBool, Ordering::Relaxed},
                mpsc::{self, Receiver as Lines},
            },
            thread::{self, JoinHandle},
            time::{Duration, Instant},
        },
    };

    const TEST_ADDR: &str = "HYDRANT_RDMA_TEST_ADDR";
    const JOURNAL_BYTES: &str = "1073741824";
    const PATIENCE: Duration = Duration::from_secs(30);
    const PUBLISH_PERIOD: Duration = Duration::from_millis(1);
    const SETTLE: Duration = Duration::from_millis(10);
    const READ_BEFORE_STOP: u64 = 200;
    const FLOODED_FOR: Duration = Duration::from_millis(200);
    const FLOOD_DATA: usize = 64 << 10;
    const RDMA_LISTENING: &str = "rdma: listening on ";
    const METRICS_LISTENING: &str = "metrics: listening on ";
    const SERVE_REPORT: &str = "ServeReport {";
    const RDMA_REPORT: &str = "rdma: Snapshot {";
    const PUBKEY: Pubkey = Pubkey::new_from_array([1; 32]);
    const OWNER: Pubkey = Pubkey::new_from_array([2; 32]);
    const SECRET: [u8; Secret::BYTES] = [0x5a; Secret::BYTES];

    /// The address the test reaches its RDMA device through, as the tests of `hydrant-rdma` choose it.
    fn rdma_address() -> IpAddr {
        match env::var(TEST_ADDR) {
            Ok(address) => address.parse().expect("an IP address to test through"),
            Err(_) => Ipv4Addr::LOCALHOST.into(),
        }
    }

    /// An empty directory of its own under the system's temporary directory, removed when the value drops.
    fn scratch(name: &str) -> TempPath {
        let dir = TempPath::new(&format!("rdma-listen-{name}"));
        fs::create_dir_all(&*dir).unwrap();
        dir
    }

    fn header(slot: u64) -> AccountHeader {
        AccountHeader {
            slot,
            bank_id: 0,
            write_version: slot,
            pubkey: PUBKEY,
            owner: OWNER,
            lamports: slot,
            executable: false,
            rent_epoch: 0,
            txn_signature: None,
        }
    }

    /// A publisher on its own thread that writes one update a millisecond, at slots 1, 2, 3 and on, once it is told to start.
    struct Publishing {
        start: Arc<AtomicBool>,
        stop: Arc<AtomicBool>,
        thread: Option<JoinHandle<()>>,
    }

    impl Publishing {
        fn create(events: &Path) -> Self {
            let mut publisher = AccountPublisher::create(events).unwrap();
            let start = Arc::new(AtomicBool::new(false));
            let stop = Arc::new(AtomicBool::new(false));
            let (started, stopped) = (start.clone(), stop.clone());
            let thread = thread::spawn(move || {
                while !started.load(Relaxed) && !stopped.load(Relaxed) {
                    thread::sleep(PUBLISH_PERIOD);
                }
                let mut slot = 0;
                while !stopped.load(Relaxed) {
                    slot += 1;
                    publisher
                        .publish(&header(slot), &slot.to_le_bytes())
                        .unwrap();
                    thread::sleep(PUBLISH_PERIOD);
                }
            });
            Self {
                start,
                stop,
                thread: Some(thread),
            }
        }
    }

    impl Drop for Publishing {
        fn drop(&mut self) {
            self.stop.store(true, Relaxed);
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    /// A publisher on its own thread that writes updates of `FLOOD_DATA` bytes, each starting with its slot, at slots 1, 2, 3 and on, as fast as the ring takes them, once it is told to start and until it is dropped.
    struct Flooding {
        start: Arc<AtomicBool>,
        stop: Arc<AtomicBool>,
        thread: Option<JoinHandle<()>>,
    }

    impl Flooding {
        fn create(events: &Path) -> Self {
            let mut publisher = AccountPublisher::create(events).unwrap();
            let start = Arc::new(AtomicBool::new(false));
            let stop = Arc::new(AtomicBool::new(false));
            let (started, stopped) = (start.clone(), stop.clone());
            let thread = thread::spawn(move || {
                while !started.load(Relaxed) && !stopped.load(Relaxed) {
                    thread::sleep(PUBLISH_PERIOD);
                }
                let mut data = vec![0; FLOOD_DATA];
                let mut slot = 0;
                while !stopped.load(Relaxed) {
                    slot += 1;
                    data[..8].copy_from_slice(&u64::to_le_bytes(slot));
                    while publisher.publish(&header(slot), &data).is_err() {
                        if stopped.load(Relaxed) {
                            return;
                        }
                        thread::yield_now();
                    }
                }
            });
            Self {
                start,
                stop,
                thread: Some(thread),
            }
        }
    }

    impl Drop for Flooding {
        fn drop(&mut self) {
            self.stop.store(true, Relaxed);
            if let Some(thread) = self.thread.take() {
                let _ = thread.join();
            }
        }
    }

    /// The daemon binary, its standard output read line by line on a thread.
    struct Daemon {
        child: Child,
        lines: Lines<String>,
        seen: Vec<String>,
    }

    impl Daemon {
        fn start(args: &[&str]) -> Self {
            let mut child = Command::new(DAEMON)
                .args(args)
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let stdout = child.stdout.take().unwrap();
            let (send, lines) = mpsc::channel();
            thread::spawn(move || {
                for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                    if send.send(line).is_err() {
                        return;
                    }
                }
            });
            Self {
                child,
                lines,
                seen: Vec::new(),
            }
        }

        /// The rest of the first line printed that starts with `prefix`, waiting for it while the daemon runs.
        fn after(&mut self, prefix: &str) -> Option<String> {
            let began = Instant::now();
            loop {
                if let Some(line) = self.seen.iter().find(|line| line.starts_with(prefix)) {
                    return Some(line[prefix.len()..].to_owned());
                }
                let left = PATIENCE.checked_sub(began.elapsed())?;
                self.seen.push(self.lines.recv_timeout(left).ok()?);
            }
        }

        fn terminate(&self) {
            let pid = self.child.id().to_string();
            let sent = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
            assert!(sent.success());
        }

        /// The exit status once the daemon exited, killing it after the patience.
        fn exited(&mut self) -> Option<i32> {
            let began = Instant::now();
            while began.elapsed() < PATIENCE {
                if let Some(status) = self.child.try_wait().unwrap() {
                    return status.code();
                }
                thread::sleep(SETTLE);
            }
            None
        }
    }

    impl Drop for Daemon {
        fn drop(&mut self) {
            if self.child.try_wait().ok().flatten().is_none() {
                let _ = self.child.kill();
                let _ = self.child.wait();
            }
        }
    }

    fn connect(addr: SocketAddr, secret: &Secret) -> Receiver<Remote<AccountMeta>> {
        let began = Instant::now();
        loop {
            match Remote::<AccountMeta>::dialing(addr)
                .secret(secret)
                .connect()
            {
                Ok(remote) => return Receiver::over(remote),
                Err(error) if began.elapsed() > PATIENCE => panic!("never connected: {error}"),
                Err(_) => thread::sleep(SETTLE),
            }
        }
    }

    /// The slots read until `enough` of them or the end of the stream, and whether the end came. Anything but an account, idling or the end is reported as an error.
    fn read(
        receiver: &mut Receiver<Remote<AccountMeta>>,
        slots: &mut Vec<u64>,
        enough: u64,
    ) -> Result<bool, String> {
        let began = Instant::now();
        while began.elapsed() < PATIENCE {
            match receiver.next() {
                Received::Account(account) => {
                    if account.data != account.slot.to_le_bytes()
                        || account.lamports != account.slot
                    {
                        return Err(format!("slot {} came with other data", account.slot));
                    }
                    slots.push(account.slot);
                    if slots.len() as u64 >= enough {
                        return Ok(false);
                    }
                }
                Received::Idle => receiver.park(),
                Received::Ended => return Ok(true),
                other => return Err(format!("{other:?}")),
            }
        }
        Err(format!("read {} updates in {PATIENCE:?}", slots.len()))
    }

    /// The updates read until the end of the stream, or an error naming anything but an update, a gap, idling or the end. A gap is skipped: the daemon journals one when the publisher outran it.
    fn count_to_the_end(receiver: &mut Receiver<Remote<AccountMeta>>) -> Result<u64, String> {
        let (began, mut read) = (Instant::now(), 0);
        while began.elapsed() < PATIENCE {
            match receiver.next() {
                Received::Account(account) => {
                    if account.data[..8] != account.slot.to_le_bytes() {
                        return Err(format!("slot {} came with other data", account.slot));
                    }
                    read += 1;
                }
                Received::Gap { .. } => {}
                Received::Idle => receiver.park(),
                Received::Ended => return Ok(read),
                other => return Err(format!("{other:?}")),
            }
        }
        Err(format!("read {read} updates in {PATIENCE:?}"))
    }

    fn scrape(address: &str) -> String {
        let mut stream = TcpStream::connect(address).unwrap();
        stream.write_all(b"GET /metrics HTTP/1.1\r\n\r\n").unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }

    fn series(scrape: &str, name: &str) -> Option<u64> {
        let row = scrape
            .lines()
            .find(|line| line.split(' ').next() == Some(name))?;
        row.split(' ').nth(1)?.parse().ok()
    }

    /// The count after `field: ` in a report's `Debug` text.
    fn counted(report: &str, field: &str) -> Option<u64> {
        let rest = report.split(&format!("{field}: ")).nth(1)?;
        rest.split([',', ' ']).next()?.parse().ok()
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_remote_reader_receives_the_published_updates_from_the_daemon_and_the_end_of_the_stream_on_sigterm()
     {
        let dir = scratch("serve");
        let (events, share, secret_file) =
            (dir.join("events"), dir.join("share"), dir.join("secret"));
        fs::write(&secret_file, SECRET).unwrap();
        let secret = Secret::from_file(&secret_file).unwrap();
        let publishing = Publishing::create(&events);
        let mut daemon = Daemon::start(&[
            "--events-dir",
            events.to_str().unwrap(),
            "--share-dir",
            share.to_str().unwrap(),
            "--listen",
            "127.0.0.1:0",
            "--metrics",
            "127.0.0.1:0",
            "--journal-bytes",
            JOURNAL_BYTES,
            "--rdma-listen",
            "0.0.0.0:0",
            "--rdma-secret-file",
            secret_file.to_str().unwrap(),
        ]);
        let bound: SocketAddr = daemon.after(RDMA_LISTENING).unwrap().parse().unwrap();
        let metrics = daemon.after(METRICS_LISTENING).unwrap();
        let addr = SocketAddr::new(rdma_address(), bound.port());
        let mut receiver = connect(addr, &secret);

        publishing.start.store(true, Relaxed);
        let mut slots = Vec::new();
        let ended_early = read(&mut receiver, &mut slots, READ_BEFORE_STOP);
        let scraped = scrape(&metrics);
        daemon.terminate();
        let ended = read(&mut receiver, &mut slots, u64::MAX);
        let code = daemon.exited();
        drop(publishing);
        let serve_report = daemon.after(SERVE_REPORT);
        let rdma_report = daemon.after(RDMA_REPORT);
        let freed = TcpListener::bind(bound).is_ok();

        assert_eq!(ended_early, Ok(false));
        assert_eq!(ended, Ok(true));
        assert_eq!(code, Some(0));
        let first = slots[0];
        let expected: Vec<u64> = (first..first + slots.len() as u64).collect();
        assert_eq!(slots, expected, "the updates came in order without a gap");
        assert!(slots.len() as u64 > READ_BEFORE_STOP);
        assert_eq!(
            series(&scraped, "hydrant_rdma_readers"),
            Some(1),
            "{scraped}"
        );
        assert!(series(&scraped, "hydrant_rdma_events_total").is_some_and(|events| events > 0));
        assert!(serve_report.is_some());
        let rdma_report = rdma_report.unwrap();
        assert_eq!(counted(&rdma_report, "readers"), Some(0), "{rdma_report}");
        assert!(counted(&rdma_report, "events").is_some_and(|events| events >= slots.len() as u64));
        assert!(freed, "the RDMA address is free once the daemon exited");
    }

    #[test]
    #[ignore = "needs an RDMA device"]
    fn a_remote_reader_receives_every_update_the_daemon_journaled_before_the_end_when_sigterm_comes_during_a_flood()
     {
        let dir = scratch("flood");
        let (events, share, secret_file) =
            (dir.join("events"), dir.join("share"), dir.join("secret"));
        fs::write(&secret_file, SECRET).unwrap();
        let secret = Secret::from_file(&secret_file).unwrap();
        let flooding = Flooding::create(&events);
        let mut daemon = Daemon::start(&[
            "--events-dir",
            events.to_str().unwrap(),
            "--share-dir",
            share.to_str().unwrap(),
            "--journal-bytes",
            JOURNAL_BYTES,
            "--rdma-listen",
            "0.0.0.0:0",
            "--rdma-secret-file",
            secret_file.to_str().unwrap(),
        ]);
        let bound: SocketAddr = daemon.after(RDMA_LISTENING).unwrap().parse().unwrap();
        let addr = SocketAddr::new(rdma_address(), bound.port());
        let mut receiver = connect(addr, &secret);

        let reading = thread::spawn(move || count_to_the_end(&mut receiver));
        flooding.start.store(true, Relaxed);
        thread::sleep(FLOODED_FOR);
        daemon.terminate();
        let code = daemon.exited();
        drop(flooding);
        let read = reading.join().unwrap();
        let serve_report = daemon.after(SERVE_REPORT).unwrap();
        let journaled = counted(&serve_report, "events");

        assert_eq!(code, Some(0));
        assert!(
            journaled.is_some_and(|journaled| journaled > 0),
            "{serve_report}"
        );
        assert_eq!(read.map(Some), Ok(journaled), "{serve_report}");
    }
}
