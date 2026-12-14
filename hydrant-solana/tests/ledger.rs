//! The daemon binary on a ledger that is not there: refused at start with status 2, naming the path, before it binds anything; and on a ledger whose stream the validator has not created yet, waiting for it and saying so once.
#![cfg(feature = "server")]

use std::{
    env, fs,
    ops::Deref,
    path::{Path, PathBuf},
    process::{self, Command, Output},
    time::{Duration, Instant},
};

const DAEMON: &str = env!("CARGO_BIN_EXE_hydrant-solana");
const CLAP_REFUSAL: i32 = 2;
const QUICKLY: Duration = Duration::from_secs(2);

/// An empty directory of its own under the system's temporary directory, removed when the value drops.
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("hydrant-ledger-{name}-{}", process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Deref for Scratch {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The daemon run in `dir` with `args`, killed if it has not exited within `QUICKLY`.
fn refused_in(dir: &Path, args: &[&str]) -> (Output, Duration) {
    let began = Instant::now();
    let mut daemon = Command::new(DAEMON)
        .args(args)
        .current_dir(dir)
        .stdout(process::Stdio::piped())
        .stderr(process::Stdio::piped())
        .spawn()
        .unwrap();
    while daemon.try_wait().unwrap().is_none() && began.elapsed() < QUICKLY {
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = daemon.kill();
    let output = daemon.wait_with_output().unwrap();
    (output, began.elapsed())
}

fn assert_refused(output: &Output, took: Duration, names: &str) {
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);

    assert!(
        took < QUICKLY,
        "still running after {took:?}: {stdout}{stderr}"
    );
    assert_eq!(output.status.code(), Some(CLAP_REFUSAL), "{stdout}{stderr}");
    assert!(stderr.contains(names), "{stderr}");
    assert!(!stdout.contains("listening on"), "{stdout}");
}

#[test]
fn a_ledger_that_is_not_there_is_refused_at_start_naming_it_before_anything_is_bound() {
    let scratch = Scratch::new("missing");
    let ledger = scratch.join("missing");
    let ledger = ledger.to_str().unwrap();

    let (output, took) = refused_in(&scratch, &["--ledger", ledger, "--grpc", "127.0.0.1:0"]);

    assert_refused(&output, took, &format!("no ledger at {ledger}"));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("agave-validator was given as --ledger")
    );
    assert!(!scratch.join("missing").exists());
}

#[test]
fn without_an_origin_the_daemon_reads_the_ledger_directory_and_refuses_one_that_is_not_there() {
    let scratch = Scratch::new("default");

    let (output, took) = refused_in(&scratch, &["--grpc", "127.0.0.1:0"]);

    assert_refused(&output, took, "no ledger at ledger, the default");
    assert!(String::from_utf8_lossy(&output.stderr).contains("pass --ledger"));
    assert!(!scratch.join("ledger").exists());
}

#[test]
fn an_events_directory_in_a_directory_that_is_not_there_is_refused_at_start() {
    let scratch = Scratch::new("events-missing");
    let events = scratch.join("missing").join("events");
    let events = events.to_str().unwrap();

    let (output, took) = refused_in(&scratch, &["--events-dir", events, "--grpc", "127.0.0.1:0"]);

    assert_refused(&output, took, &scratch.join("missing").to_string_lossy());
    assert!(!scratch.join("missing").exists());
}

#[cfg(target_os = "linux")]
mod waiting {
    use {
        super::*,
        std::{
            io::{BufRead, BufReader},
            sync::mpsc,
            thread,
        },
    };

    const WAITING: &str = "waiting for the validator to create the account stream in ";
    const PATIENCE: Duration = Duration::from_secs(30);
    const WAITED: Duration = Duration::from_secs(1);

    /// Starts the daemon with `args`, reads its standard error for `WAITED`, stops it by its pid with SIGTERM and returns its standard error and exit status.
    fn waited(args: &[&str]) -> (Vec<String>, Option<i32>) {
        let mut daemon = Command::new(DAEMON)
            .args(args)
            .stdout(process::Stdio::null())
            .stderr(process::Stdio::piped())
            .spawn()
            .unwrap();
        let stderr = daemon.stderr.take().unwrap();
        let (send, lines) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    return;
                }
            }
        });
        let mut seen = Vec::new();
        let began = Instant::now();
        while let Some(left) = WAITED.checked_sub(began.elapsed()) {
            match lines.recv_timeout(left) {
                Ok(line) => seen.push(line),
                Err(_) => break,
            }
        }
        let running = daemon.try_wait().unwrap().is_none();
        let pid = daemon.id().to_string();
        let sent = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
        let began = Instant::now();
        let mut code = None;
        while began.elapsed() < PATIENCE {
            if let Some(status) = daemon.try_wait().unwrap() {
                code = status.code();
                break;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let _ = daemon.kill();
        let _ = daemon.wait();
        assert!(
            running && sent.success(),
            "the daemon exited early: {seen:?}"
        );
        (seen, code)
    }

    #[test]
    fn an_events_directory_the_validator_has_not_created_yet_is_waited_for_and_said_so_once() {
        let scratch = Scratch::new("events-later");
        let events = scratch.join("events");
        let events = events.to_str().unwrap();

        let (stderr, code) = waited(&["--events-dir", events, "--grpc", "127.0.0.1:0"]);

        let waiting: Vec<_> = stderr
            .iter()
            .filter(|line| line.starts_with(WAITING))
            .collect();
        assert_eq!(waiting, [&format!("{WAITING}{events}")], "{stderr:?}");
        assert_eq!(code, Some(0), "{stderr:?}");
    }

    #[test]
    fn a_ledger_whose_stream_is_there_is_read_without_a_waiting_line() {
        let ledger = Scratch::new("published");
        let events = ledger.join("events");
        let _publisher = hydrant_solana::AccountPublisher::create(&events).unwrap();

        let (stderr, code) = waited(&[
            "--ledger",
            ledger.to_str().unwrap(),
            "--grpc",
            "127.0.0.1:0",
        ]);

        assert!(
            !stderr.iter().any(|line| line.starts_with(WAITING)),
            "{stderr:?}"
        );
        assert_eq!(code, Some(0), "{stderr:?}");
    }
}
