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

#[test]
fn invalid_batch_options_are_refused_before_startup() {
    let dir = Scratch::new("batch-refused");
    let flag = "--pump-batch-size";
    for args in [
        &[flag][..],
        &[flag, "0"],
        &[flag, "-1"],
        &[flag, "33"],
        &[flag, "abc"],
        &[flag, "8", flag, "8"],
        &["--capture", "unused", flag, "1"],
    ] {
        let (output, took) = refused_in(&dir, args);
        assert_refused(&output, took, flag);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn live_batch_options_reach_both_readers() {
    use {
        hydrant_solana::{AccountHeader, AccountPublisher, Received, Receiver},
        solana_pubkey::Pubkey,
        std::thread,
    };

    struct Daemon(process::Child);
    impl Drop for Daemon {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    // Connect immediately to a ledger, then start the publisher late on
    // an explicit events directory. Compare each path to scalar delivery.
    for (cap, reject) in [
        (None, false),
        (Some(1), false),
        (Some(32), false),
        (None, true),
        (Some(8), true),
        (Some(16), true),
    ] {
        let ledger = Scratch::new("batch-published");
        let events = ledger.join("events");
        let share = ledger.join("shared");
        let log = ledger.join("stderr");
        let stderr = || fs::read_to_string(&log).unwrap();
        let delayed = reject && cap.is_some();
        let mut publisher = (!delayed).then(|| AccountPublisher::create(&events).unwrap());
        let mut cmd = Command::new(DAEMON);
        cmd.arg("--shared-ring")
            .arg(&share)
            .args(["--journal-bytes", "1073741824"])
            .stderr(fs::File::create(&log).unwrap());
        if reject {
            cmd.arg("--events-dir")
                .arg(&events)
                .args(["--reject-owners", "11111111111111111111111111111111"]);
        } else {
            cmd.arg("--ledger").arg(&*ledger);
        }
        if let Some(n) = cap {
            cmd.arg("--pump-batch-size").arg(n.to_string());
        }
        let mut daemon = Daemon(cmd.spawn().unwrap());
        let start = Instant::now();
        let pause = || {
            assert!(
                start.elapsed() < Duration::from_secs(15),
                "cap={cap:?} reject={reject}: {}",
                stderr()
            );
            thread::sleep(Duration::from_millis(5));
        };
        if delayed {
            while !stderr().contains("waiting for the validator") {
                pause();
            }
            publisher = Some(AccountPublisher::create(&events).unwrap());
        }
        let mut publisher = publisher.unwrap();
        let mut receiver = loop {
            if let Ok(r) = Receiver::attach(&share) {
                break r;
            }
            pause();
        };
        if let Some(n) = cap {
            while !stderr()
                .lines()
                .any(|line| line == format!("live-reader-batch-cap={n}"))
            {
                pause();
            }
        }
        let payload = |slot| vec![slot as u8; if slot == 2 { 1 << 20 } else { 165 }];
        for slot in 1..=3 {
            let header = AccountHeader {
                slot,
                bank_id: 0,
                write_version: slot,
                pubkey: Pubkey::new_from_array([slot as u8; 32]),
                owner: Pubkey::new_from_array([u8::from(slot != 2); 32]),
                lamports: slot,
                executable: false,
                rent_epoch: 0,
                txn_signature: None,
            };
            publisher.publish(&header, &payload(slot)).unwrap();
        }
        let mut got = Vec::new();
        while got.last() != Some(&3) {
            match receiver.next() {
                Received::Account(a) => {
                    assert_eq!(a.data, payload(a.slot));
                    got.push(a.slot);
                }
                Received::Idle => pause(),
                other => panic!("{other:?}: {}", stderr()),
            }
        }
        assert_eq!(got, if reject { vec![1, 3] } else { vec![1, 2, 3] });
        assert!(
            Command::new("kill")
                .arg("-TERM")
                .arg(daemon.0.id().to_string())
                .status()
                .unwrap()
                .success()
        );
        while daemon.0.try_wait().unwrap().is_none() {
            pause();
        }
        assert!(daemon.0.wait().unwrap().success(), "{}", stderr());
        assert_eq!(
            stderr().matches("live-reader-batch-cap=").count(),
            usize::from(cap.is_some())
        );
    }
}
