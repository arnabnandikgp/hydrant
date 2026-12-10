#![cfg(target_os = "linux")]

use {
    hydrant::journal::{
        Copied, Follower, Incomplete, JournalConfig, Next, Opened, Plain, Schema, Source,
        SweepStats, open,
    },
    rdma_hydrant::{Exporter, Pace, Remote},
    std::{
        env, fs,
        io::{BufRead, BufReader, Read, Write},
        net::SocketAddr,
        path::{Path, PathBuf},
        process::{self, Child, ChildStdout, Command, Stdio},
        thread,
        time::{Duration, Instant},
    },
};

const DIR: &str = "RDMA_HYDRANT_DIR";
const PLAN: &str = "RDMA_HYDRANT_PLAN";
const PACE: &str = "RDMA_HYDRANT_PACE";
const DAEMON_TEST: &str = "daemon";
const EXPORTER_TEST: &str = "exporter";
const LISTENING: &str = "exporter listening on ";
const LOOPBACK: &str = "127.0.0.1:0";
const SCHEMA: u64 = 0x5EED;
const BUDGET: usize = 16 << 20;
const LARGEST_UPDATE: usize = 4 << 20;
const OPEN_DRAFTS: usize = 1;
const EVENTS: u64 = 40;
const LARGE_EVERY: u64 = 10;
const INLINE_BYTES: [usize; 7] = [100, 300, 700, 2000, 40, 900, 5000];
const BURST: u64 = 8;
const PAUSE: Duration = Duration::from_millis(1);
const LARGE_BYTES: usize = 100 << 10;
const CHUNKED_ID: u64 = EVENTS - 1;
const CHUNKED_BYTES: usize = 3 << 20;
const SLOT: u64 = 20;
const BELOW_FLOOR: u64 = 0;
const FIRST_FLOOR: u64 = 1;
const STALL_BUDGET: usize = 64 << 20;
const STALL_LARGEST_UPDATE: usize = 64 << 10;
const STALL_EVENTS: u64 = 400;
const STALL_BYTES: usize = 32 << 10;
const STALL_FOR: Duration = Duration::from_millis(300);
const PATIENCE: Duration = Duration::from_secs(30);
const GONE_WITHIN: Duration = Duration::from_millis(250);
const GO: [u8; 1] = [1];
const SPIN: &str = "spin";
const PARK: &str = "park";
const MIXED: &str = "mixed";
const STALL: &str = "stall";
const SEEK: &str = "seek";

#[derive(Clone, Copy, Debug)]
#[repr(C)]
struct Id(u64);

// SAFETY: a repr(C) struct of one integer holds no pointer and is valid for every bit pattern
unsafe impl Plain for Id {}

impl Schema for Id {
    const SCHEMA: u64 = SCHEMA;
}

#[derive(Debug, PartialEq, Eq)]
struct Row {
    seq: u64,
    meta: u64,
    bytes: Vec<u8>,
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_remote_reader_delivers_what_a_same_box_follower_does_and_sees_the_exporter_die() {
    let dir = scratch(MIXED);
    let mut daemon = Spawned::daemon(&dir, MIXED);
    let mut same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Spawned::exporter(&dir, SPIN);
    let mut remote = Remote::<Id>::connect(exporter.listening()).unwrap();

    daemon.go();
    let expected = follow(&mut same_box, EVENTS - 1);
    let delivered = follow(&mut remote, EVENTS - 1);
    exporter.kill();
    let killed = Instant::now();
    let saw_gone = gone(&mut remote);
    let gone_after = killed.elapsed();
    eprintln!("gone after {gone_after:?}");

    assert_eq!(delivered.len(), EVENTS as usize);
    assert!(delivered.iter().any(|row| row.bytes.len() == LARGE_BYTES));
    assert!(delivered.iter().any(|row| row.bytes.len() == CHUNKED_BYTES));
    assert_eq!(delivered, expected);
    assert!(saw_gone);
    assert!(gone_after < GONE_WITHIN, "{gone_after:?}");
    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_remote_reader_refused_a_slot_reads_on_where_it_was_and_seeks_to_a_held_one() {
    let dir = scratch(SEEK);
    let mut daemon = Spawned::daemon(&dir, MIXED);
    let mut same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Spawned::exporter(&dir, PARK);
    let mut remote = Remote::<Id>::connect(exporter.listening()).unwrap();

    daemon.go();
    let expected = follow(&mut same_box, EVENTS - 1);
    let mut delivered = follow(&mut remote, SLOT - 1);
    let below = remote.seek(BELOW_FLOOR);
    delivered.extend(follow(&mut remote, EVENTS - 1));
    remote.seek(SLOT).unwrap();
    let sought = follow(&mut remote, EVENTS - 1);

    assert_eq!(
        below,
        Err(Incomplete {
            complete_from: Some(FIRST_FLOOR)
        })
    );
    assert_eq!(delivered, expected);
    assert!(sought.len() < EVENTS as usize);
    assert_eq!(from_slot(&sought), from_slot(&expected));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_remote_reader_that_stalls_then_resumes_loses_nothing() {
    let dir = scratch(STALL);
    let mut daemon = Spawned::daemon(&dir, STALL);
    let _same_box = Follower::<Id>::attach_when_serving(&dir, SCHEMA).unwrap();
    let mut exporter = Spawned::exporter(&dir, PARK);
    let mut remote = Remote::<Id>::connect(exporter.listening()).unwrap();

    daemon.go();
    thread::sleep(STALL_FOR);
    let delivered = follow(&mut remote, STALL_EVENTS - 1);

    let expected: Vec<_> = (0..STALL_EVENTS)
        .map(|id| (id, stall_payload(id)))
        .collect();
    let got: Vec<_> = delivered
        .into_iter()
        .map(|row| (row.meta, row.bytes))
        .collect();
    assert_eq!(got, expected);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "spawned as the daemon of the end-to-end tests"]
fn daemon() {
    let (Ok(dir), Ok(plan)) = (env::var(DIR), env::var(PLAN)) else {
        return;
    };
    let (budget, largest_update) = match plan.as_str() {
        STALL => (STALL_BUDGET, STALL_LARGEST_UPDATE),
        _ => (BUDGET, LARGEST_UPDATE),
    };
    let config = JournalConfig {
        budget,
        ..JournalConfig::sized_for(largest_update, OPEN_DRAFTS)
    };
    let Opened { mut writer, .. } = open::<Id>(config.shared_at(dir, SCHEMA).unwrap()).unwrap();
    let mut stdin = std::io::stdin();
    stdin.read_exact(&mut [0; GO.len()]).unwrap();
    let (events, payload): (u64, fn(u64) -> Vec<u8>) = match plan.as_str() {
        STALL => (STALL_EVENTS, stall_payload),
        _ => (EVENTS, mixed_payload),
    };
    for first in (0..events).step_by(BURST as usize) {
        for id in first..(first + BURST).min(events) {
            writer.put(&payload(id), Id(id), id);
        }
        writer.end_sweep(SweepStats::default());
        thread::sleep(PAUSE);
    }
    let _ = stdin.read(&mut [0; GO.len()]);
}

#[test]
#[ignore = "spawned as the exporter of the end-to-end tests"]
fn exporter() {
    let (Ok(dir), Ok(pace)) = (env::var(DIR), env::var(PACE)) else {
        return;
    };
    let pace: Pace = pace.parse().unwrap();
    let exporter = Exporter::<Id>::bind(Path::new(&dir), LOOPBACK).unwrap();
    println!("{LISTENING}{}", exporter.local_addr().unwrap());
    std::io::stdout().flush().unwrap();
    exporter.serve(pace).unwrap();
}

struct Spawned {
    child: Child,
    stdout: Option<BufReader<ChildStdout>>,
    listening: Option<SocketAddr>,
}

impl Spawned {
    fn daemon(dir: &Path, plan: &str) -> Self {
        let child = Command::new(env::current_exe().unwrap())
            .args([DAEMON_TEST, "--exact", "--ignored", "--nocapture"])
            .env(DIR, dir)
            .env(PLAN, plan)
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        eprintln!("daemon pid {}", child.id());
        Self::over(child)
    }

    fn exporter(dir: &Path, pace: &str) -> Self {
        let mut child = Command::new(env::current_exe().unwrap())
            .args([EXPORTER_TEST, "--exact", "--ignored", "--nocapture"])
            .env(DIR, dir)
            .env(PACE, pace)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        eprintln!("exporter pid {}", child.id());
        let stdout = child.stdout.take().map(BufReader::new);
        Self {
            child,
            stdout,
            listening: None,
        }
    }

    fn over(child: Child) -> Self {
        Self {
            child,
            stdout: None,
            listening: None,
        }
    }

    fn listening(&mut self) -> SocketAddr {
        if let Some(addr) = self.listening {
            return addr;
        }
        let stdout = self.stdout.as_mut().unwrap();
        let addr = stdout
            .lines()
            .map(Result::unwrap)
            .find_map(|line| line.strip_prefix(LISTENING)?.parse().ok())
            .unwrap();
        *self.listening.insert(addr)
    }

    fn go(&mut self) {
        self.child.stdin.as_mut().unwrap().write_all(&GO).unwrap();
    }

    fn kill(&mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}

impl Drop for Spawned {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn scratch(name: &str) -> PathBuf {
    let dir = env::temp_dir().join(format!("rdma-hydrant-{name}-{}", process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn mixed_payload(id: u64) -> Vec<u8> {
    let len = match (id, id % LARGE_EVERY) {
        (CHUNKED_ID, _) => CHUNKED_BYTES,
        (_, 0) => LARGE_BYTES,
        _ => INLINE_BYTES[id as usize % INLINE_BYTES.len()],
    };
    pattern(id, len)
}

fn stall_payload(id: u64) -> Vec<u8> {
    pattern(id, STALL_BYTES)
}

fn pattern(id: u64, len: usize) -> Vec<u8> {
    (0..len).map(|at| (id as usize * 31 + at) as u8).collect()
}

fn from_slot(rows: &[Row]) -> Vec<&Row> {
    rows.iter().filter(|row| row.meta >= SLOT).collect()
}

fn follow(source: &mut impl Source<Id>, last: u64) -> Vec<Row> {
    let started = Instant::now();
    let mut rows = Vec::new();
    while rows.last().is_none_or(|row: &Row| row.meta != last) && started.elapsed() < PATIENCE {
        let (seq, meta, len) = match source.next() {
            Next::Event(event) => (event.seq, event.meta.0, event.len),
            Next::Idle => {
                source.park();
                continue;
            }
            other => panic!("unexpected {other:?}"),
        };
        let mut bytes = Vec::new();
        assert_eq!(source.copy_into(0..len, &mut bytes), Copied::Whole);
        rows.push(Row { seq, meta, bytes });
    }
    rows
}

fn gone(source: &mut impl Source<Id>) -> bool {
    let started = Instant::now();
    while started.elapsed() < PATIENCE {
        match source.next() {
            Next::Gone => return true,
            Next::Idle => {
                source.park();
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    false
}
