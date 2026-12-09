use {
    crate::journal::{
        AttachError, Copied, Ended, Follower, JournalConfig, Next, Opened, Parked, Plain, Share,
        SweepStats, Writer, bell::tag, open,
    },
    std::{
        env, fs,
        fs::{File, OpenOptions},
        io::{BufRead, BufReader, Write},
        os::{
            fd::{AsRawFd, FromRawFd, OwnedFd},
            unix::fs::{FileExt, symlink},
        },
        path::{Path, PathBuf},
        process::{self, Child, ChildStdout, Command, Stdio},
        sync::{
            Arc, Barrier,
            atomic::{AtomicBool, AtomicU32, Ordering::Relaxed},
            mpsc::{self, RecvTimeoutError},
        },
        thread,
        time::{Duration, Instant},
    },
};

const SCHEMA: u64 = 0xF011;
const BUDGET: usize = 2 << 20;
const LARGEST_UPDATE: usize = 256 << 10;
const EVENTS: u64 = 2_000;
const PAYLOAD: usize = 24;
const SIX: usize = 6;
const THREE: usize = 3;
const SETTLE: Duration = Duration::from_millis(3);
const POLL: Duration = Duration::from_millis(1);
const DEADLINE: Duration = Duration::from_secs(20);
const WAKE_LIMIT: Duration = Duration::from_millis(15);
const GONE_LIMIT: Duration = Duration::from_millis(500);
const ROLE: &str = "HYDRANT_FOLLOWER_CHILD_ROLE";
const DIR: &str = "HYDRANT_FOLLOWER_CHILD_DIR";
const READY: &str = "HYDRANT-CHILD-READY";
const CHILD_TEST: &str = "journal::follower::tests::linux::child_main";
const BELL: &str = "bell";
const HOSTILE_PUBLISHES: u64 = 20_000;
const UNSEALED_BYTES: u64 = 1 << 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Tick(u64);

// SAFETY: a `u64` newtype is valid for any bits
unsafe impl Plain for Tick {}

static SCRATCH: AtomicU32 = AtomicU32::new(0);

fn scratch() -> PathBuf {
    let dir = env::temp_dir().join(format!(
        "hydrant-follower-{}-{}",
        process::id(),
        SCRATCH.fetch_add(1, Relaxed)
    ));
    let _ = fs::remove_dir_all(&dir);
    dir
}

fn shared(dir: &Path) -> Opened<Tick> {
    open(JournalConfig {
        budget: BUDGET,
        largest_update: LARGEST_UPDATE,
        open_drafts: 1,
        share: Some(Share {
            dir: dir.to_owned(),
            schema: SCHEMA,
        }),
        ..JournalConfig::default()
    })
    .unwrap()
}

fn append(writer: &mut Writer<Tick>, id: u64) {
    writer.put(&[id as u8; PAYLOAD], Tick(id), id);
}

fn publish(writer: &mut Writer<Tick>, id: u64) {
    append(writer, id);
    writer.end_sweep(SweepStats::default());
}

fn attach(dir: &Path) -> Follower<Tick> {
    Follower::attach(dir, SCHEMA).expect("an attachable journal")
}

fn read_all(follower: &mut Follower<Tick>, count: u64) -> Vec<u64> {
    let deadline = Instant::now() + DEADLINE;
    let mut seen = Vec::new();
    while (seen.len() as u64) < count {
        assert!(Instant::now() < deadline, "read {} of {count}", seen.len());
        let (id, len) = match follower.next() {
            Next::Event(event) => (event.meta.0, event.len),
            Next::Idle => {
                follower.park();
                continue;
            }
            other => panic!("{other:?}"),
        };
        let mut payload = vec![0; len];
        assert_eq!(follower.copy(0..len, &mut payload), Copied::Whole);
        assert_eq!(payload, [id as u8; PAYLOAD]);
        seen.push(id);
    }
    seen
}

fn bell_word(dir: &Path) -> u32 {
    let bell = File::open(dir.join(BELL)).unwrap();
    let mut word = [0; 4];
    bell.read_exact_at(&mut word, 0).unwrap();
    u32::from_le_bytes(word)
}

fn wait_for_tag(dir: &Path) {
    let deadline = Instant::now() + DEADLINE;
    while bell_word(dir) == 0 {
        assert!(Instant::now() < deadline, "no follower parked");
        thread::sleep(POLL);
    }
}

struct Reaped(Child);

impl Drop for Reaped {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn signal(child: &Reaped, signal: libc::c_int) {
    // SAFETY: `kill` takes a process id and a signal number, and the child is ours and not yet reaped
    assert_eq!(
        unsafe { libc::kill(child.0.id() as libc::pid_t, signal) },
        0
    );
}

fn child_lines(stdout: ChildStdout) -> mpsc::Receiver<String> {
    let (sender, lines) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = sender.send(line);
        }
    });
    lines
}

fn spawn_child(role: &str, dir: &Path) -> Reaped {
    let mut child = Reaped(
        Command::new(env::current_exe().unwrap())
            .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
            .env(ROLE, role)
            .env(DIR, dir)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let lines = child_lines(child.0.stdout.take().unwrap());
    let deadline = Instant::now() + DEADLINE;
    let mut printed = String::new();
    loop {
        match lines.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
            Ok(line) if line.trim_end().ends_with(READY) => return child,
            Ok(line) => printed.push_str(&line),
            Err(RecvTimeoutError::Timeout) => {
                panic!("the child printed {printed:?} and was not ready in {DEADLINE:?}")
            }
            Err(RecvTimeoutError::Disconnected) => {
                panic!("the child ended before it was ready, having printed {printed:?}")
            }
        }
    }
}

#[test]
fn child_main() {
    let (Ok(role), Ok(dir)) = (env::var(ROLE), env::var(DIR)) else {
        return;
    };
    let dir = PathBuf::from(dir);
    match role.as_str() {
        "parker" => parker(&dir),
        "daemon" => daemon(&dir),
        other => panic!("no role {other}"),
    }
}

fn announce_ready() {
    println!("{READY}");
    std::io::stdout().flush().unwrap();
}

fn parker(dir: &Path) {
    let mut follower = attach(dir);
    announce_ready();
    loop {
        if matches!(follower.next(), Next::Idle) {
            follower.park();
        }
    }
}

fn daemon(dir: &Path) {
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(dir);
    (0..THREE as u64).for_each(|id| append(&mut writer, id));
    writer.end_sweep(SweepStats::default());
    announce_ready();
    thread::sleep(Duration::from_secs(600));
}

#[test]
fn attaching_through_the_symlink_reads_every_event_another_thread_appends_then_the_ending() {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let mut follower = attach(&dir);
    let pump = thread::spawn(move || {
        for id in 0..EVENTS {
            append(&mut writer, id);
            if id % 7 == 0 {
                writer.end_sweep(SweepStats::default());
                thread::sleep(Duration::from_micros(20));
            }
        }
        writer.close(Ended::SourceExhausted);
    });

    let seen = read_all(&mut follower, EVENTS);

    assert_eq!(seen, (0..EVENTS).collect::<Vec<_>>());
    pump.join().unwrap();
    assert!(matches!(
        follower.next(),
        Next::Ended(Ended::SourceExhausted)
    ));
    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA),
        Err(AttachError::NotServing)
    ));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_parked_follower_is_woken_by_the_next_publish_long_before_its_timeout() {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let mut follower = attach(&dir);
    let pump = thread::spawn(move || {
        thread::sleep(Duration::from_millis(5));
        publish(&mut writer, 0);
        writer
    });
    let started = Instant::now();

    let parked = follower.park();

    assert_eq!(parked, Parked::Woken);
    assert!(started.elapsed() < WAKE_LIMIT, "{:?}", started.elapsed());
    drop(pump.join().unwrap());
    let _ = fs::remove_dir_all(&dir);
}

fn park_in_threads(dir: &Path, count: usize) -> (Arc<Barrier>, Vec<thread::JoinHandle<Parked>>) {
    let barrier = Arc::new(Barrier::new(count + 1));
    let threads = (0..count)
        .map(|_| {
            let (dir, barrier) = (dir.to_owned(), Arc::clone(&barrier));
            thread::spawn(move || {
                let mut follower = attach(&dir);
                barrier.wait();
                follower.park()
            })
        })
        .collect();
    (barrier, threads)
}

#[test]
fn one_publish_wakes_six_parked_followers_four_from_the_pump_and_the_rest_from_the_ringer() {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let (barrier, threads) = park_in_threads(&dir, SIX);
    barrier.wait();
    thread::sleep(SETTLE);

    publish(&mut writer, 0);

    for thread in threads {
        assert_eq!(thread.join().unwrap(), Parked::Woken);
    }
    drop(writer);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_stopped_follower_process_does_not_delay_the_wake_of_the_followers_beside_it() {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let stopped = spawn_child("parker", &dir);
    wait_for_tag(&dir);
    signal(&stopped, libc::SIGSTOP);
    let (barrier, threads) = park_in_threads(&dir, THREE);
    barrier.wait();
    thread::sleep(SETTLE);
    let published = Instant::now();

    publish(&mut writer, 0);

    for thread in threads {
        assert_eq!(thread.join().unwrap(), Parked::Woken);
    }
    assert!(published.elapsed() < WAKE_LIMIT);
    signal(&stopped, libc::SIGCONT);
    drop(writer);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_follower_killed_after_storing_its_tag_leaves_a_word_the_next_publish_clears() {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let killed = spawn_child("parker", &dir);
    wait_for_tag(&dir);
    assert_eq!(bell_word(&dir), tag(0));
    signal(&killed, libc::SIGKILL);
    drop(killed);

    publish(&mut writer, 0);

    assert_eq!(bell_word(&dir), 0);
    drop(writer);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_client_storing_the_newest_tag_in_a_loop_cannot_stop_the_pump_from_publishing() {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let follower = attach(&dir);
    let stop = Arc::new(AtomicBool::new(false));
    let hostile = {
        let (dir, stop) = (dir.clone(), Arc::clone(&stop));
        thread::spawn(move || {
            let bell = OpenOptions::new().write(true).open(dir.join(BELL)).unwrap();
            let mut follower = follower;
            while !stop.load(Relaxed) {
                follower.park();
                bell.write_all_at(&tag(u64::MAX).to_le_bytes(), 0).unwrap();
            }
        })
    };
    let started = Instant::now();

    for id in 0..HOSTILE_PUBLISHES {
        publish(&mut writer, id);
    }

    assert!(started.elapsed() < DEADLINE);
    stop.store(true, Relaxed);
    hostile.join().unwrap();
    drop(writer);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_client_cannot_write_the_control_mapping_nor_resize_the_journal_it_reads() {
    let dir = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&dir);
    let follower = attach(&dir);
    let (base, len) = follower.transport.control_base();

    // SAFETY: `mprotect` is asked for a range this follower mapped, and failing is the point of the call
    let widened = unsafe { libc::mprotect(base, len, libc::PROT_READ | libc::PROT_WRITE) };

    assert_eq!(widened, -1);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::EACCES)
    );
    let writable = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.join("journal"))
        .unwrap();
    assert!(writable.set_len(0).is_err());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_journal_that_could_shrink_under_its_mapping_is_a_mismatch() {
    let dir = scratch();
    fs::create_dir_all(&dir).unwrap();
    // SAFETY: the name is a NUL-terminated string and the flags are valid
    let fd = unsafe { libc::memfd_create(c"unsealed".as_ptr(), libc::MFD_ALLOW_SEALING) };
    // SAFETY: `fd` was just returned by `memfd_create` and nothing else owns it
    let unsealed = File::from(unsafe { OwnedFd::from_raw_fd(fd) });
    unsealed.set_len(UNSEALED_BYTES).unwrap();
    let target = format!("/proc/{}/fd/{}", process::id(), unsealed.as_raw_fd());
    symlink(target, dir.join("journal")).unwrap();

    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA),
        Err(AttachError::Mismatch(_))
    ));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_wrong_schema_is_a_mismatch_and_a_missing_directory_is_not_serving() {
    let dir = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&dir);

    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA + 1),
        Err(AttachError::Mismatch(_))
    ));
    assert!(matches!(
        Follower::<Tick>::attach(&dir.join("absent"), SCHEMA),
        Err(AttachError::NotServing)
    ));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn an_attached_follower_drains_what_was_published_after_the_daemon_side_is_gone_then_ends() {
    let dir = scratch();
    let opened = shared(&dir);
    let Opened {
        mut writer,
        ports,
        observer,
    } = opened;
    let mut follower = attach(&dir);
    (0..10).for_each(|id| append(&mut writer, id));
    writer.end_sweep(SweepStats::default());
    writer.close(Ended::Shutdown);
    drop((ports, observer));

    assert_eq!(read_all(&mut follower, 10), (0..10).collect::<Vec<_>>());
    assert!(matches!(follower.next(), Next::Ended(Ended::Shutdown)));
    assert!(fs::symlink_metadata(dir.join("journal")).is_err());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_restart_ends_the_old_follower_and_a_fresh_attach_reads_the_new_empty_journal() {
    let dir = scratch();
    let Opened {
        writer: older,
        ports: _p1,
        observer: _o1,
    } = shared(&dir);
    let mut old = attach(&dir);
    older.close(Ended::Shutdown);
    let Opened {
        mut writer,
        ports: _p2,
        observer: _o2,
    } = shared(&dir);

    assert!(matches!(old.next(), Next::Ended(Ended::Shutdown)));
    let mut fresh = attach(&dir);
    assert!(matches!(fresh.next(), Next::Idle));
    publish(&mut writer, 5);
    assert_eq!(read_all(&mut fresh, 1), [5]);
    assert!(matches!(old.next(), Next::Ended(Ended::Shutdown)));
    drop(writer);
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_killed_daemon_is_noticed_as_gone_within_a_park_period_and_attach_fails_until_a_restart() {
    let dir = scratch();
    let daemon = spawn_child("daemon", &dir);
    let mut follower = Follower::<Tick>::attach(&dir, SCHEMA).unwrap();
    follower.cursor = 0;
    assert_eq!(read_all(&mut follower, THREE as u64), [0, 1, 2]);
    signal(&daemon, libc::SIGKILL);
    let killed = Instant::now();

    let gone = loop {
        match follower.park() {
            Parked::Gone => break killed.elapsed(),
            _ => assert!(killed.elapsed() < DEADLINE, "never noticed"),
        }
    };

    assert!(gone < GONE_LIMIT, "{gone:?}");
    assert!(matches!(follower.next(), Next::Gone));
    drop(daemon);
    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA),
        Err(AttachError::NotServing)
    ));
    let _restarted = spawn_child("daemon", &dir);
    assert!(Follower::<Tick>::attach(&dir, SCHEMA).is_ok());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn attaching_when_serving_waits_for_a_daemon_that_starts_later_and_reports_a_mismatch_at_once() {
    let dir = scratch();
    let (attached, waiting) = mpsc::channel();
    {
        let dir = dir.clone();
        thread::spawn(move || {
            let _ = attached.send(Follower::<Tick>::attach_when_serving(&dir, SCHEMA).map(|_| ()));
        });
    }
    thread::sleep(2 * SETTLE);
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&dir);

    assert!(waiting.recv_timeout(DEADLINE).unwrap().is_ok());
    assert!(matches!(
        Follower::<Tick>::attach_when_serving(&dir, SCHEMA + 1),
        Err(AttachError::Mismatch(_))
    ));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_polling_follower_learns_a_killed_daemon_from_next_within_a_park_period_of_idle_polling() {
    let dir = scratch();
    let daemon = spawn_child("daemon", &dir);
    let mut follower = Follower::<Tick>::attach(&dir, SCHEMA).unwrap();
    follower.cursor = 0;
    assert_eq!(read_all(&mut follower, THREE as u64), [0, 1, 2]);
    signal(&daemon, libc::SIGKILL);
    let killed = Instant::now();

    let gone = loop {
        if matches!(follower.next(), Next::Gone) {
            break killed.elapsed();
        }
        assert!(killed.elapsed() < DEADLINE, "never noticed");
    };

    assert!(gone < GONE_LIMIT, "{gone:?}");
    drop(daemon);
    let _ = fs::remove_dir_all(&dir);
}

mod large_in_the_file {
    use super::*;

    const LARGE: usize = 40 * 1024;

    #[test]
    fn a_large_update_is_copied_from_the_shared_file_while_the_writer_keeps_publishing() {
        let dir = scratch();
        let Opened {
            mut writer,
            ports: _ports,
            observer: _observer,
        } = shared(&dir);
        let mut follower = attach(&dir);
        writer.put(&vec![9; LARGE], Tick(1), 1);
        writer.end_sweep(SweepStats::default());

        let Next::Event(event) = follower.next() else {
            panic!("an event");
        };
        let len = event.len;
        let mut payload = vec![0; len];

        assert_eq!(len, LARGE);
        assert_eq!(follower.copy(0..len, &mut payload), Copied::Whole);
        assert!(payload.iter().all(|byte| *byte == 9));
        let _ = fs::remove_dir_all(&dir);
    }
}
