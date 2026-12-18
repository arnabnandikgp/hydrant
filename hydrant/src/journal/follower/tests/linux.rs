use {
    crate::{
        journal::{
            AttachError, Copied, Ended, Follower, JournalConfig, Next, Opened, Parked, Plain,
            Share, SweepStats, Why, Writer,
            arm::{ARMED, DISARM_AFTER, UNARMED, state},
            bell::{ARMED_AT, tag},
            follower::{
                Spare, Transport, Width,
                geometry::{LARGE_AT_AT, SEGMENT_BYTES_AT},
                same_box::SameBox,
            },
            open,
        },
        ring::{
            reader::PARK,
            toy::{Spawned, TempPath, spawn},
        },
    },
    std::{
        cell::RefCell,
        env, fs,
        fs::{File, OpenOptions},
        io::{self, BufRead, BufReader, Write},
        os::{
            fd::{AsRawFd, FromRawFd, OwnedFd},
            unix::fs::{FileExt, MetadataExt, symlink},
        },
        path::{Path, PathBuf},
        process::{self, ChildStdout, Command, Stdio},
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
const PAGE: usize = 4096;
const CHASERS: usize = 3;
const CHASED_CYCLES: usize = 40;
/// Publishes one after the other with no pause, more than the run after which the writer disarms: a follower that keeps up reads through them without parking.
const CHASED_RUN: usize = DISARM_AFTER as usize + 500;
/// Publishes far enough apart that every follower parks before each.
const CHASED_PACED: usize = 40;
const CHASED_PACE: Duration = Duration::from_micros(300);
const CHASED: &str = "chased";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Tick(u64);

// SAFETY: a `u64` newtype is valid for any bits
unsafe impl Plain for Tick {}

static SCRATCH: AtomicU32 = AtomicU32::new(0);

fn scratch() -> TempPath {
    TempPath::new(&format!("follower-{}", SCRATCH.fetch_add(1, Relaxed)))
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

/// The arming of the bell, with the count of its armings above its state.
fn bell_arming(dir: &Path) -> u64 {
    word_at(&File::open(dir.join(BELL)).unwrap(), ARMED_AT)
}

fn wait_for_arming(dir: &Path, wanted: u64) {
    let deadline = Instant::now() + DEADLINE;
    while state(bell_arming(dir)) != wanted {
        assert!(Instant::now() < deadline, "the bell never reached {wanted}");
        thread::sleep(POLL);
    }
}

fn wait_for_tag(dir: &Path) {
    let deadline = Instant::now() + DEADLINE;
    while bell_word(dir) == 0 {
        assert!(Instant::now() < deadline, "no follower parked");
        thread::sleep(POLL);
    }
}

fn signal(child: &Spawned, signal: libc::c_int) {
    // SAFETY: `kill` takes a process id and a signal number, and the child is ours and not yet reaped
    assert_eq!(unsafe { libc::kill(child.id() as libc::pid_t, signal) }, 0);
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

fn spawn_child(role: &str, dir: &Path) -> Spawned {
    let mut child = spawn(
        Command::new(env::current_exe().unwrap())
            .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
            .env(ROLE, role)
            .env(DIR, dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped()),
    );
    let lines = child_lines(child.stdout.take().unwrap());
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
        "closer" => closer(&dir),
        "chaser" => chaser(&dir),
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

/// What a chaser read and how it slept, once it read its first event: a park that timed out while the daemon published slept through a publish.
struct Chased {
    events: u64,
    timed_out: u64,
}

// follows the journal to its end, parking whenever it is idle, and leaves what it counted in a file beside the journal
fn chaser(dir: &Path) {
    let mut follower = attach(dir);
    announce_ready();
    let mut chased = Chased {
        events: 0,
        timed_out: 0,
    };
    loop {
        match follower.next() {
            Next::Event(_) => chased.events += 1,
            Next::Idle => {
                let timed_out = follower.park() == Parked::TimedOut;
                chased.timed_out += u64::from(timed_out && chased.events > 0);
            }
            Next::Ended(_) | Next::Gone => break,
            _ => {}
        }
    }
    let Chased { events, timed_out } = chased;
    let written = dir.join(format!("{CHASED}.{}.tmp", process::id()));
    fs::write(&written, format!("{events} {timed_out}")).unwrap();
    fs::rename(&written, dir.join(format!("{CHASED}.{}", process::id()))).unwrap();
}

fn chased_by(dir: &Path, child: &Spawned) -> Chased {
    let left = dir.join(format!("{CHASED}.{}", child.id()));
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Ok(counted) = fs::read_to_string(&left) {
            let mut counts = counted.split(' ').map(|count| count.parse().unwrap());
            return Chased {
                events: counts.next().unwrap(),
                timed_out: counts.next().unwrap(),
            };
        }
        assert!(Instant::now() < deadline, "a chaser never read the ending");
        thread::sleep(POLL);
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

// a daemon that, once told to, publishes its last events, shuts the journal down and exits
fn closer(dir: &Path) {
    let Opened {
        mut writer,
        ports,
        observer,
    } = shared(dir);
    announce_ready();
    io::stdin().read_line(&mut String::new()).unwrap();
    (0..THREE as u64).for_each(|id| append(&mut writer, id));
    writer.end_sweep(SweepStats::default());
    writer.close(Ended::Shutdown);
    drop((ports, observer));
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
}

#[test]
fn the_writer_disarms_after_a_killed_follower_and_the_next_follower_to_park_is_still_woken() {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    if state(bell_arming(&dir)) != UNARMED {
        return;
    }
    let killed = spawn_child("parker", &dir);
    wait_for_arming(&dir, ARMED);
    signal(&killed, libc::SIGKILL);
    drop(killed);

    (0..=u64::from(DISARM_AFTER)).for_each(|id| publish(&mut writer, id));
    assert_eq!(state(bell_arming(&dir)), UNARMED);

    let mut follower = attach(&dir);
    while !matches!(follower.next(), Next::Idle) {}
    let pump = thread::spawn(move || {
        thread::sleep(Duration::from_millis(5));
        publish(&mut writer, u64::from(DISARM_AFTER) + 1);
        writer
    });
    let started = Instant::now();
    assert_eq!(follower.park(), Parked::Woken);
    assert!(started.elapsed() < WAKE_LIMIT, "{:?}", started.elapsed());
    assert_eq!(state(bell_arming(&dir)), ARMED);
    drop(pump.join().unwrap());
}

#[test]
fn no_publish_is_slept_through_by_followers_of_other_processes_that_park_after_every_run_the_writer_disarms_in()
 {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let started_unarmed = state(bell_arming(&dir)) == UNARMED;
    let chasers: Vec<_> = (0..CHASERS).map(|_| spawn_child("chaser", &dir)).collect();
    let (mut id, mut longest_pause) = (0, Duration::ZERO);
    let mut last = Instant::now();
    let mut publish_next = |writer: &mut Writer<Tick>| {
        publish(writer, id);
        id += 1;
        longest_pause = longest_pause.max(last.elapsed());
        last = Instant::now();
    };

    for _ in 0..CHASED_CYCLES {
        (0..CHASED_RUN).for_each(|_| publish_next(&mut writer));
        for _ in 0..CHASED_PACED {
            thread::sleep(CHASED_PACE);
            publish_next(&mut writer);
        }
    }
    let armings = bell_arming(&dir) >> 2;
    writer.close(Ended::Shutdown);

    let published = (CHASED_CYCLES * (CHASED_RUN + CHASED_PACED)) as u64;
    for chaser in &chasers {
        let chased = chased_by(&dir, chaser);
        assert!(chased.events > 0 && chased.events <= published);
        // a writer the machine held up for half a park period may have let a park time out by itself
        assert!(
            chased.timed_out == 0 || longest_pause >= PARK / 2,
            "{} parks slept through a publish",
            chased.timed_out
        );
    }
    assert!(!started_unarmed || armings > 1, "{armings} armings");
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
        let (dir, stop) = (dir.to_path_buf(), Arc::clone(&stop));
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
}

fn refused(result: std::io::Result<File>) -> Option<i32> {
    result.err().and_then(|error| error.raw_os_error())
}

#[test]
fn a_client_cannot_write_the_control_mapping_nor_reopen_the_journal_for_writing() {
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
    let journal = dir.join("journal");
    let both = OpenOptions::new().read(true).write(true).open(&journal);
    assert_eq!(refused(both), Some(libc::EACCES));
    let write_only = OpenOptions::new().write(true).open(&journal);
    assert_eq!(refused(write_only), Some(libc::EACCES));
}

#[test]
fn a_read_only_descriptor_of_the_journal_can_be_neither_mapped_for_writing_nor_resized() {
    let dir = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&dir);
    let journal = File::open(dir.join("journal")).unwrap();

    // SAFETY: a shared mapping of an open descriptor is asked for, and failing is the point of the call
    let mapped = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            PAGE,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_SHARED,
            journal.as_raw_fd(),
            0,
        )
    };

    assert_eq!(mapped, libc::MAP_FAILED);
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::EACCES)
    );
    assert!(journal.write_all_at(&[1], 0).is_err());
    assert!(journal.set_len(0).is_err());
}

fn seals_of(file: &File) -> libc::c_int {
    // SAFETY: the descriptor is open, and the call only reads its seals
    unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GET_SEALS) }
}

#[test]
fn the_journal_is_read_only_and_the_bell_writable_for_their_owner_alone_and_no_seal_can_be_added() {
    const SIZE_AND_SEALS: libc::c_int = libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_SEAL;
    let dir = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&dir);

    for (name, mode) in [("journal", 0o400), (BELL, 0o600)] {
        let file = File::open(dir.join(name)).unwrap();
        assert_eq!(file.metadata().unwrap().mode() & 0o7777, mode, "{name}");
        assert_eq!(seals_of(&file), SIZE_AND_SEALS, "{name}");
        // SAFETY: the descriptor is open, and failing is the point of the call
        let added = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_ADD_SEALS, libc::F_SEAL_WRITE) };
        assert_eq!(added, -1, "{name}");
    }
}

#[test]
fn the_writer_still_appends_and_a_follower_still_parks_after_the_files_lost_their_write_access() {
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let mut follower = attach(&dir);

    publish(&mut writer, 0);
    let parker = thread::spawn(move || {
        assert_eq!(read_all(&mut follower, 1), [0]);
        let parked = follower.park();
        (follower, parked)
    });
    wait_for_tag(&dir);
    publish(&mut writer, 1);

    let (mut follower, parked) = parker.join().unwrap();
    assert_eq!(parked, Parked::Woken);
    assert_eq!(read_all(&mut follower, 1), [1]);
    drop(writer);
}

fn word_at(file: &File, at: usize) -> u64 {
    let mut word = [0; 8];
    file.read_exact_at(&mut word, at as u64).unwrap();
    u64::from_le_bytes(word)
}

#[test]
fn a_follower_maps_the_journal_only_up_to_its_large_area_and_reads_a_large_update_past_it() {
    const MARK: u8 = 0xA7;
    const LARGE: usize = 100_000;
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = shared(&dir);
    let journal = File::open(dir.join("journal")).unwrap();
    let large_at = word_at(&journal, LARGE_AT_AT);
    let mut follower = attach(&dir);

    assert_eq!(follower.transport.mapped_bytes() as u64, large_at);
    assert!(large_at < journal.metadata().unwrap().len());

    writer.put(&[MARK; LARGE], Tick(1), 1);
    writer.end_sweep(SweepStats::default());
    let Next::Event(event) = follower.next() else {
        panic!("a large event")
    };
    let len = event.len;
    let mut payload = vec![0; len];
    assert_eq!(follower.copy(0..len, &mut payload), Copied::Whole);
    assert_eq!(payload, [MARK; LARGE]);
    drop(writer);
}

/// The default journal of `hydrant-solana` at a tenth: its 10 GiB budget makes segments of 32 MiB, twice the 16 MiB slots of its 10 MiB accounts, and a budget of 1 GiB makes segments of 4 MiB, twice the 2 MiB slots of updates of 1 MiB.
#[test]
fn a_journal_with_segments_larger_than_its_largest_slot_bounds_its_payloads_by_the_slot() {
    const SEGMENTED_BUDGET: usize = 1 << 30;
    const UPDATE: usize = 1 << 20;
    const SLOT: usize = 2 << 20;
    const SEGMENT: u64 = 4 << 20;
    const MARK: u8 = 0x5A;
    let dir = scratch();
    let Opened {
        mut writer,
        ports: _ports,
        observer: _observer,
    } = open::<Tick>(JournalConfig {
        budget: SEGMENTED_BUDGET,
        largest_update: UPDATE,
        open_drafts: 1,
        share: Some(Share {
            dir: dir.to_path_buf(),
            schema: SCHEMA,
        }),
        ..JournalConfig::default()
    })
    .unwrap();
    let journal = File::open(dir.join("journal")).unwrap();
    let mut follower = attach(&dir);

    writer.put(&vec![MARK; SLOT], Tick(1), 1);
    writer.end_sweep(SweepStats::default());
    let Next::Event(event) = follower.next() else {
        panic!("an update")
    };
    let len = event.len;
    let mut payload = Vec::new();

    assert_eq!(word_at(&journal, SEGMENT_BYTES_AT), SEGMENT);
    assert_eq!(follower.largest_payload(), SLOT);
    assert_eq!(len, SLOT);
    assert_eq!(follower.copy_into(0..len, &mut payload), Copied::Whole);
    assert!(payload.iter().all(|byte| *byte == MARK));
    drop(writer);
}

fn memfd(name: &std::ffi::CStr, len: u64) -> File {
    // SAFETY: the name is a NUL-terminated string and the flags are valid
    let fd = unsafe { libc::memfd_create(name.as_ptr(), libc::MFD_ALLOW_SEALING) };
    // SAFETY: `fd` was just returned by `memfd_create` and nothing else owns it
    let file = File::from(unsafe { OwnedFd::from_raw_fd(fd) });
    file.set_len(len).unwrap();
    file
}

fn beside_the_journal_of(served: &Path, bell: &str) -> TempPath {
    let dir = scratch();
    fs::create_dir_all(&dir).unwrap();
    symlink(
        fs::read_link(served.join("journal")).unwrap(),
        dir.join("journal"),
    )
    .unwrap();
    symlink(bell, dir.join(BELL)).unwrap();
    dir
}

#[test]
fn a_bell_that_could_shrink_under_its_mapping_is_a_mismatch() {
    let served = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&served);
    let unsealed = memfd(c"unsealed-bell", PAGE as u64);
    let target = format!("/proc/{}/fd/{}", process::id(), unsealed.as_raw_fd());
    let dir = beside_the_journal_of(&served, &target);

    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA),
        Err(AttachError::Mismatch(Why::Unsealed))
    ));
}

#[test]
fn a_bell_of_another_process_is_never_paired_with_the_journal() {
    let served = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&served);
    let dir = beside_the_journal_of(&served, "/proc/1/fd/0");

    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA),
        Err(AttachError::NotServing)
    ));
}

#[test]
fn a_journal_that_could_shrink_under_its_mapping_is_a_mismatch() {
    let dir = scratch();
    fs::create_dir_all(&dir).unwrap();
    let unsealed = memfd(c"unsealed", UNSEALED_BYTES);
    let target = format!("/proc/{}/fd/{}", process::id(), unsealed.as_raw_fd());
    symlink(target, dir.join("journal")).unwrap();

    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA),
        Err(AttachError::Mismatch(_))
    ));
}

#[test]
fn a_short_journal_that_could_still_shrink_is_refused_for_its_seal_before_it_is_measured() {
    let dir = scratch();
    fs::create_dir_all(&dir).unwrap();
    let unsealed = memfd(c"unsealed-short", PAGE as u64);
    let target = format!("/proc/{}/fd/{}", process::id(), unsealed.as_raw_fd());
    symlink(target, dir.join("journal")).unwrap();

    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA),
        Err(AttachError::Mismatch(Why::Unsealed))
    ));
}

#[test]
fn a_short_bell_that_could_still_shrink_is_refused_for_its_seal_before_it_is_measured() {
    let served = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&served);
    let unsealed = memfd(c"unsealed-short-bell", 0);
    let target = format!("/proc/{}/fd/{}", process::id(), unsealed.as_raw_fd());
    let dir = beside_the_journal_of(&served, &target);

    assert!(matches!(
        Follower::<Tick>::attach(&dir, SCHEMA),
        Err(AttachError::Mismatch(Why::Unsealed))
    ));
}

// the same descriptor, reached through a `..` that the kernel resolves and a strict reading of the link refuses
fn through_a_parent(link: &Path) -> String {
    let target = fs::read_link(link).unwrap();
    let descriptor = target.file_name().unwrap().to_str().unwrap();
    format!("/proc/{}/fd/../fd/{descriptor}", process::id())
}

#[test]
fn a_link_that_is_more_than_a_descriptor_of_a_process_is_a_mismatch_for_the_journal_and_for_the_bell()
 {
    let served = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&served);
    let (journal, bell) = (served.join("journal"), served.join(BELL));
    let bell_target = fs::read_link(&bell).unwrap();
    let loose_bell = beside_the_journal_of(&served, &through_a_parent(&bell));
    let loose_journal = scratch();
    fs::create_dir_all(&loose_journal).unwrap();
    symlink(through_a_parent(&journal), loose_journal.join("journal")).unwrap();
    symlink(&bell_target, loose_journal.join(BELL)).unwrap();

    assert!(File::open(loose_journal.join("journal")).is_ok());
    for dir in [&loose_bell, &loose_journal] {
        assert!(matches!(
            Follower::<Tick>::attach(dir, SCHEMA),
            Err(AttachError::Mismatch(Why::Link))
        ));
    }
}

#[test]
fn a_bell_that_its_link_no_longer_names_is_not_paired_with_the_journal() {
    let served = scratch();
    let Opened {
        ports: _ports,
        observer: _observer,
        writer: _writer,
    } = shared(&served);
    let bell = served.join(BELL);
    let opened_as = fs::read_link(&bell).unwrap();
    let successor = memfd(c"successor-bell", PAGE as u64);
    let replaced = scratch();
    fs::create_dir_all(&replaced).unwrap();
    let target = format!("/proc/{}/fd/{}", process::id(), successor.as_raw_fd());
    symlink(target, replaced.join(BELL)).unwrap();
    let pairs = |link: &Path| SameBox::pairs_the_bell_at(link, &opened_as, process::id());

    assert!(matches!(pairs(&bell), Ok(true)));
    assert!(matches!(pairs(&replaced.join(BELL)), Ok(false)));
}

fn linking(journal: &Path, bell: &Path) -> TempPath {
    let dir = scratch();
    fs::create_dir_all(&dir).unwrap();
    symlink(journal, dir.join("journal")).unwrap();
    symlink(bell, dir.join(BELL)).unwrap();
    dir
}

#[test]
fn a_journal_is_never_paired_with_the_bell_of_the_one_its_process_served_after_it() {
    let served = scratch();
    let _earlier = shared(&served);
    let earlier = (
        fs::read_link(served.join("journal")).unwrap(),
        fs::read_link(served.join(BELL)).unwrap(),
    );
    let _later = shared(&served);
    let later_bell = fs::read_link(served.join(BELL)).unwrap();
    let still_paired = linking(&earlier.0, &earlier.1);
    let crossed = linking(&earlier.0, &later_bell);

    let (before, after) = (attach(&still_paired), attach(&served));
    assert!(before.generation() != 0 && after.generation() != 0);
    assert_ne!(before.generation(), after.generation());
    assert!(matches!(
        Follower::<Tick>::attach(&crossed, SCHEMA),
        Err(AttachError::NotServing)
    ));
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
}

#[test]
fn attaching_when_serving_waits_for_a_daemon_that_starts_later_and_reports_a_mismatch_at_once() {
    let dir = scratch();
    let (attached, waiting) = mpsc::channel();
    {
        let dir = dir.to_path_buf();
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
    }
}

/// The journal of a spawned daemon that publishes its last events, shuts down and exits between the follower's load of the head and its question whether the daemon exited.
struct ExitsWhenAsked {
    same_box: SameBox,
    daemon: RefCell<Option<Spawned>>,
}

impl Transport for ExitsWhenAsked {
    fn load(&self, at: usize, width: Width) -> u64 {
        self.same_box.load(at, width)
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        self.same_box.copy(at, out)
    }

    fn park(&self, seen: u64) -> Parked {
        self.same_box.park(seen)
    }

    fn gone(&self) -> bool {
        if let Some(mut daemon) = self.daemon.take() {
            writeln!(daemon.stdin.as_mut().unwrap()).unwrap();
            assert!(daemon.wait().unwrap().success());
        }
        self.same_box.gone()
    }
}

#[test]
fn a_daemon_that_exited_after_its_last_events_and_its_shutdown_is_read_to_the_end_by_a_follower_that_saw_it_exit()
 {
    let dir = scratch();
    let daemon = RefCell::new(Some(spawn_child("closer", &dir)));
    let same_box = SameBox::open(&dir).unwrap();
    let mut follower =
        Follower::<Tick, _>::over(ExitsWhenAsked { same_box, daemon }, SCHEMA).unwrap();
    thread::sleep(PARK);

    assert!(matches!(follower.next(), Next::Idle));

    for id in 0..THREE as u64 {
        assert!(matches!(follower.next(), Next::Event(event) if event.meta.0 == id));
    }
    assert!(matches!(follower.next(), Next::Ended(Ended::Shutdown)));
    assert!(follower.transport.same_box.gone());
}
