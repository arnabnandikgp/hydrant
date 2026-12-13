use {
    super::{
        exporter::Exporter,
        handshake::{Challenge, Endpoint, Hello, Landing, Offer, Proof, Refusal, Start},
        port::Port,
        proof,
        remote::{Moving, Remote, SETTLE_WITHIN, Unstarted},
        seats::Token,
        test_address,
    },
    crate::{
        ConnectError, Counters, Pace, Secret, SeekError, Snapshot, Stop, landing::Payloads,
        testing::TempPath,
    },
    hydrant::journal::{
        Copied, JournalConfig, Next, Opened, Plain, Schema, Source, SweepStats, Writer, open,
    },
    std::{
        fs,
        io::{self, Read, Write},
        mem,
        net::{SocketAddr, TcpListener, TcpStream},
        path::Path,
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
};

const SCHEMA: u64 = 0x5EA7;
const LARGEST_UPDATE: usize = 64 << 10;
const RESHAPED_BUDGET: usize = 64 << 20;
const FIRST: u64 = 2;
const WRITTEN_AT_FIRST: u64 = 8;
const WRITTEN_LATER: u64 = 8;
const ONE_SEAT: usize = 1;
const TWO_SEATS: usize = 2;
const CUT_AFTER: Duration = Duration::from_secs(1);
const CUT_SLACK: Duration = Duration::from_secs(1);
const NEVER_CUT: Duration = Duration::from_secs(600);
const PATIENCE: Duration = Duration::from_secs(20);
const SETTLE: Duration = Duration::from_millis(1);
const LINGER: Duration = Duration::from_millis(150);
const NO_LINGER: Duration = Duration::ZERO;
const MTU: u32 = 3;
const SECRET_BYTE: u8 = 0x5a;
const ROUNDS: u32 = 200;
const PARKED_AFTER: Duration = Duration::from_millis(2);
const REST: u32 = 20;
const PROMPT: Duration = Duration::from_millis(5);
const QUIET: Duration = Duration::from_millis(500);
const BUSY: Duration = Duration::from_millis(100);
const UNDER_LOAD: Duration = Duration::from_millis(200);
const STOP_WITHIN: Duration = Duration::from_secs(2);
const STOP_PATIENCE: Duration = Duration::from_secs(5);
const ACCOUNT_BUDGET: usize = 10 << 30;
const ACCOUNT: usize = 10 << 20;
const ACCOUNT_SLOT: usize = 16 << 20;
const ACCOUNT_RING: u64 = 64 << 20;
const ACCOUNT_BYTE: u8 = 0xc3;
const BURST: u64 = 160;
const BEFORE_THE_END: Duration = Duration::from_millis(50);
const FILLING_UPDATE: usize = 4 << 10;
const OVERFILL: u64 = 300;
const FILL_ROUNDS: u32 = 100;

#[derive(Clone, Copy)]
#[repr(C)]
struct Id(u64);

// SAFETY: a repr(C) struct of one integer holds no pointer and is valid for every bit pattern
unsafe impl Plain for Id {}

impl Schema for Id {
    const SCHEMA: u64 = SCHEMA;
}

/// A journal written here and an exporter of one seat over it, serving on its own thread.
struct Served {
    writer: Writer<Id>,
    written: u64,
    addr: SocketAddr,
    secret: Option<Secret>,
    stop: Stop,
    counters: Counters,
    serving: Option<JoinHandle<io::Result<()>>>,
    /// Last, so that it is removed after the writer, which unlinks what it shared there, has dropped.
    dir: TempPath,
}

impl Served {
    fn on_one_seat(name: &str, secret: Option<&Secret>, replaced_within: Duration) -> Self {
        Self::lingering(name, secret, replaced_within, NO_LINGER)
    }

    /// As `on_one_seat`, over an exporter that keeps a closed reader's queue pair for `linger` before it destroys it.
    fn lingering(
        name: &str,
        secret: Option<&Secret>,
        replaced_within: Duration,
        linger: Duration,
    ) -> Self {
        let config = JournalConfig::sized_for(LARGEST_UPDATE, 1);
        Self::serving(name, config, secret, replaced_within, linger, ONE_SEAT)
    }

    /// As `on_one_seat`, over a journal of `config`.
    fn sized(name: &str, config: JournalConfig) -> Self {
        Self::serving(name, config, None, NEVER_CUT, NO_LINGER, ONE_SEAT)
    }

    /// As `on_one_seat`, with `seats` seats.
    fn seating(name: &str, seats: usize) -> Self {
        let config = JournalConfig::sized_for(LARGEST_UPDATE, 1);
        Self::serving(name, config, None, NEVER_CUT, NO_LINGER, seats)
    }

    fn serving(
        name: &str,
        config: JournalConfig,
        secret: Option<&Secret>,
        replaced_within: Duration,
        linger: Duration,
        seats: usize,
    ) -> Self {
        let dir = TempPath::new(&format!("rdma-{name}"));
        let writer = journal(&dir, config);
        let binding = Exporter::<Id>::binding(&dir)
            .slot_readers(seats)
            .replaced_within(replaced_within)
            .lingering(linger);
        let binding = match secret {
            Some(secret) => binding.secret(secret),
            None => binding,
        };
        let exporter = binding.bind((test_address(), 0)).unwrap();
        let addr = exporter.local_addr().unwrap();
        let (stop, counters) = (exporter.stopper(), exporter.counters());
        let mut served = Self {
            writer,
            written: 0,
            addr,
            secret: secret.cloned(),
            stop,
            counters,
            serving: None,
            dir,
        };
        served.write(WRITTEN_AT_FIRST);
        served.serving = Some(thread::spawn(move || exporter.serve(Pace::Parking)));
        served
    }

    /// Writes `events` more, one a sweep, and returns the last one's slot.
    fn write(&mut self, events: u64) -> u64 {
        for _ in 0..events {
            self.written += 1;
            let slot = self.written;
            self.writer.put(&slot.to_le_bytes(), Id(slot), slot);
            self.writer.end_sweep(SweepStats::default());
        }
        self.written
    }

    /// Writes one more event, of `payload`, in a sweep of its own.
    fn write_one(&mut self, payload: &[u8]) {
        self.written += 1;
        let slot = self.written;
        self.writer.put(payload, Id(slot), slot);
        self.writer.end_sweep(SweepStats::default());
    }

    /// Starts a connection from the first slot the journal holds whole, on the seat of the reader `replacing` was issued to when it is given.
    fn start(&self, replacing: Option<Token>) -> Result<Remote<Id>, Unstarted> {
        let moving = Moving {
            start: Start::Slot(FIRST),
            replacing,
            continuing: None,
        };
        Remote::start(self.addr, moving, Payloads::Copied, self.secret.clone())
    }

    /// Starts a connection at the head of the journal the directory holds now.
    fn follow(&self) -> Result<Remote<Id>, Unstarted> {
        let moving = Moving {
            start: Start::Head,
            replacing: None,
            continuing: None,
        };
        Remote::start(self.addr, moving, Payloads::Copied, self.secret.clone())
    }

    /// Shares a new journal in the directory and returns the writer of the one it replaces, which runs on until that is dropped.
    fn replace(&mut self, config: JournalConfig) -> Writer<Id> {
        mem::replace(&mut self.writer, journal(&self.dir, config))
    }

    fn seats(&self) -> Snapshot {
        self.counters.snapshot()
    }

    fn seats_when(&self, reached: impl Fn(&Snapshot) -> bool) -> Snapshot {
        let began = Instant::now();
        let mut seats = self.seats();
        while !reached(&seats) && began.elapsed() < PATIENCE {
            thread::sleep(SETTLE);
            seats = self.seats();
        }
        seats
    }
}

impl Drop for Served {
    fn drop(&mut self) {
        self.stop.stop();
        if let Some(serving) = self.serving.take() {
            let _ = serving.join();
        }
    }
}

fn journal(dir: &Path, config: JournalConfig) -> Writer<Id> {
    let Opened { writer, .. } = open::<Id>(config.shared_at(dir, SCHEMA).unwrap()).unwrap();
    writer
}

/// The seats, replacements in flight, stagings and busy refusals of a snapshot.
fn seating(seats: &Snapshot) -> (u64, u64, u64, u64) {
    (seats.seats, seats.replacing, seats.stagings, seats.busy)
}

/// Reads until the event at `last`, and says whether it came before the connection was gone.
fn reads_to(remote: &mut Remote<Id>, last: u64) -> bool {
    let began = Instant::now();
    while began.elapsed() < PATIENCE {
        match remote.next() {
            Next::Event(event) if event.meta.0 == last => return true,
            Next::Event(_) => {}
            Next::Gone | Next::Ended(_) => return false,
            _ => {
                remote.park();
            }
        }
    }
    false
}

/// Reads without parking until the event at `last`, and says how long after `began` it came, when it did.
fn spins_to(remote: &mut Remote<Id>, last: u64, began: Instant) -> Option<Duration> {
    while began.elapsed() < PATIENCE {
        match remote.next() {
            Next::Event(event) if event.meta.0 == last => return Some(began.elapsed()),
            Next::Gone | Next::Ended(_) => return None,
            _ => {}
        }
    }
    None
}

/// Reads without parking until the event at `last`, and returns the longest it waited for an event meanwhile, when the event came.
fn longest_wait_to(remote: &mut Remote<Id>, last: u64) -> Option<Duration> {
    let began = Instant::now();
    let (mut since, mut longest) = (began, Duration::ZERO);
    while began.elapsed() < PATIENCE {
        match remote.next() {
            Next::Event(event) => {
                longest = longest.max(since.elapsed());
                since = Instant::now();
                if event.meta.0 == last {
                    return Some(longest);
                }
            }
            Next::Gone | Next::Ended(_) => return None,
            _ => {}
        }
    }
    None
}

/// How long the threads of this process have run, the calling one aside.
fn others_ran() -> Duration {
    let own = fs::read_link("/proc/thread-self").unwrap();
    let tasks = fs::read_dir("/proc/self/task").unwrap();
    let others = tasks.filter_map(|task| Some(task.ok()?.path()));
    let others = others.filter(|task| task.file_name() != own.file_name());
    let ran = others.filter_map(|task| {
        let stat = fs::read_to_string(task.join("schedstat")).ok()?;
        stat.split_whitespace().next()?.parse::<u64>().ok()
    });
    Duration::from_nanos(ran.sum())
}

/// Reads until the event at `last` and copies its payload, or `None` when the connection was gone first or the copy failed.
fn payload_of(remote: &mut Remote<Id>, last: u64) -> Option<Vec<u8>> {
    let began = Instant::now();
    while began.elapsed() < PATIENCE {
        match remote.next() {
            Next::Event(event) if event.meta.0 == last => {
                let len = event.len;
                let mut payload = Vec::new();
                return (remote.copy_into(0..len, &mut payload) == Copied::Whole)
                    .then_some(payload);
            }
            Next::Event(_) => {}
            Next::Gone | Next::Ended(_) => return None,
            _ => {
                remote.park();
            }
        }
    }
    None
}

/// Binds `addr` again until it is free, and says whether it was before the patience ran out.
fn freed(addr: SocketAddr) -> bool {
    let began = Instant::now();
    while began.elapsed() < STOP_PATIENCE {
        if TcpListener::bind(addr).is_ok() {
            return true;
        }
        thread::sleep(SETTLE);
    }
    false
}

/// Reads until the journal the connection follows ends, and says whether it did before the connection was gone.
fn reads_the_end(remote: &mut Remote<Id>) -> bool {
    let began = Instant::now();
    while began.elapsed() < PATIENCE {
        match remote.next() {
            Next::Ended(_) => return true,
            Next::Gone => return false,
            _ => {
                remote.park();
            }
        }
    }
    false
}

/// Reads until the journal the connection follows ends, and returns the slot of every event read before it, or `None` when the connection was gone first or anything but an event came.
fn reads_every_event_to_the_end(remote: &mut Remote<Id>) -> Option<Vec<u64>> {
    let began = Instant::now();
    let mut slots = Vec::new();
    while began.elapsed() < PATIENCE {
        match remote.next() {
            Next::Event(event) => slots.push(event.meta.0),
            Next::Ended(_) => return Some(slots),
            Next::Idle => {
                remote.park();
            }
            _ => return None,
        }
    }
    None
}

/// Shakes hands as a reader that starts at the head, and hangs up as soon as it has sent where its ring is.
fn hang_up_once_admitted(served: &Served) {
    let hello = Hello {
        schema: SCHEMA,
        endpoint: Endpoint {
            qpn: 1,
            psn: 2,
            gid: Port::carrying(test_address()).unwrap().gid,
            mtu: MTU,
        },
        start: Start::Head,
        replacing: None,
        continuing: None,
        nonce: None,
    };
    let mut stream = TcpStream::connect(served.addr).unwrap();
    stream.write_all(&hello.frame()).unwrap();
    let mut offer = [0; Offer::FRAME];
    stream.read_exact(&mut offer).unwrap();
    assert!(matches!(
        Offer::read(&offer, None).unwrap(),
        Offer::Admitted { .. }
    ));
    let landing = Landing {
        control_at: 0,
        control_rkey: 0,
        ring_at: 0,
        ring_rkey: 0,
    };
    stream.write_all(&landing.frame(None)).unwrap();
}

/// Waits for the connection to be gone, and returns how long that took and the most seats and stagings the exporter showed meanwhile.
fn gone_after(remote: &mut Remote<Id>, served: &Served) -> (Option<Duration>, u64, u64) {
    let began = Instant::now();
    let (mut seats, mut stagings) = (0, 0);
    while began.elapsed() < PATIENCE {
        let shown = served.seats();
        seats = seats.max(shown.seats);
        stagings = stagings.max(shown.stagings);
        match remote.next() {
            Next::Gone => return (Some(began.elapsed()), seats, stagings),
            _ => {
                remote.park();
            }
        }
    }
    (None, seats, stagings)
}

/// A hello and the proof of it, as a caller holding the secret sent them over a handshake it then abandoned.
struct Recorded {
    hello: Vec<u8>,
    proof: Vec<u8>,
}

fn record(served: &Served, secret: &Secret, replacing: Option<Token>) -> Recorded {
    let nonce = proof::claim(Some(secret)).unwrap().unwrap();
    let hello = Hello {
        schema: SCHEMA,
        endpoint: Endpoint {
            qpn: 1,
            psn: 2,
            gid: Port::carrying(test_address()).unwrap().gid,
            mtu: MTU,
        },
        start: Start::Slot(FIRST),
        replacing,
        continuing: None,
        nonce: Some(nonce),
    }
    .frame();
    let mut stream = TcpStream::connect(served.addr).unwrap();
    stream.write_all(&hello).unwrap();
    let mut challenge = [0; Challenge::FRAME];
    stream.read_exact(&mut challenge).unwrap();
    let mut pact = Challenge::read(&challenge, secret, &nonce, &hello).unwrap();
    let proof = Proof::frame(&mut pact);
    stream.write_all(&proof).unwrap();
    let mut offer = [0; Offer::FRAME];
    stream.read_exact(&mut offer).unwrap();
    let admitted = Offer::read(&offer, Some(&mut pact)).unwrap();
    assert!(matches!(admitted, Offer::Admitted { .. }));
    Recorded { hello, proof }
}

/// Says the recorded hello and proof again on a new connection, and returns the exporter's answer.
fn replay(served: &Served, recorded: &Recorded) -> Offer {
    let mut stream = TcpStream::connect(served.addr).unwrap();
    stream.write_all(&recorded.hello).unwrap();
    stream.write_all(&recorded.proof).unwrap();
    let mut challenge = [0; Challenge::FRAME];
    stream.read_exact(&mut challenge).unwrap();
    let mut offer = [0; Offer::FRAME];
    stream.read_exact(&mut offer).unwrap();
    Offer::read(&offer, None).unwrap()
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_copied_token_is_honoured_once_its_reader_is_told_at_once_and_is_cut_at_the_deadline() {
    let mut served = Served::on_one_seat("cut", None, CUT_AFTER);
    let mut old = served.start(None).unwrap();
    let read_at_first = reads_to(&mut old, served.written);
    let settled = served.seats_when(|seats| seats.stagings == 1);

    let mut new = served.start(old.seat).unwrap();
    let both = served.seats_when(|seats| seats.stagings == 2 && seats.replacing == 1);
    let once_more = served.start(old.seat).err();
    let began = Instant::now();
    let sought = old.seek_to(FIRST);
    let learned_after = began.elapsed();
    let newcomer = served.start(None).err();
    let (cut_after, most_seats, most_stagings) = gone_after(&mut old, &served);
    let last = served.write(WRITTEN_LATER);
    let reads_on = reads_to(&mut new, last);
    let left = served.seats_when(|seats| seats.stagings == 1 && seats.busy == 1);

    assert!(read_at_first && reads_on);
    assert_eq!(seating(&settled), (1, 0, 1, 0));
    assert_eq!(seating(&both), (1, 1, 2, 0));
    assert_eq!(both.staging_bytes, 2 * settled.staging_bytes);
    assert!(settled.staging_bytes >= 2 * LARGEST_UPDATE as u64);
    assert!(matches!(once_more, Some(Unstarted::Contested)));
    assert!(matches!(sought, Err(SeekError::Contested)), "{sought:?}");
    assert!(learned_after < SETTLE_WITHIN, "{learned_after:?}");
    assert_eq!((both.contested, left.contested), (0, 2));
    assert!(matches!(
        newcomer,
        Some(Unstarted::Failed(ConnectError::Busy))
    ));
    let cut_after = cut_after.expect("the replaced connection is cut");
    assert!(cut_after < CUT_AFTER + CUT_SLACK, "{cut_after:?}");
    assert_eq!((most_seats, most_stagings), (1, 2));
    assert_eq!(seating(&left), (1, 0, 1, 1));
    assert_eq!(left.staging_bytes, settled.staging_bytes);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_connection_it_replaced_is_not_cut_before_the_deadline_the_exporter_was_given() {
    let served = Served::on_one_seat("uncut", None, CUT_AFTER);
    let mut old = served.start(None).unwrap();
    let _new = served.start(old.seat).unwrap();
    let up = Instant::now();

    let (cut_after, ..) = gone_after(&mut old, &served);

    let cut_after = up
        .elapsed()
        .min(cut_after.expect("the replaced connection is cut"));
    assert!(cut_after + CUT_SLACK / 4 >= CUT_AFTER, "{cut_after:?}");
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_replayed_hello_carrying_a_seated_readers_token_is_refused_and_the_reader_still_seeks() {
    let secret = Secret::from_bytes([SECRET_BYTE; Secret::BYTES]);
    let mut served = Served::on_one_seat("replayed", Some(&secret), NEVER_CUT);
    let mut reader = served.start(None).unwrap();
    let read_at_first = reads_to(&mut reader, served.written);
    let recorded = record(&served, &secret, reader.seat);
    let settled = served.seats_when(|seats| seats.stagings == 1 && seats.replacing == 0);

    let replayed = replay(&served, &recorded);
    let after_replay = served.seats();
    let last = served.write(WRITTEN_LATER);
    let unaffected = reads_to(&mut reader, last);
    let sought = reader.seek_to(FIRST);
    let reads_from_the_slot = reads_to(&mut reader, last);
    let left = served.seats_when(|seats| seats.stagings == 1 && seats.replacing == 0);

    assert!(matches!(replayed, Offer::Refused(Refusal::Unauthenticated)));
    assert!(read_at_first && unaffected && reads_from_the_slot);
    assert!(sought.is_ok(), "{sought:?}");
    for seats in [settled, after_replay, left] {
        assert_eq!(seating(&seats), (1, 0, 1, 0));
    }
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_that_seeks_twice_without_a_pause_waits_out_the_queue_pair_its_first_seek_left() {
    let mut served = Served::lingering("twice", None, NEVER_CUT, LINGER);
    let mut reader = served.start(None).unwrap();
    let read_at_first = reads_to(&mut reader, served.written);
    let settled = served.seats_when(|seats| seats.stagings == 1);

    let first = reader.seek_to(FIRST);
    let began = Instant::now();
    let second = reader.seek_to(FIRST);
    let waited = began.elapsed();
    let last = served.write(WRITTEN_LATER);
    let reads_on = reads_to(&mut reader, last);
    let left = served.seats_when(|seats| seats.stagings == 1 && seats.replacing == 0);

    assert!(first.is_ok() && second.is_ok(), "{first:?} {second:?}");
    assert!(waited >= LINGER / 2 && waited < SETTLE_WITHIN, "{waited:?}");
    assert!(read_at_first && reads_on);
    for seats in [settled, left] {
        assert_eq!(seating(&seats), (1, 0, 1, 0));
    }
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_at_the_head_follows_the_new_journal_though_the_one_admitted_before_it_hung_up() {
    let mut served = Served::lingering("unshared", None, NEVER_CUT, LINGER);
    let mut first = served.follow().unwrap();
    drop(served.replace(JournalConfig::sized_for(LARGEST_UPDATE, 1)));
    let ended = reads_the_end(&mut first);

    hang_up_once_admitted(&served);
    let mut late = served.follow();
    let last = served.write(WRITTEN_LATER);
    let reads_on = late.as_mut().is_ok_and(|late| reads_to(late, last));

    assert!(ended);
    assert!(reads_on, "{:?}", late.err());
    assert_eq!(served.seats().readers, 1);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_at_the_head_of_a_journal_of_another_shape_ends_the_shared_one_and_follows_its_own() {
    let mut served = Served::on_one_seat("reshaped", None, NEVER_CUT);
    let mut first = served.follow().unwrap();
    let reshaped = JournalConfig::sized_for(2 * LARGEST_UPDATE, 1).with_budget(RESHAPED_BUDGET);
    let _still_written = served.replace(reshaped);

    let mut late = served.follow();
    let ended = reads_the_end(&mut first);
    let last = served.write(WRITTEN_LATER);
    let reads_on = late.as_mut().is_ok_and(|late| reads_to(late, last));

    assert!(reads_on, "{:?}", late.err());
    assert!(ended);
    assert_eq!(served.seats_when(|seats| seats.readers == 1).readers, 1);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_at_the_head_of_a_journal_shared_again_in_the_same_shape_follows_it_and_not_the_one_before()
 {
    let mut served = Served::on_one_seat("reshared", None, NEVER_CUT);
    let mut first = served.follow().unwrap();
    let _still_written = served.replace(JournalConfig::sized_for(LARGEST_UPDATE, 1));

    let mut late = served.follow();
    let ended = reads_the_end(&mut first);
    let last = served.write(WRITTEN_LATER);
    let reads_on = late.as_mut().is_ok_and(|late| reads_to(late, last));

    assert!(reads_on, "{:?}", late.as_ref().err());
    assert!(ended);
    assert_ne!(
        late.map(|late| late.generation()).ok(),
        Some(first.generation())
    );
    assert_eq!(served.seats_when(|seats| seats.readers == 1).readers, 1);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_seek_once_the_journal_was_shared_again_is_refused_as_reshared_and_the_reader_reads_on() {
    let mut served = Served::on_one_seat("reshared-seek", None, NEVER_CUT);
    let mut reader = served.start(None).unwrap();
    let read_at_first = reads_to(&mut reader, served.written);
    let mut still_written = served.replace(JournalConfig::sized_for(LARGEST_UPDATE, 1));
    let next = mem::take(&mut served.written) + 1;
    served.write(WRITTEN_AT_FIRST);

    let sought = reader.seek_to(FIRST);
    still_written.put(&next.to_le_bytes(), Id(next), next);
    still_written.end_sweep(SweepStats::default());
    let reads_on = reads_to(&mut reader, next);
    let anew = served.follow().map(|anew| anew.generation()).ok();

    assert!(read_at_first && reads_on);
    assert!(matches!(sought, Err(SeekError::Reshared)), "{sought:?}");
    assert!(anew.is_some_and(|anew| anew != reader.generation()));
    assert_eq!(seating(&served.seats()), (1, 0, 1, 0));
}

#[test]
#[ignore = "needs an RDMA device"]
fn the_counters_show_no_reader_once_the_exporter_returned_with_one_still_connected() {
    let mut served = Served::on_one_seat("parted", None, NEVER_CUT);
    let mut reader = served.start(None).unwrap();
    let read = reads_to(&mut reader, served.written);
    let serving = served.seats_when(|seats| seats.readers == 1 && seats.events > 0);

    served.stop.stop();
    let returned = served.serving.take().map(JoinHandle::join);
    let parted = served.seats();

    assert!(read && matches!(returned, Some(Ok(Ok(())))));
    assert_eq!((serving.readers, parted.readers), (1, 0));
    assert!(parted.events >= serving.events && serving.events > 0);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_parked_exporter_whose_only_reader_started_from_a_slot_wakes_when_the_journal_moves() {
    let mut served = Served::on_one_seat("slot-wake", None, NEVER_CUT);
    let mut reader = served.start(None).unwrap();
    let caught_up = reads_to(&mut reader, served.written);

    let mut delays = Vec::new();
    for round in 0..ROUNDS {
        thread::sleep(PARKED_AFTER + Duration::from_millis(u64::from(round % REST)));
        let began = Instant::now();
        let last = served.write(1);
        delays.extend(spins_to(&mut reader, last, began));
    }
    delays.sort();

    assert!(caught_up);
    assert_eq!(delays.len(), ROUNDS as usize);
    let nine_in_ten = delays[delays.len() * 9 / 10];
    assert!(nine_in_ten < PROMPT, "{nine_in_ten:?}");
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_parked_exporter_whose_readers_started_from_slots_of_two_journals_wakes_when_the_newer_one_moves()
 {
    let mut served = Served::seating("slot-wake-newer", TWO_SEATS);
    let mut older = served.start(None).unwrap();
    let older_caught_up = reads_to(&mut older, served.written);
    let _still_written = served.replace(JournalConfig::sized_for(LARGEST_UPDATE, 1));
    served.written = 0;
    served.write(WRITTEN_AT_FIRST);
    let mut newer = served.start(None).unwrap();
    let caught_up = reads_to(&mut newer, served.written);

    let mut delays = Vec::new();
    for round in 0..ROUNDS {
        thread::sleep(PARKED_AFTER + Duration::from_millis(u64::from(round % REST)));
        let began = Instant::now();
        let last = served.write(1);
        delays.extend(spins_to(&mut newer, last, began));
    }
    delays.sort();

    assert!(older_caught_up && caught_up);
    assert_eq!(delays.len(), ROUNDS as usize);
    let nine_in_ten = delays[delays.len() * 9 / 10];
    assert!(nine_in_ten < PROMPT, "{nine_in_ten:?}");
}

#[test]
#[ignore = "needs an RDMA device"]
fn the_exporter_stages_nothing_more_once_the_last_reader_at_the_head_left() {
    let mut served = Served::on_one_seat("head-left", None, NEVER_CUT);
    let mut reader = served.follow().unwrap();
    let last = served.write(WRITTEN_LATER);
    let read = reads_to(&mut reader, last);

    drop(reader);
    let left = served.seats_when(|seats| seats.readers == 0);
    served.write(WRITTEN_LATER);
    thread::sleep(BUSY);
    let after = served.seats();

    assert!(read);
    assert_eq!(left.readers, 0);
    assert_eq!(left.events, WRITTEN_LATER);
    assert_eq!(after.events, left.events);
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_parked_exporter_whose_only_reader_started_from_a_slot_sleeps_while_nothing_is_written() {
    let served = Served::on_one_seat("slot-sleep", None, NEVER_CUT);
    let mut reader = served.start(None).unwrap();
    let caught_up = reads_to(&mut reader, served.written);
    thread::sleep(PARKED_AFTER);

    let before = others_ran();
    thread::sleep(QUIET);
    let ran = others_ran() - before;

    assert!(caught_up);
    assert!(ran < BUSY, "{ran:?}");
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_at_the_head_takes_every_event_of_a_closed_journal_before_its_end_when_the_exporter_finishes()
 {
    let mut served = Served::on_one_seat("finished", None, NEVER_CUT);
    let mut reader = served.follow().unwrap();
    let first = served.written + 1;

    served.stop.finish();
    thread::sleep(BEFORE_THE_END);
    let last = served.write(BURST);
    drop(served.replace(JournalConfig::sized_for(LARGEST_UPDATE, 1)));
    let read = reads_every_event_to_the_end(&mut reader);
    let returned = served.serving.take().map(JoinHandle::join);

    assert_eq!(read, Some((first..=last).collect()));
    assert!(matches!(returned, Some(Ok(Ok(())))));
}

/// A reader's ring holds 1 MiB, which 300 updates of 4 KiB overfill: the exporter waits for the reader to consume, asking the device how much it did, and has to hear the answer though the journal is still. The reader reads the whole ring before the exporter can send the rest, and so waits on it once in each round.
#[test]
#[ignore = "needs an RDMA device"]
fn a_parked_exporter_sends_the_rest_at_once_when_a_reader_consumes_the_ring_it_filled() {
    let mut served = Served::on_one_seat("full-ring", None, NEVER_CUT);
    let mut reader = served.follow().unwrap();
    let payload = [SECRET_BYTE; FILLING_UPDATE];

    let mut waits = Vec::new();
    for round in 0..FILL_ROUNDS {
        for _ in 0..OVERFILL {
            served.write_one(&payload);
        }
        thread::sleep(PARKED_AFTER + Duration::from_millis(u64::from(round % REST)));
        waits.extend(longest_wait_to(&mut reader, served.written));
    }
    waits.sort();

    assert_eq!(waits.len(), FILL_ROUNDS as usize);
    let nine_in_ten = waits[waits.len() * 9 / 10];
    assert!(nine_in_ten < PROMPT, "{nine_in_ten:?}");
}

/// Stops an exporter while events of `payload` are written without a pause, and says how many events it had counted by then and how long it took to return.
fn stops_under_load(name: &str, payload: &[u8]) -> (u64, Duration) {
    let mut served = Served::on_one_seat(name, None, NEVER_CUT);
    let mut reader = served.follow().unwrap();
    let serving = served.serving.take().unwrap();

    let stopped = thread::scope(|scope| {
        scope.spawn(|| reads_the_end(&mut reader));
        let began = Instant::now();
        while began.elapsed() < UNDER_LOAD {
            served.write_one(payload);
        }
        let counted = served.seats().events;
        let stopped = Instant::now();
        served.stop.stop();
        while !serving.is_finished() && stopped.elapsed() < STOP_PATIENCE {
            served.write_one(payload);
        }
        (counted, stopped.elapsed())
    });

    assert!(matches!(serving.join(), Ok(Ok(()))));
    stopped
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_stop_while_the_journal_is_written_without_a_pause_returns_within_two_seconds() {
    let (small, after_small) = stops_under_load("stop-small", &[SECRET_BYTE; 8]);
    let (large, after_large) = stops_under_load("stop-large", &[SECRET_BYTE; LARGEST_UPDATE]);

    assert!(small > 0 && large > 0);
    assert!(after_small < STOP_WITHIN, "{after_small:?}");
    assert!(after_large < STOP_WITHIN, "{after_large:?}");
}

/// The default journal of `hydrant-solana`: a budget of 10 GiB, so segments of 32 MiB, for accounts of up to 10 MiB, which the large area keeps in slots of 16 MiB. The ring follows the slot and not the segment, and holds an event that fills a whole slot.
#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_of_a_ten_gib_journal_of_ten_mib_accounts_pins_a_ring_of_sixty_four_mib_and_reads_every_payload_whole()
 {
    let config = JournalConfig::sized_for(ACCOUNT, 1).with_budget(ACCOUNT_BUDGET);
    let mut served = Served::sized("accounts", config);
    let mut seated = served.start(None).unwrap();
    let mut at_the_head = served.follow().unwrap();
    let pinned = served.seats_when(|seats| seats.stagings == 1);

    for len in [ACCOUNT, ACCOUNT_SLOT] {
        let payload = vec![ACCOUNT_BYTE; len];
        served.write_one(&payload);
        let last = served.written;
        let from_the_seat = payload_of(&mut seated, last);
        let from_the_head = payload_of(&mut at_the_head, last);

        assert!(
            from_the_seat.as_ref() == Some(&payload),
            "the seated reader, {len} bytes"
        );
        assert!(
            from_the_head.as_ref() == Some(&payload),
            "the reader at the head, {len} bytes"
        );
    }
    assert_eq!(pinned.staging_bytes, ACCOUNT_RING);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot share a journal in a sealed memfd")]
fn an_exporter_that_stopped_listening_frees_its_address_and_refuses_a_caller_before_it_is_stopped()
{
    let served = Served::on_one_seat("unlistened", None, NEVER_CUT);

    served.stop.stop_listening();
    let free = freed(served.addr);
    let called = TcpStream::connect(served.addr);

    assert!(free);
    assert!(called.is_err());
    assert!(
        served
            .serving
            .as_ref()
            .is_some_and(|serving| !serving.is_finished())
    );
}

#[test]
#[ignore = "needs an RDMA device"]
fn a_reader_admitted_before_the_exporter_stopped_listening_reads_on_and_takes_the_end_of_its_journal()
 {
    let mut served = Served::on_one_seat("listened", None, NEVER_CUT);
    let mut reader = served.follow().unwrap();

    served.stop.stop_listening();
    let free = freed(served.addr);
    let last = served.write(WRITTEN_LATER);
    let reads_on = reads_to(&mut reader, last);
    drop(served.replace(JournalConfig::sized_for(LARGEST_UPDATE, 1)));
    let ended = reads_the_end(&mut reader);

    assert!(free && reads_on && ended);
}
