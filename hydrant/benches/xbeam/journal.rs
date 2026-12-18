//! hydrant's journal: one writer appends, every reader follows it at its own pace. Readers in the writer's process read through a [`Port`]; readers in other processes map the shared journal and copy records out through a [`Follower`].

use {
    crate::{
        child::{self, Children},
        common::{Header, Mode, ShmDir, Sink, Stall, Tally, checksum, now_ns},
    },
    hydrant::journal::{
        Cause, ConfigError, Copied, Ended, Follower, JournalConfig, KindRef, Lost, Next, Opened,
        Port, RECORD_BYTES, Read, Room, Sealed, SweepStats, Watched, Writer, open,
    },
    std::{
        hint::spin_loop,
        path::Path,
        sync::{Arc, Barrier},
        task::{Context, Wake, Waker},
        thread::{self, JoinHandle, Thread},
        time::Duration,
    },
};

const SCHEMA: u64 = 0x0078_6265_616d;
const LONGEST_PARK: Duration = Duration::from_millis(10);
/// With a sweep this long the writer publishes the head by itself every 16 records; at a paced rate every message ends its own sweep, as the pump does when the ring runs dry.
const SATURATED_SWEEP: u64 = 64;

/// A journal that holds about `capacity` messages of `size` bytes, or the least budget the config allows.
fn opened(config: JournalConfig, size: usize, capacity: usize) -> (Opened<u64>, usize) {
    let mut budget = (capacity * (RECORD_BYTES + size)).next_power_of_two();
    loop {
        match open::<u64>(config.clone().with_budget(budget)) {
            Ok(opened) => return (opened, budget),
            Err(ConfigError::BudgetTooSmall { minimum }) => budget = minimum.next_power_of_two(),
            Err(error) => panic!("cannot open the journal: {error}"),
        }
    }
}

struct Append {
    writer: Writer<u64>,
    sweep: u64,
    appended: u64,
    refused: u64,
}

impl Append {
    fn put(&mut self, msg: &[u8], lossless: bool) -> bool {
        let seq = Header::read(msg).seq;
        let room = Room {
            prefix: 0,
            data: msg.len(),
            suffix: 0,
        };
        let accepted = match self.writer.try_draft(room) {
            Some(mut draft) => {
                self.writer.write(&mut draft, msg);
                self.writer.commit(Sealed::new(draft, seq, seq));
                true
            }
            None => {
                self.writer.gap(Cause::Abandoned, Lost::AtMost(seq));
                self.refused += 1;
                false
            }
        };
        self.appended += 1;
        if !lossless || self.appended.is_multiple_of(self.sweep) {
            self.writer.end_sweep(SweepStats::default());
        }
        accepted
    }

    fn close(mut self, msg: &[u8]) {
        self.put(msg, true);
        self.writer.end_sweep(SweepStats::default());
        self.writer.close(Ended::SourceExhausted);
    }
}

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

enum Step {
    Message(Header),
    Idle,
    Lapped,
    Gap,
    Ended,
}

fn follow_port(mut port: Port<u64>, mode: Mode, mut tally: Tally) -> Tally {
    let mut cursor = port.start();
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let cx = Context::from_waker(&waker);
    loop {
        let step = match port.read(&mut cursor) {
            Read::Record(record) => match record.kind() {
                KindRef::Event(event) => {
                    let bytes = event.payload.bytes();
                    tally.sum ^= checksum(bytes);
                    Step::Message(Header::read(bytes))
                }
                KindRef::Gap { .. } => Step::Gap,
            },
            Read::Idle => Step::Idle,
            Read::Lapped { .. } => Step::Lapped,
            Read::Ended(_) => Step::Ended,
        };
        match step {
            Step::Message(header) => {
                if tally.on_message(header, now_ns()) {
                    return tally;
                }
            }
            Step::Idle => match mode {
                Mode::Spin => spin_loop(),
                Mode::Block => {
                    if port.watch(&cx, cursor) == Watched::Parked {
                        thread::park_timeout(LONGEST_PARK);
                    }
                    port.relay();
                }
            },
            Step::Lapped => tally.lapped += 1,
            Step::Gap => {}
            Step::Ended => return tally,
        }
    }
}

/// Readers as threads of the writer's process, each through its own port.
pub struct Ports {
    append: Append,
    readers: Vec<JoinHandle<Tally>>,
    pub budget: usize,
}

impl Ports {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        size: usize,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        let config = JournalConfig::sized_for(size, 1).with_ports(cpus.len());
        let (Opened { writer, ports, .. }, budget) = opened(config, size, capacity);
        let barrier = Arc::new(Barrier::new(cpus.len() + 1));
        let readers = ports
            .into_iter()
            .zip(cpus)
            .zip(stall)
            .map(|((port, &cpu), &stall)| {
                let barrier = Arc::clone(&barrier);
                thread::spawn(move || {
                    hydrant::pin::current_thread(cpu);
                    barrier.wait();
                    follow_port(port, mode, Tally::new(stall))
                })
            })
            .collect();
        barrier.wait();
        Self {
            append: Append {
                writer,
                sweep: SATURATED_SWEEP,
                appended: 0,
                refused: 0,
            },
            readers,
            budget,
        }
    }
}

impl Sink for Ports {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        match self.append.put(msg, lossless) {
            true => 0,
            false => self.readers.len() as u64,
        }
    }

    fn drops(&self) -> Vec<u64> {
        vec![self.append.refused; self.readers.len()]
    }

    fn footprint(&self) -> usize {
        self.budget
    }

    fn finish(self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        let Self {
            append, readers, ..
        } = *self;
        append.close(msg);
        readers
            .into_iter()
            .map(|reader| reader.join().unwrap())
            .collect()
    }
}

/// Readers as processes that attach to the journal the writer shares, as a client of hydrant on the same machine does.
pub struct Followers {
    append: Append,
    children: Children,
    readers: usize,
    pub budget: usize,
    _dir: ShmDir,
}

impl Followers {
    pub fn new(
        cpus: &[Option<usize>],
        mode: Mode,
        size: usize,
        capacity: usize,
        stall: &[Option<Stall>],
    ) -> Self {
        let dir = ShmDir::new("journal");
        let config = JournalConfig::sized_for(size, 1)
            .shared_at(&dir.0, SCHEMA)
            .unwrap();
        let (Opened { writer, ports, .. }, budget) = opened(config, size, capacity);
        drop(ports);
        let children = Children::spawn(
            cpus.iter()
                .zip(stall)
                .map(|(cpu, stall)| child_args("follower", &dir.0, mode, *cpu, *stall))
                .collect(),
        );
        Self {
            append: Append {
                writer,
                sweep: SATURATED_SWEEP,
                appended: 0,
                refused: 0,
            },
            children,
            readers: cpus.len(),
            budget,
            _dir: dir,
        }
    }
}

pub fn child_args(
    role: &str,
    path: &Path,
    mode: Mode,
    cpu: Option<usize>,
    stall: Option<Stall>,
) -> Vec<String> {
    let mut args = vec![
        role.to_owned(),
        "--path".to_owned(),
        path.display().to_string(),
        "--mode".to_owned(),
        mode.name().to_owned(),
    ];
    if let Some(cpu) = cpu {
        args.extend(["--cpu".to_owned(), cpu.to_string()]);
    }
    if let Some(stall) = stall {
        args.extend([
            "--stall-at-ms".to_owned(),
            stall.after.as_millis().to_string(),
            "--stall-ms".to_owned(),
            stall.pause.as_millis().to_string(),
        ]);
    }
    args
}

impl Sink for Followers {
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64 {
        match self.append.put(msg, lossless) {
            true => 0,
            false => self.readers as u64,
        }
    }

    fn drops(&self) -> Vec<u64> {
        vec![self.append.refused; self.readers]
    }

    fn footprint(&self) -> usize {
        self.budget
    }

    fn finish(self: Box<Self>, msg: &[u8]) -> Vec<Tally> {
        let Self {
            append, children, ..
        } = *self;
        append.close(msg);
        children.collect()
    }
}

/// The reader process of [`Followers`].
pub fn follower_main(path: &Path, mode: Mode, cpu: Option<usize>, stall: Option<Stall>) {
    hydrant::pin::current_thread(cpu);
    let mut follower = Follower::<u64>::attach(path, SCHEMA).expect("a shared journal");
    let mut tally = Tally::new(stall);
    let mut buf = Vec::with_capacity(follower.largest_payload());
    child::ready();
    loop {
        let step = match follower.next() {
            Next::Event(event) => {
                let len = event.len;
                match follower.copy_into(0..len, &mut buf) {
                    Copied::Whole => {
                        tally.sum ^= checksum(&buf);
                        Step::Message(Header::read(&buf))
                    }
                    _ => Step::Gap,
                }
            }
            Next::Gap { .. } => Step::Gap,
            Next::Idle => Step::Idle,
            Next::Lapped { .. } => Step::Lapped,
            Next::Ended(_) | Next::Gone => Step::Ended,
        };
        match step {
            Step::Message(header) => {
                if tally.on_message(header, now_ns()) {
                    break;
                }
            }
            Step::Idle => match mode {
                Mode::Spin => spin_loop(),
                Mode::Block => {
                    follower.park();
                }
            },
            Step::Lapped => tally.lapped += 1,
            Step::Gap => {}
            Step::Ended => break,
        }
    }
    child::report(&tally);
}
