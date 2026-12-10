use {
    super::*,
    crate::journal::{Ended, Opened, Port, Read, SweepStats, Watched, Writer, open_tiny},
    std::{
        sync::{Arc, mpsc},
        task::{Context, Wake, Waker},
        thread,
        time::Duration,
    },
};

const SEGMENT: usize = 4096;
const POOL_PER_PORT: usize = 2;
const POOL_BASE: usize = 6;
const GROUPED: usize = 6;
const STRESS_PORTS: usize = if cfg!(miri) { 70 } else { 200 };
const STRESS_ROUNDS: usize = if cfg!(miri) { 2 } else { 20 };
const STRESS_RECORDS: u64 = if cfg!(miri) { 40 } else { 400 };
const SWEEP_EVERY: u64 = 3;
const DEADLINE: Duration = Duration::from_secs(if cfg!(miri) { 600 } else { 30 });

#[derive(Clone, Copy)]
struct Tick;

struct Counted(AtomicU64);

impl Wake for Counted {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Relaxed);
    }
}

struct Unpark(thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

struct Parked {
    _writer: Writer<Tick>,
    journal: Arc<Journal<Tick>>,
    ports: Vec<Option<Port<Tick>>>,
    wakes: Vec<Arc<Counted>>,
}

impl Parked {
    fn all_parked(count: usize) -> Self {
        let Opened {
            writer,
            ports,
            observer,
        } = open_tiny::<Tick>(SEGMENT, POOL_BASE + POOL_PER_PORT * count, count);
        let wakes: Vec<_> = (0..count)
            .map(|_| Arc::new(Counted(AtomicU64::new(0))))
            .collect();
        let ports = ports
            .into_iter()
            .zip(&wakes)
            .map(|(mut port, wakes)| {
                let waker = Waker::from(Arc::clone(wakes));
                let cursor = port.start();
                assert_eq!(
                    port.watch(&Context::from_waker(&waker), cursor),
                    Watched::Parked
                );
                Some(port)
            })
            .collect();
        Self {
            _writer: writer,
            journal: observer.journal,
            ports,
            wakes,
        }
    }

    fn drop_port(&mut self, index: usize) {
        self.ports[index] = None;
    }

    fn swap_parked(&self) -> u64 {
        self.journal.parked[0].swap(0, Acquire)
    }

    fn woken(&self, index: usize) -> bool {
        self.wakes[index].0.load(Relaxed) > 0
    }

    fn poll_woken_ports(&self) {
        for _ in 0..GROUPED {
            for (index, port) in self.ports.iter().enumerate() {
                if port.is_some() && self.woken(index) {
                    self.journal.relay(index);
                }
            }
        }
    }

    fn assert_every_live_port_woken(&self) {
        self.poll_woken_ports();
        for (index, port) in self.ports.iter().enumerate() {
            assert!(
                port.is_none() || self.woken(index),
                "port {index} was never woken"
            );
        }
    }
}

#[test]
fn a_dozing_port_is_not_parked_holds_no_segment_and_is_woken_only_by_the_journal_ending() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Tick>(SEGMENT, POOL_BASE + POOL_PER_PORT, 1);
    let mut port = ports.remove(0);
    let wakes = Arc::new(Counted(AtomicU64::new(0)));
    let waker = Waker::from(Arc::clone(&wakes));
    let cx = Context::from_waker(&waker);
    writer.put(&[0], Tick, 1);
    writer.end_sweep(SweepStats::default());
    let mut cursor = port.start();
    assert!(matches!(port.read(&mut cursor), Read::Record(_)));

    assert_eq!(port.doze(&cx), Watched::Parked);
    writer.put(&[0], Tick, 2);
    writer.end_sweep(SweepStats::default());

    let journal = &observer.journal;
    assert!(!journal.any_parked());
    assert!(journal.layout.pool.iter().all(|held| held.is_unpinned()));
    assert_eq!(wakes.0.load(Relaxed), 0);
    writer.close(Ended::Shutdown);
    assert_eq!(wakes.0.load(Relaxed), 1);
    assert_eq!(port.doze(&cx), Watched::Ready);
    let mut cursor = port.head();
    assert!(matches!(
        port.read(&mut cursor),
        Read::Ended(Ended::Shutdown)
    ));
}

#[test]
fn a_leader_dropped_between_the_swap_and_the_relay_does_not_strand_its_members() {
    let mut parked = Parked::all_parked(GROUPED);
    let bits = parked.swap_parked();
    parked.drop_port(0);
    parked.journal.wake_set(0, bits);
    parked.assert_every_live_port_woken();
}

#[test]
fn a_leader_dropped_after_the_relay_hands_its_members_on() {
    let mut parked = Parked::all_parked(GROUPED);
    let bits = parked.swap_parked();
    parked.journal.wake_set(0, bits);
    parked.drop_port(0);
    parked.assert_every_live_port_woken();
}

#[test]
fn every_leader_dropped_before_the_relay_still_wakes_every_other_port() {
    let mut parked = Parked::all_parked(GROUPED);
    let bits = parked.swap_parked();
    for leader in [0, 2, 4, 5] {
        parked.drop_port(leader);
    }
    parked.journal.wake_set(0, bits);
    parked.assert_every_live_port_woken();
}

#[test]
fn nothing_is_stored_in_the_relay_word_of_a_dropped_port() {
    let mut parked = Parked::all_parked(GROUPED);
    parked.drop_port(0);
    parked.journal.slots[0].relay.fetch_or(0b10, Release);
    assert_eq!(parked.journal.slots[0].relay.load(Acquire), DEAD);
}

fn quits_after(index: usize) -> u64 {
    let mixed = (index as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
    match index % 3 {
        0 => mixed % STRESS_RECORDS,
        _ => u64::MAX,
    }
}

fn read_until(mut port: Port<Tick>, quit_after: u64) {
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let cx = Context::from_waker(&waker);
    let mut cursor = port.start();
    let mut seen = 0;
    while seen < quit_after {
        port.relay();
        match port.read(&mut cursor) {
            Read::Record(_) => seen += 1,
            Read::Ended(_) => return,
            Read::Lapped { .. } => {}
            Read::Idle => {
                if port.watch(&cx, cursor) == Watched::Parked {
                    thread::park();
                }
            }
        }
    }
}

#[test]
fn ports_dropped_while_the_pump_publishes_and_closes_never_strand_the_rest() {
    for _ in 0..STRESS_ROUNDS {
        let Opened {
            mut writer, ports, ..
        } = open_tiny::<Tick>(
            SEGMENT,
            POOL_BASE + POOL_PER_PORT * STRESS_PORTS,
            STRESS_PORTS,
        );
        let (done, finished) = mpsc::channel();
        for (index, port) in ports.into_iter().enumerate() {
            let done = done.clone();
            thread::spawn(move || {
                read_until(port, quits_after(index));
                let _ = done.send(index);
            });
        }
        for seq in 0..STRESS_RECORDS {
            writer.put(&[], Tick, seq);
            if seq % SWEEP_EVERY == 0 {
                writer.end_sweep(SweepStats::default());
                thread::yield_now();
            }
        }
        writer.close(Ended::SourceExhausted);
        for _ in 0..STRESS_PORTS {
            finished
                .recv_timeout(DEADLINE)
                .expect("a port was left parked after the journal closed");
        }
    }
}

struct Burst {
    writer: Writer<Tick>,
    port: Port<Tick>,
    wakes: Arc<Counted>,
    waker: Waker,
}

impl Burst {
    fn open() -> Self {
        let Opened {
            writer, mut ports, ..
        } = open_tiny::<Tick>(SEGMENT, POOL_BASE + POOL_PER_PORT, 1);
        let wakes = Arc::new(Counted(AtomicU64::new(0)));
        Self {
            writer,
            port: ports.remove(0),
            waker: Waker::from(Arc::clone(&wakes)),
            wakes,
        }
    }

    fn watch(&mut self) -> Watched {
        let cursor = self.port.start();
        self.port.watch(&Context::from_waker(&self.waker), cursor)
    }

    fn wakes(&self) -> u64 {
        self.wakes.0.load(Relaxed)
    }

    fn sees_first_record(&mut self) -> bool {
        let mut cursor = self.port.start();
        matches!(self.port.read(&mut cursor), Read::Record(_))
    }
}

#[test]
fn a_parked_port_is_woken_before_the_first_record_of_a_burst_and_sees_it_before_the_sweep_ends() {
    let mut burst = Burst::open();
    assert_eq!(burst.watch(), Watched::Parked);

    burst.writer.wake_parked();
    assert_eq!(burst.wakes(), 1);
    assert!(!burst.sees_first_record());

    burst.writer.put(&[0], Tick, 1);
    assert!(burst.sees_first_record());
}

#[test]
fn a_port_that_parks_again_between_the_early_wake_and_the_commit_is_woken_by_the_commit() {
    let mut burst = Burst::open();
    assert_eq!(burst.watch(), Watched::Parked);
    burst.writer.wake_parked();
    assert_eq!(burst.watch(), Watched::Parked);

    burst.writer.put(&[0], Tick, 1);
    assert_eq!(burst.wakes(), 2);
    assert!(burst.sees_first_record());
}

#[test]
fn an_early_wake_with_no_port_parked_wakes_nothing_and_keeps_the_head_batched() {
    let mut burst = Burst::open();
    burst.writer.wake_parked();
    burst.writer.put(&[0], Tick, 1);
    assert_eq!(burst.wakes(), 0);
    assert!(!burst.sees_first_record());

    burst.writer.end_sweep(SweepStats::default());
    assert!(burst.sees_first_record());
}

#[test]
fn only_the_first_record_after_an_early_wake_is_published_at_once() {
    let mut burst = Burst::open();
    assert_eq!(burst.watch(), Watched::Parked);
    burst.writer.wake_parked();
    burst.writer.put(&[0], Tick, 1);
    burst.writer.put(&[0], Tick, 2);

    let mut cursor = burst.port.start();
    assert!(matches!(burst.port.read(&mut cursor), Read::Record(_)));
    assert!(matches!(burst.port.read(&mut cursor), Read::Idle));
}
