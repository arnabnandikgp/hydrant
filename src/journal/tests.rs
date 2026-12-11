use {
    super::*,
    std::{
        sync::atomic::Ordering::{Relaxed, Release},
        task::{Context, Wake, Waker},
        thread,
    },
};

const SEGMENT: usize = MIN_SEGMENT_BYTES;
const LARGEST_UPDATE: usize = 10 << 20;
const MINIMUM_BUDGET: usize = 4 * LARGEST_UPDATE;

#[derive(Clone, Copy, Debug)]
struct Item {
    id: u64,
}

#[test]
fn a_budget_above_the_machine_memory_is_refused() {
    let result = open::<u64>(JournalConfig {
        budget: usize::MAX,
        ..JournalConfig::default()
    });

    assert!(matches!(result, Err(ConfigError::BudgetTooLarge { .. })));
}

#[test]
fn more_ports_than_any_budget_has_segments_for_are_refused_without_a_panic() {
    for ports in [layout::MOST_PORTS + 1, 1 << 20, usize::MAX / 2, usize::MAX] {
        let result = open::<u64>(JournalConfig {
            ports,
            ..JournalConfig::default()
        });

        assert!(
            matches!(result, Err(ConfigError::TooManyPorts { maximum }) if maximum == layout::MOST_PORTS),
            "{ports} ports"
        );
    }
}

#[cfg(not(miri))]
#[test]
fn the_most_ports_open_under_a_budget_that_holds_their_segments() {
    let segment = MIN_SEGMENT_BYTES;
    let opened = open::<u64>(JournalConfig {
        budget: (2 * layout::MOST_PORTS + 2) * segment,
        ports: layout::MOST_PORTS,
        ..JournalConfig::default()
    })
    .unwrap();

    assert_eq!(opened.ports.len(), layout::MOST_PORTS);
}

#[test]
fn a_largest_update_whose_resident_copies_overflow_is_refused_without_a_panic() {
    for largest_update in [usize::MAX, usize::MAX / 2, usize::MAX / 4 + 1] {
        let result = open::<u64>(JournalConfig {
            largest_update,
            ..JournalConfig::default()
        });

        assert!(
            matches!(result, Err(ConfigError::BudgetTooSmall { minimum }) if minimum == usize::MAX),
            "{largest_update}"
        );
    }
}

fn journal(ports: usize) -> Opened<Item> {
    open(JournalConfig {
        budget: MINIMUM_BUDGET,
        ports,
        ..JournalConfig::default()
    })
    .unwrap()
}

fn put(writer: &mut Writer<Item>, position: u64, id: u64, size: usize) {
    writer.put(&vec![id as u8; size], Item { id }, position);
}

fn sweep(writer: &mut Writer<Item>) {
    writer.end_sweep(SweepStats::default());
}

fn id_of(read: Read<Item>) -> u64 {
    let Read::Record(record) = read else {
        panic!("expected a record, got {read:?}");
    };
    toy_id(&record).expect("an event record")
}

struct Counting(AtomicU64);

impl Wake for Counting {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Relaxed);
    }
}

fn counting() -> (Arc<Counting>, Waker) {
    let count = Arc::new(Counting(AtomicU64::new(0)));
    let waker = Waker::from(Arc::clone(&count));
    (count, waker)
}

fn woken(count: &Counting) -> u64 {
    count.0.load(Relaxed)
}

fn park(port: &mut Port<Item>, waker: &Waker) -> Watched {
    let cursor = port.start();
    port.watch(&Context::from_waker(waker), cursor)
}

fn scripted_positions(count: usize) -> Vec<u64> {
    (0..count as u64)
        .map(|seq| (seq / 3 + 1).saturating_sub(u64::from(seq % 7 == 0)))
        .collect()
}

fn horizons_of(positions: &[u64]) -> Vec<u64> {
    positions
        .iter()
        .scan(0, |top, position| {
            *top = (*top).max(*position);
            Some(*top)
        })
        .collect()
}

#[test]
fn concurrent_eviction_never_yields_a_cursor_that_skips_a_record_to_deliver() {
    const RECORDS: usize = if cfg!(miri) { 600 } else { 60_000 };
    const SIZE: usize = SEGMENT / 64;
    let positions = scripted_positions(RECORDS);
    let horizons = horizons_of(&positions);
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = journal(1);
    let feeder = thread::spawn({
        let positions = positions.clone();
        move || {
            for (id, position) in positions.into_iter().enumerate() {
                put(&mut writer, position, id as u64, SIZE);
                if id % 8 == 0 {
                    sweep(&mut writer);
                }
            }
            sweep(&mut writer);
        }
    });

    let mut port = ports.remove(0);
    let (mut last_complete_from, mut accepted) = (0, 0);
    while !feeder.is_finished() {
        let wanted = observer.complete_from().unwrap_or(1) + (observer.tail() % 4);
        let first_needed = horizons.partition_point(|horizon| *horizon < wanted);
        match port.cursor_from(wanted) {
            Ok(mut cursor) => {
                accepted += 1;
                if let Read::Record(record) = port.read(&mut cursor)
                    && let Some(id) = toy_id(&record)
                {
                    assert!(id as usize <= first_needed);
                }
            }
            Err(Incomplete { complete_from }) => {
                assert!(complete_from.is_none_or(|floor| wanted < floor))
            }
        }
        let complete_from = observer.complete_from().unwrap_or(0);
        assert!(complete_from >= last_complete_from);
        last_complete_from = complete_from;
    }
    feeder.join().unwrap();
    assert!(accepted > 0);
}

fn toy_id(record: &RecordRef<'_, Item>) -> Option<u64> {
    match record.kind() {
        KindRef::Event(event) => Some(event.meta.id),
        KindRef::Gap { .. } => None,
    }
}

#[test]
fn the_budget_is_an_exact_bound_while_readers_lag() {
    const BUDGET: usize = 64 << 20;
    const RECORD: usize = 1 << 20;
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open::<Item>(JournalConfig {
        budget: BUDGET,
        ports: 1,
        ..JournalConfig::default()
    })
    .unwrap();
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    put(&mut writer, 1, 0, RECORD);
    sweep(&mut writer);
    assert_eq!(id_of(port.read(&mut cursor)), 0);

    let mut peak = 0;
    for id in 1..=400 {
        put(&mut writer, id + 1, id, RECORD);
        sweep(&mut writer);
        peak = peak.max(observer.retained_bytes());
    }
    assert!(
        peak <= BUDGET + PIN_SLOTS * RECORD,
        "peak {peak} exceeds the budget plus the large frames the pins hold"
    );

    let mut evictions = 0;
    let mut ids = Vec::new();
    loop {
        match port.read(&mut cursor) {
            Read::Lapped { .. } => evictions += 1,
            Read::Record(record) => ids.push(record.seq()),
            _ => break,
        }
    }
    assert_eq!(evictions, 1);
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
}

struct Parked {
    direct: u64,
    counts: Vec<Arc<Counting>>,
    ports: Vec<Port<Item>>,
    _writer: Writer<Item>,
}

fn wake_all(ports: usize) -> Parked {
    let Opened {
        mut writer, ports, ..
    } = open::<Item>(JournalConfig {
        budget: 256 * SEGMENT,
        ports,
        ..JournalConfig::default()
    })
    .unwrap();
    let mut ports = ports;
    let counts: Vec<_> = ports
        .iter_mut()
        .map(|port| {
            let (count, waker) = counting();
            assert_eq!(park(port, &waker), Watched::Parked);
            count
        })
        .collect();
    put(&mut writer, 1, 0, 8);
    let direct = counts.iter().map(|count| woken(count)).sum();
    Parked {
        direct,
        counts,
        ports,
        _writer: writer,
    }
}

fn run_relays(ports: &[Port<Item>], counts: &[Arc<Counting>]) {
    for _ in 0..8 {
        ports
            .iter()
            .zip(counts)
            .filter(|(_, count)| woken(count) > 0)
            .for_each(|(port, _)| port.relay());
    }
}

#[test]
fn the_pump_wakes_at_most_the_fanout_and_every_parked_port_wakes() {
    for (ports, words) in [(64, 1), (100, 2)] {
        let parked = wake_all(ports);
        assert!(
            parked.direct as usize <= WAKE_FANOUT * words,
            "{} direct wakes",
            parked.direct
        );
        run_relays(&parked.ports, &parked.counts);
        assert!(parked.counts.iter().all(|count| woken(count) == 1));
    }
}

#[test]
fn ports_have_no_fixed_cap() {
    let Opened {
        mut writer, ports, ..
    } = open::<Item>(JournalConfig {
        budget: 256 * SEGMENT,
        ports: 100,
        ..JournalConfig::default()
    })
    .unwrap();
    put(&mut writer, 1, 7, 8);
    sweep(&mut writer);
    for mut port in ports {
        let mut cursor = port.start();
        assert_eq!(id_of(port.read(&mut cursor)), 7);
    }
}

#[test]
fn an_observer_that_loaded_the_head_before_an_eviction_and_the_tail_after_it_counts_no_record() {
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<u64>(MIN_SEGMENT_BYTES, 4, 1);
    writer.put(&[1; 8], 1, 1);
    writer.put(&[2; 8], 2, 2);
    writer.end_sweep(SweepStats::default());
    assert_eq!(observer.retained_records(), 2);

    observer.journal.control.tail.store(3, Release);

    assert_eq!(observer.retained_records(), 0);
}
