mod toy;

use {
    hydrant::journal::{
        Cause, Ended, Incomplete, JournalConfig, Lost, Opened, Port, Read, Room, SweepStats,
        Watched, Writer, open,
    },
    std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Relaxed},
        },
        task::{Context, Wake, Waker},
        thread,
        time::{Duration, Instant},
    },
    toy::{Item, Seen, Shape, drain_ids, id_of, put, seen},
};

const LARGEST_UPDATE: usize = 10 << 20;
const MINIMUM_BUDGET: usize = 4 * LARGEST_UPDATE;
const HEAVY: usize = 16 << 20;

fn journal(ports: usize) -> Opened<Item> {
    open(
        JournalConfig::default()
            .with_budget(MINIMUM_BUDGET)
            .with_ports(ports),
    )
    .unwrap()
}

fn roomy() -> Opened<Item> {
    open(JournalConfig::default()).unwrap()
}

fn sweep(writer: &mut Writer<Item>) {
    writer.end_sweep(SweepStats::default());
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

#[test]
fn a_slow_cursor_is_evicted_and_told_where_to_resume_while_a_fast_one_sees_everything() {
    let Opened {
        mut writer,
        ports,
        observer,
        ..
    } = journal(2);
    let [mut fast, mut slow] = <[Port<Item>; 2]>::try_from(ports).ok().unwrap();
    let (mut fast_cursor, mut slow_cursor) = (fast.start(), slow.start());
    for id in 0..10 {
        put(&mut writer, 1, id, HEAVY);
        sweep(&mut writer);
        assert_eq!(id_of(fast.read(&mut fast_cursor)), id);
    }

    let Read::Lapped { resume } = slow.read(&mut slow_cursor) else {
        panic!("a cursor that never read must be evicted");
    };
    assert_eq!(resume, observer.complete_from());
    let rest = drain_ids(&mut slow, &mut slow_cursor);
    assert!(rest.len() < 10);
    assert_eq!(rest, ((10 - rest.len() as u64)..10).collect::<Vec<_>>());
    assert!(matches!(slow.read(&mut slow_cursor), Read::Idle));
}

#[test]
fn the_newest_record_is_retained_even_when_it_alone_exceeds_the_budget() {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = journal(1);
    put(&mut writer, 1, 0, HEAVY);
    put(&mut writer, 1, 1, 3 * HEAVY);
    sweep(&mut writer);
    assert!(observer.tail() > 0);
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    assert!(matches!(port.read(&mut cursor), Read::Lapped { .. }));
    assert_eq!(id_of(port.read(&mut cursor)), 1);
}

#[test]
fn a_gap_record_carries_the_running_horizon_and_a_reconnect_places_the_next_generation_above_it() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = roomy();
    put(&mut writer, 4, 0, 1);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    put(&mut writer, 2, 1, 1);
    sweep(&mut writer);

    let mut port = ports.remove(0);
    let mut cursor = port.start();
    assert_eq!(seen(port.read(&mut cursor)).horizon, 4);
    let gap = seen(port.read(&mut cursor));
    assert_eq!(
        gap,
        Seen {
            seq: 1,
            horizon: 4,
            shape: Shape::Gap {
                cause: Cause::Reconnected,
                resume: 5
            }
        }
    );
    assert_eq!(seen(port.read(&mut cursor)).horizon, 5);
}

fn replay_ids(port: &mut Port<Item>, position: u64) -> Vec<u64> {
    let mut cursor = port.cursor_from(position).unwrap();
    drain_ids(port, &mut cursor)
}

#[test]
fn cursor_from_replays_in_arrival_order_from_the_first_record_reaching_the_position() {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = roomy();
    for (position, id) in [(5, 50), (5, 51), (6, 60), (5, 49), (7, 70)] {
        put(&mut writer, position, id, 8);
    }
    sweep(&mut writer);
    assert_eq!(observer.complete_from(), Some(6));
    assert_eq!(replay_ids(&mut ports[0], 6), [60, 49, 70]);
}

#[test]
fn an_empty_journal_refuses_every_slot_because_it_has_no_complete_history() {
    let Opened { mut ports, .. } = roomy();
    let port = &mut ports[0];

    for position in [0, 1, 5] {
        assert_eq!(
            port.cursor_from(position).unwrap_err(),
            Incomplete {
                complete_from: None
            }
        );
    }
    assert_eq!(port.start().seq(), 0);
}

#[test]
fn a_journal_holding_only_an_unbounded_gap_refuses_every_slot_until_its_first_record() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = roomy();
    writer.gap(Cause::Torn { lane: 0 }, Lost::Unknown);
    sweep(&mut writer);
    let port = &mut ports[0];

    for position in [0, 1, 100] {
        assert_eq!(
            port.cursor_from(position).unwrap_err(),
            Incomplete {
                complete_from: None
            }
        );
    }
    put(&mut writer, 100, 0, 8);
    sweep(&mut writer);
    assert_eq!(
        port.cursor_from(100).unwrap_err(),
        Incomplete {
            complete_from: Some(101)
        }
    );
    assert!(port.cursor_from(101).is_ok());
}

#[test]
fn a_slot_that_lost_its_first_record_to_eviction_is_incomplete() {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = journal(1);
    for id in 0..4 {
        put(&mut writer, 5, id, HEAVY);
    }
    sweep(&mut writer);
    assert!(observer.tail() > 0);
    let port = &mut ports[0];
    assert_eq!(
        port.cursor_from(5).unwrap_err(),
        Incomplete {
            complete_from: Some(6)
        }
    );
    let mut cursor = port.cursor_from(6).unwrap();
    assert!(drain_ids(port, &mut cursor).is_empty());
}

#[test]
fn an_evicted_record_of_a_later_slot_makes_earlier_slots_incomplete() {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = journal(1);
    for (position, id) in [(7, 0), (6, 1), (8, 2), (8, 3)] {
        put(&mut writer, position, id, HEAVY);
    }
    sweep(&mut writer);
    assert!(observer.tail() > 0);
    let port = &mut ports[0];
    let complete_from = observer.complete_from().unwrap();
    assert!(complete_from >= 8);
    for position in [6, 7] {
        assert_eq!(
            port.cursor_from(position).unwrap_err(),
            Incomplete {
                complete_from: Some(complete_from)
            }
        );
    }
    let delivered = replay_ids(port, complete_from);
    assert!(delivered.iter().all(|id| *id >= 2));
}

#[test]
fn the_slot_the_journal_started_in_is_incomplete_even_when_nothing_was_evicted() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = roomy();
    put(&mut writer, 200, 0, 8);
    put(&mut writer, 201, 1, 8);
    sweep(&mut writer);
    let port = &mut ports[0];
    for position in [100, 200] {
        assert_eq!(
            port.cursor_from(position).unwrap_err(),
            Incomplete {
                complete_from: Some(201)
            }
        );
    }
    assert_eq!(replay_ids(port, 201), [1]);
}

#[test]
fn a_replay_from_exactly_complete_from_yields_every_record_at_or_after_it() {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = journal(2);
    let positions = [3, 3, 4, 2, 4, 5, 5, 6, 6, 6, 9, 8, 9, 10];
    for (id, position) in positions.into_iter().enumerate() {
        put(&mut writer, position, id as u64, HEAVY / 2);
    }
    sweep(&mut writer);
    let complete_from = observer.complete_from().unwrap();
    let mut whole = ports.remove(0);
    let mut start = whole.start();
    let Read::Lapped { .. } = whole.read(&mut start) else {
        panic!("the oldest records were evicted");
    };
    let retained = drain_ids(&mut whole, &mut start);
    let delivered = replay_ids(&mut ports[0], complete_from);
    for id in retained
        .iter()
        .filter(|id| positions[**id as usize] >= complete_from)
    {
        assert!(delivered.contains(id));
    }
    assert!(delivered.iter().all(|id| retained.contains(id)));
    assert!(ports[0].cursor_from(complete_from - 1).is_err());
}

#[test]
fn a_gap_makes_its_own_slot_and_the_slot_of_the_next_record_incomplete() {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = roomy();
    let dropped = Cause::Dropped { lane: 0, events: 1 };
    put(&mut writer, 5, 0, 8);
    put(&mut writer, 6, 1, 8);
    assert_eq!(observer.complete_from(), Some(6));
    writer.gap(dropped, Lost::Unknown);
    assert_eq!(observer.complete_from(), Some(6));
    put(&mut writer, 6, 2, 8);
    sweep(&mut writer);
    let port = &mut ports[0];
    assert_eq!(
        port.cursor_from(6).unwrap_err(),
        Incomplete {
            complete_from: Some(7)
        }
    );
    put(&mut writer, 9, 3, 8);
    put(&mut writer, 10, 4, 8);
    writer.gap(Cause::Torn { lane: 0 }, Lost::Unknown);
    put(&mut writer, 12, 5, 8);
    sweep(&mut writer);
    assert_eq!(
        port.cursor_from(10).unwrap_err(),
        Incomplete {
            complete_from: Some(13)
        }
    );
    let mut cursor = port.cursor_from(13).unwrap();
    assert!(drain_ids(port, &mut cursor).is_empty());
    assert_eq!(cursor.seq(), observer.head());
}

#[test]
fn a_client_resuming_where_a_reconnect_told_it_receives_the_whole_new_generation_even_below_the_old_horizon()
 {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = roomy();
    put(&mut writer, 1000, 0, 8);
    put(&mut writer, 1001, 1, 8);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    for (position, id) in [(900, 10), (901, 11), (1001, 12), (1002, 13)] {
        put(&mut writer, position, id, 8);
    }
    sweep(&mut writer);
    let port = &mut ports[0];
    let mut cursor = port.start();
    let (first, second) = (seen(port.read(&mut cursor)), seen(port.read(&mut cursor)));
    let Shape::Gap { resume, .. } = seen(port.read(&mut cursor)).shape else {
        panic!("the third record is the reconnect");
    };

    assert_eq!(
        (first.shape, second.shape),
        (Shape::Event(0), Shape::Event(1))
    );
    assert_eq!(observer.complete_from(), Some(resume));
    assert_eq!(replay_ids(port, resume), [10, 11, 12, 13]);
    assert_eq!(
        port.cursor_from(950).unwrap_err(),
        Incomplete {
            complete_from: Some(resume)
        }
    );
}

#[test]
fn a_gap_with_a_known_lost_horizon_raises_complete_from_past_it() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = roomy();
    put(&mut writer, 100, 0, 8);
    writer.gap(Cause::Dropped { lane: 0, events: 1 }, Lost::AtMost(101));
    put(&mut writer, 100, 1, 8);
    sweep(&mut writer);
    let port = &mut ports[0];
    assert_eq!(
        port.cursor_from(101).unwrap_err(),
        Incomplete {
            complete_from: Some(102)
        }
    );
    assert!(port.cursor_from(102).is_ok());
}

#[test]
fn a_request_ahead_of_the_newest_record_starts_at_the_head() {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = roomy();
    let port = &mut ports[0];
    for position in 1..=4 {
        put(&mut writer, position, position, 8);
    }
    sweep(&mut writer);
    assert_eq!(port.cursor_from(99).unwrap().seq(), observer.head());
}

#[test]
fn an_evicted_prefix_is_reported_with_the_first_complete_position() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = journal(1);
    for position in 1..=4 {
        put(&mut writer, position, position, HEAVY);
    }
    sweep(&mut writer);
    let port = &mut ports[0];
    let Err(Incomplete { complete_from }) = port.cursor_from(1) else {
        panic!("the oldest slot was evicted");
    };
    let complete_from = complete_from.unwrap();
    assert!((3..=5).contains(&complete_from));
    let ids = replay_ids(port, complete_from);
    assert!(ids.iter().all(|id| *id + 1 >= complete_from - 1));
}

const LARGE_FREE_FLOOR: usize = 32 * 1024;

thread_local! {
    static LARGE_FREES: Cell<u64> = const { Cell::new(0) };
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
    static ALLOCATED_BYTES: Cell<usize> = const { Cell::new(0) };
}

fn count_allocation(bytes: usize) {
    let _ = ALLOCATIONS.try_with(|allocations| allocations.set(allocations.get() + 1));
    let _ = ALLOCATED_BYTES.try_with(|allocated| allocated.set(allocated.get() + bytes));
}

struct CountingAllocator;

// SAFETY: every call is forwarded to the system allocator unchanged; the counter is a const thread-local cell
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_allocation(layout.size());
        // SAFETY: forwarded with the caller's layout
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_allocation(layout.size());
        // SAFETY: forwarded with the caller's layout
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if layout.size() >= LARGE_FREE_FLOOR {
            let _ = LARGE_FREES.try_with(|frees| frees.set(frees.get() + 1));
        }
        // SAFETY: forwarded with the layout the pointer was allocated with
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count_allocation(new_size);
        if layout.size() >= LARGE_FREE_FLOOR {
            let _ = LARGE_FREES.try_with(|frees| frees.set(frees.get() + 1));
        }
        // SAFETY: forwarded with the layout the pointer was allocated with
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn large_frees_on_this_thread() -> u64 {
    LARGE_FREES.with(Cell::get)
}

const LARGE_ROOM: Room = Room {
    prefix: 0,
    data: 64 << 10,
    suffix: 0,
};

fn allocations_on_this_thread() -> u64 {
    ALLOCATIONS.with(Cell::get)
}

fn allocated_bytes_on_this_thread() -> usize {
    ALLOCATED_BYTES.with(Cell::get)
}

const LARGE_WIRE: usize = 64 << 10;
const OWNER_BOX: usize = size_of::<usize>() + size_of::<bytes::Bytes>();

fn allocated_by_a_large_put(writer: &mut Writer<Item>, wire: &[u8], id: u64) -> (u64, usize) {
    let before = (
        allocations_on_this_thread(),
        allocated_bytes_on_this_thread(),
    );
    writer.put(wire, Item { id }, id);
    (
        allocations_on_this_thread() - before.0,
        allocated_bytes_on_this_thread() - before.1,
    )
}

#[test]
fn a_large_put_allocates_its_buffer_and_one_owner_box_and_nothing_else() {
    let Opened { mut writer, .. } = roomy();
    let wire = vec![0u8; LARGE_WIRE];
    writer.put(&wire, Item { id: 0 }, 0);

    let allocated = allocated_by_a_large_put(&mut writer, &wire, 1);

    assert_eq!(allocated, (2, LARGE_WIRE + OWNER_BOX));
}

#[test]
fn a_large_put_into_a_spare_buffer_allocates_one_owner_box_and_nothing_else() {
    let Opened { mut writer, .. } = roomy();
    let wire = vec![0u8; LARGE_WIRE];
    writer.put(&wire, Item { id: 0 }, 0);
    let draft = writer.draft(LARGE_ROOM);
    writer.discard(draft);

    let allocated = allocated_by_a_large_put(&mut writer, &wire, 1);

    assert_eq!(allocated, (1, OWNER_BOX));
}

#[test]
fn a_large_draft_that_was_dropped_took_its_box_with_it_so_the_next_large_put_allocates_one_more() {
    let Opened { mut writer, .. } = roomy();
    let wire = vec![0u8; LARGE_WIRE];
    writer.put(&wire, Item { id: 0 }, 0);
    drop(writer.draft(LARGE_ROOM));
    sweep(&mut writer);

    let (allocations, bytes) = allocated_by_a_large_put(&mut writer, &wire, 1);
    let again = allocated_by_a_large_put(&mut writer, &wire, 2);

    assert_eq!(allocations, 2);
    assert!(bytes > OWNER_BOX && bytes < OWNER_BOX + 64);
    assert_eq!(again, (2, LARGE_WIRE + OWNER_BOX));
}

#[test]
fn a_thousand_sweeps_with_no_returned_buffer_allocate_nothing() {
    const SWEEPS: usize = 1_000;
    let Opened { mut writer, .. } = roomy();
    drop(writer.draft(LARGE_ROOM));
    sweep(&mut writer);

    let before = allocations_on_this_thread();
    for _ in 0..SWEEPS {
        sweep(&mut writer);
    }

    assert_eq!(allocations_on_this_thread() - before, 0);
}

#[test]
fn sweeps_that_each_collect_a_returned_buffer_allocate_nothing() {
    const SWEEPS: usize = 1_000;
    const WARM_UP: usize = 4;
    let Opened { mut writer, .. } = roomy();
    for _ in 0..WARM_UP {
        drop(writer.draft(LARGE_ROOM));
        sweep(&mut writer);
    }

    let mut allocated = 0;
    for _ in 0..SWEEPS {
        drop(writer.draft(LARGE_ROOM));
        let before = allocations_on_this_thread();
        sweep(&mut writer);
        allocated += allocations_on_this_thread() - before;
    }

    assert_eq!(allocated, 0);
}

#[test]
fn readers_borrow_records_in_place_and_never_free_a_large_buffer() {
    const RECORDS: u64 = if cfg!(miri) { 40 } else { 4_000 };
    const READERS: usize = 4;
    const PAYLOAD: usize = 40_000;
    let Opened {
        mut writer,
        ports,
        observer,
        ..
    } = open::<Item>(
        JournalConfig::default()
            .with_budget(MINIMUM_BUDGET)
            .with_ports(READERS),
    )
    .unwrap();
    let readers: Vec<_> = ports
        .into_iter()
        .map(|mut port| {
            thread::spawn(move || {
                let before = large_frees_on_this_thread();
                let mut cursor = port.start();
                let mut read = 0u64;
                loop {
                    match port.read(&mut cursor) {
                        Read::Record(record) => {
                            assert!(record.seq() >= read);
                            read += 1;
                        }
                        Read::Lapped { .. } | Read::Idle => thread::yield_now(),
                        Read::Ended(_) => return (read, large_frees_on_this_thread() - before),
                    }
                }
            })
        })
        .collect();
    let feeder = thread::spawn(move || {
        let before = large_frees_on_this_thread();
        for position in 0..RECORDS {
            put(&mut writer, position, position, PAYLOAD);
            if position % 16 == 0 {
                writer.end_sweep(SweepStats::default());
            }
        }
        writer.close(Ended::SourceExhausted);
        large_frees_on_this_thread() - before
    });
    let writer_frees = feeder.join().unwrap();
    let joined: Vec<_> = readers
        .into_iter()
        .map(|reader| reader.join().unwrap())
        .collect();

    assert!(joined.iter().all(|(read, frees)| *read > 0 && *frees == 0));
    assert!(writer_frees > 0, "the test allocator saw no frees at all");
    assert!(observer.pump().appended == RECORDS);
}

#[test]
fn a_large_update_goes_out_of_line_and_its_buffer_returns_to_the_pool_from_another_thread() {
    const PAYLOAD: usize = 3 << 20;
    let Opened {
        mut writer,
        mut ports,
        ..
    } = roomy();
    put(&mut writer, 1, 0, PAYLOAD);
    writer.end_sweep(SweepStats::default());
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    let Read::Record(record) = port.read(&mut cursor) else {
        panic!("a record was appended");
    };
    let hydrant::journal::KindRef::Event(event) = record.kind() else {
        panic!("an event was appended");
    };
    let hydrant::journal::PayloadRef::Large(bytes) = event.payload else {
        panic!("a payload above the by-copy cutoff must be out of line");
    };
    let held = bytes.share();
    drop(port);

    let freed_elsewhere = thread::spawn(move || {
        let before = large_frees_on_this_thread();
        assert_eq!(held.len(), PAYLOAD);
        drop(held);
        large_frees_on_this_thread() - before
    })
    .join()
    .unwrap();
    assert_eq!(freed_elsewhere, 0, "the last holder freed the buffer");

    for id in 1..4 {
        put(&mut writer, 1, id, PAYLOAD);
        writer.end_sweep(SweepStats::default());
    }
    let before = large_frees_on_this_thread();
    writer.end_sweep(SweepStats::default());
    assert_eq!(large_frees_on_this_thread() - before, 0);
}

fn a_held_large_buffer_outlives_its_segment_and_the_journal(config: JournalConfig) {
    const PAYLOAD: usize = 64 << 10;
    const PUTS: u64 = 80;
    const MARK: u8 = 0xA7;
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = open::<Item>(config).unwrap();
    put(&mut writer, 1, u64::from(MARK), PAYLOAD);
    sweep(&mut writer);
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    let Read::Record(record) = port.read(&mut cursor) else {
        panic!("a record was appended");
    };
    let hydrant::journal::KindRef::Event(event) = record.kind() else {
        panic!("an event was appended");
    };
    let hydrant::journal::PayloadRef::Large(bytes) = event.payload else {
        panic!("a payload above the by-copy cutoff must be out of line");
    };
    let held = bytes.share();
    drop(port);

    for id in 1..PUTS {
        put(&mut writer, 1, id, PAYLOAD);
        sweep(&mut writer);
    }

    assert!(observer.tail() > 0, "the first segment was evicted");
    assert_eq!(held.len(), PAYLOAD);
    assert!(held.iter().all(|byte| *byte == MARK));
    drop(writer);
    drop(observer);
    assert!(held.iter().all(|byte| *byte == MARK));
}

#[test]
fn a_large_buffer_held_by_a_session_stays_valid_after_its_segment_is_evicted_and_reaped() {
    a_held_large_buffer_outlives_its_segment_and_the_journal(
        JournalConfig::default().with_budget(2 << 20),
    );
}

#[cfg(all(target_os = "linux", not(miri)))]
#[test]
fn a_large_buffer_held_by_a_session_stays_valid_in_a_shared_journal_after_eviction_and_after_the_journal_is_gone()
 {
    let dir = toy::TempPath::new("held");
    a_held_large_buffer_outlives_its_segment_and_the_journal(
        JournalConfig::default()
            .with_budget(2 << 20)
            .with_largest_update(128 << 10)
            .with_open_drafts(1)
            .shared_at(dir.to_path_buf(), 0)
            .unwrap(),
    );
    assert!(!dir.join("journal").exists());
}

#[test]
fn head_moves_per_batch_and_at_sweep_end() {
    let Opened {
        mut writer,
        observer,
        ..
    } = roomy();
    for id in 0..15 {
        put(&mut writer, 1, id, 8);
    }
    assert_eq!(observer.head(), 0);
    put(&mut writer, 1, 15, 8);
    assert_eq!(observer.head(), 16);
    for id in 16..19 {
        put(&mut writer, 1, id, 8);
    }
    assert_eq!(observer.head(), 16);
    sweep(&mut writer);
    assert_eq!(observer.head(), 19);
}

#[test]
fn a_parked_port_sees_the_first_append_without_waiting_for_the_batch() {
    let Opened {
        mut writer,
        mut ports,
        observer,
        ..
    } = roomy();
    let (count, waker) = counting();
    assert_eq!(park(&mut ports[0], &waker), Watched::Parked);
    put(&mut writer, 1, 0, 8);
    assert_eq!(woken(&count), 1);
    assert_eq!(observer.head(), 1);
}

#[test]
fn the_close_cause_is_seen_with_the_final_head() {
    for ended in [Ended::SourceExhausted, Ended::Shutdown] {
        let Opened {
            mut writer,
            mut ports,
            observer,
            ..
        } = roomy();
        put(&mut writer, 1, 0, 8);
        writer.close(ended);
        let port = &mut ports[0];
        let mut cursor = port.start();
        assert_eq!(id_of(port.read(&mut cursor)), 0);
        assert!(matches!(port.read(&mut cursor), Read::Ended(found) if found == ended));
        assert_eq!(observer.head(), 1);
        assert_eq!(observer.ended(), Some(ended));
    }
}

#[test]
fn a_writer_dropped_without_closing_ends_the_journal_as_a_shutdown() {
    let Opened {
        writer, mut ports, ..
    } = roomy();
    drop(writer);
    let mut cursor = ports[0].start();
    assert!(matches!(
        ports[0].read(&mut cursor),
        Read::Ended(Ended::Shutdown)
    ));
}

#[test]
fn a_dropped_port_is_never_woken() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = journal(2);
    let (gone, gone_waker) = counting();
    let (stays, stays_waker) = counting();
    assert_eq!(park(&mut ports[1], &gone_waker), Watched::Parked);
    assert_eq!(park(&mut ports[0], &stays_waker), Watched::Parked);
    drop(ports.pop());
    put(&mut writer, 1, 0, 8);
    assert_eq!((woken(&gone), woken(&stays)), (0, 1));
}

#[test]
fn a_port_parked_against_a_racing_append_always_wakes() {
    const RECORDS: u64 = if cfg!(miri) { 2_000 } else { 1_000_000 };
    const PATIENCE: Duration = Duration::from_secs(1);
    let Opened {
        mut writer,
        mut ports,
        ..
    } = roomy();
    let mut port = ports.remove(0);
    let reader = thread::spawn(move || {
        let waker = Waker::from(Arc::new(Unpark(thread::current())));
        let mut cursor = port.start();
        let (mut read, mut parks) = (0u64, 0u64);
        loop {
            match port.read(&mut cursor) {
                Read::Record(_) => read += 1,
                Read::Ended(_) => return (read, parks),
                Read::Lapped { .. } => panic!("the reader was evicted"),
                Read::Idle => {
                    if port.watch(&Context::from_waker(&waker), cursor) == Watched::Parked {
                        parks += 1;
                        let started = Instant::now();
                        thread::park_timeout(PATIENCE);
                        assert!(started.elapsed() < PATIENCE, "a wake was lost");
                    }
                }
            }
        }
    });
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    for id in 0..RECORDS {
        put(&mut writer, 1, id, 8);
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        for _ in 0..(state % 256) {
            std::hint::spin_loop();
        }
    }
    writer.close(Ended::SourceExhausted);
    let (read, parks) = reader.join().unwrap();
    assert_eq!(read, RECORDS);
    assert!(parks > 0);
}

struct Unpark(thread::Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

#[test]
fn lookup_finds_a_committed_seq_and_reports_an_evicted_one() {
    use hydrant::journal::Lookup;
    let Opened {
        mut writer,
        mut ports,
        ..
    } = journal(1);
    for id in 0..6 {
        put(&mut writer, 1, id, HEAVY);
    }
    sweep(&mut writer);
    let port = &mut ports[0];
    let mut cursor = port.start();
    assert!(matches!(port.read(&mut cursor), Read::Lapped { .. }));
    let first = cursor.seq();
    assert!(matches!(port.lookup(first), Lookup::Found(record) if record.seq() == first));
    assert!(matches!(port.lookup(0), Lookup::Lapped { .. }));
}

#[test]
fn the_observer_reports_the_newest_position_and_the_oldest_complete_one_as_records_are_evicted() {
    const FIRST: u64 = 100;
    let Opened {
        mut writer,
        observer,
        ..
    } = journal(1);
    assert_eq!((observer.horizon(), observer.complete_from()), (0, None));

    put(&mut writer, FIRST, 0, 1);
    sweep(&mut writer);
    assert_eq!(observer.horizon(), FIRST);
    assert_eq!(observer.complete_from(), Some(FIRST + 1));

    for id in 1..=20 {
        put(&mut writer, FIRST + id, id, HEAVY);
        sweep(&mut writer);
        assert_eq!(observer.horizon(), FIRST + id);
    }
    let oldest = observer.complete_from().unwrap();
    assert!(oldest > FIRST + 1, "the journal evicted the oldest records");
    assert!(observer.horizon() - oldest + 1 < 20);
}

#[test]
fn a_budget_below_the_minimum_is_refused_with_the_minimum_in_the_message() {
    let below = JournalConfig::default()
        .with_budget(MINIMUM_BUDGET - 1)
        .with_largest_update(LARGEST_UPDATE);
    let Err(error) = open::<Item>(below) else {
        panic!("a budget below the minimum must be refused");
    };

    assert!(error.to_string().contains(&MINIMUM_BUDGET.to_string()));
}
