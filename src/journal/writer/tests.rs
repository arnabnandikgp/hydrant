use {
    super::*,
    crate::{
        journal::{
            Cursor, DRAFT_SLACK, Incomplete, KindRef, Observer, Opened, PIN_SLOTS, Port, Read,
            Watched, area::Octaves, large::Returns, open_tiny, open_tiny_slotted,
            open_tiny_with_slots,
        },
        pump::{INLINE_DRAFTS, Polled, Pump, Source},
        shutdown::ShutdownSignal,
    },
    bytes::Bytes,
    std::{
        sync::atomic::{AtomicU64, AtomicUsize, Ordering::Acquire},
        task::{Context, Wake, Waker},
    },
};

const SEGMENT: usize = 4096;
const BIG: usize = 2_000;
const SMALL: usize = 50;

#[derive(Clone, Copy)]
struct Id(u8);

#[test]
fn discarded_drafts_do_not_use_up_the_segment() {
    let Opened { mut writer, .. } = open_tiny::<Id>(SEGMENT, 4, 1);
    put_filled(&mut writer, 1, SMALL);
    let sealed_before = writer.older.len();

    for byte in 0..u8::MAX {
        let draft = drafted(&mut writer, byte);
        writer.discard(draft);
    }

    assert_eq!(writer.older.len(), sealed_before);
    assert_eq!(writer.retained(), SEGMENT);
}

fn put_filled(writer: &mut Writer<Id>, byte: u8, len: usize) {
    writer.put(&vec![byte; len], Id(byte), u64::from(byte));
}

fn drafted(writer: &mut Writer<Id>, byte: u8) -> Draft {
    let mut draft = writer.draft(Room {
        prefix: 0,
        data: SMALL,
        suffix: 0,
    });
    writer.write(&mut draft, &[byte; SMALL]);
    draft
}

fn payloads(port: &mut Port<Id>) -> Vec<(u8, Vec<u8>)> {
    let mut cursor = port.start();
    let mut found = Vec::new();
    loop {
        match port.read(&mut cursor) {
            Read::Record(record) => {
                if let KindRef::Event(event) = record.kind() {
                    found.push((event.meta.0, event.payload.bytes().to_vec()));
                }
            }
            Read::Lapped { .. } => {}
            Read::Idle | Read::Ended(_) => return found,
        }
    }
}

fn accounted(writer: &Writer<Id>) -> usize {
    writer.older.len() + writer.open.iter().len() + writer.draining.len() + writer.free.len()
}

const LARGE_SEGMENT: usize = 1 << 20;
const LARGE_POOL: usize = 8 + PIN_SLOTS;
const LARGE_DATA: usize = 200 * 1024;
const LARGE_CLASS: usize = 208 * 1024;
const SPARE_DATA: usize = 300 * 1024;
const SPARE_CLASS: usize = 320 * 1024;
const RECYCLED_PUTS: u8 = if cfg!(miri) { 48 } else { u8::MAX };
const LARGE_ROOM: usize = (LARGE_POOL - PIN_SLOTS - 1) * LARGE_SEGMENT;

fn spare_of_another_class(writer: &mut Writer<Id>) {
    let draft = writer.draft(Room {
        prefix: 0,
        data: SPARE_DATA,
        suffix: 0,
    });
    writer.discard(draft);
}

fn put_large(writer: &mut Writer<Id>, byte: u8) {
    put_filled(writer, byte, LARGE_DATA);
    writer.end_sweep(SweepStats::default());
}

#[test]
fn a_spare_buffer_is_part_of_what_the_journal_retains() {
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    let base = writer.retained();

    spare_of_another_class(&mut writer);
    writer.end_sweep(SweepStats::default());

    assert_eq!(writer.retained(), base + SPARE_CLASS);
    assert_eq!(observer.retained_bytes(), base + SPARE_CLASS);
}

#[test]
fn a_draft_in_flight_is_part_of_what_the_journal_retains() {
    let Opened { mut writer, .. } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    let base = writer.retained();

    let draft = writer.draft(Room {
        prefix: 0,
        data: LARGE_DATA,
        suffix: 0,
    });
    assert_eq!(writer.retained(), base + LARGE_CLASS);
    writer.discard(draft);

    assert_eq!(writer.retained(), base + LARGE_CLASS);
}

fn puts_before_the_first_eviction(writer: &mut Writer<Id>, observer: &Observer<Id>) -> usize {
    (0..u8::MAX)
        .find(|byte| {
            put_large(writer, *byte);
            observer.tail() > 0
        })
        .map_or(usize::MAX, usize::from)
}

#[test]
fn spares_are_released_before_any_segment_is_evicted() {
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    let without_spare = puts_before_the_first_eviction(&mut writer, &observer);
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    spare_of_another_class(&mut writer);

    let with_spare = puts_before_the_first_eviction(&mut writer, &observer);

    assert_eq!(with_spare, without_spare);
    assert!(without_spare < usize::from(u8::MAX));
    assert!(!writer.large.has_spare(SPARE_DATA));
}

#[test]
fn the_budget_bounds_retained_bytes_while_large_buffers_are_recycled() {
    let Opened { mut writer, .. } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    for byte in 0..RECYCLED_PUTS {
        put_large(&mut writer, byte);
        assert!(writer.retained() <= LARGE_ROOM + LARGE_SEGMENT);
    }
}

#[test]
fn a_large_record_is_retained_as_its_segment_and_its_class_and_nothing_else() {
    let Opened { mut writer, .. } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);

    put_filled(&mut writer, 1, LARGE_DATA);
    put_filled(&mut writer, 2, LARGE_DATA);

    assert_eq!(writer.retained(), LARGE_SEGMENT + 2 * LARGE_CLASS);
    assert_eq!(writer.held(), writer.retained());
    let room = writer.journal.layout.live_bytes_limit() - writer.held();
    assert!(!writer.over_budget(room));
    assert!(writer.over_budget(room + 1));
}

const PINNING_PORTS: usize = 3;
const PINNING_LIVE: usize = 24;
const PINNING_PUTS: u8 = 90;
const PINNING_POOL: usize = PINNING_LIVE + PIN_SLOTS * PINNING_PORTS;

fn pin_two_segments_per_port(ports: &mut [Port<Id>], shift: u32) {
    for (index, port) in ports.iter_mut().enumerate() {
        for number in [2 * index, 2 * index + 1] {
            let _ = port.lookup((number as u64) << shift);
        }
    }
}

#[test]
fn large_buffers_of_evicted_segments_that_ports_still_pin_stay_within_the_budget() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(LARGE_SEGMENT, PINNING_POOL, PINNING_PORTS);
    let shift = writer.journal.layout.shift;
    let bound = PINNING_POOL * LARGE_SEGMENT;
    let mut peak = 0;
    for byte in 0..PINNING_PUTS {
        put_large(&mut writer, byte);
        if byte == 30 {
            pin_two_segments_per_port(&mut ports, shift);
        }
        peak = peak.max(writer.retained());
        assert!(
            writer.retained() <= bound,
            "{} > {bound}",
            writer.retained()
        );
    }
    assert!(writer.large_draining > 0, "the pins held large buffers");
    assert!(peak > bound - 2 * LARGE_SEGMENT);
}

#[test]
fn drafts_in_flight_are_the_only_bytes_beyond_the_pool_when_nothing_can_be_shed() {
    const DRAFTS: usize = 5;
    let Opened { mut writer, .. } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    let bound = LARGE_POOL * LARGE_SEGMENT;
    let mut held = Vec::new();
    for byte in 0..DRAFTS {
        held.push(writer.draft(Room {
            prefix: 0,
            data: 2 * LARGE_SEGMENT,
            suffix: 0,
        }));
        put_large(&mut writer, byte as u8);
        let in_flight = held.len() * 2 * LARGE_SEGMENT;
        assert!(writer.retained() <= bound + in_flight);
    }
    assert!(writer.retained() > bound);
}

#[test]
fn a_returned_buffer_serves_every_reservation_of_its_class() {
    let Opened { mut writer, .. } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    let draft = writer.draft(Room {
        prefix: 0,
        data: LARGE_DATA,
        suffix: 0,
    });
    writer.discard(draft);

    assert!(writer.large.has_spare(LARGE_DATA - 1024));
    assert!(writer.large.has_spare(LARGE_CLASS));
    assert!(!writer.large.has_spare(LARGE_CLASS + 1));
}

#[test]
fn a_sealed_segment_with_open_drafts_is_not_recycled() {
    const WRAPS: u8 = 40;
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 6 + PIN_SLOTS, 1);
    let held = drafted(&mut writer, 0xEE);
    let Home::Arena {
        slot: held_slot, ..
    } = held.home
    else {
        panic!("a small draft lives in the arena");
    };
    for byte in 0..WRAPS {
        put_filled(&mut writer, byte, BIG);
        writer.end_sweep(SweepStats::default());
        assert_eq!(accounted(&writer), writer.journal.layout.pool.len());
        assert_eq!(writer.drafts[held_slot as usize].open, 1);
        assert!(!writer.free.contains(&(held_slot as usize)));
    }
    assert!(
        writer
            .draining
            .iter()
            .any(|draining| draining.slot == held_slot)
    );
    let mut held = held;
    writer.write(&mut held, &[0xEF; 0]);
    let sealed = Sealed::new(held, Id(0xEE), 0xEE);
    assert_eq!(writer.wire(&sealed), &[0xEE; SMALL][..]);
    writer.commit(sealed);
    writer.end_sweep(SweepStats::default());
    assert_eq!(writer.relocations, 1);
    assert_eq!(writer.drafts[held_slot as usize].open, 0);
    put_filled(&mut writer, 0xFF, BIG);
    writer.end_sweep(SweepStats::default());
    assert!(
        writer
            .draining
            .iter()
            .all(|draining| draining.slot != held_slot)
    );
    let found = payloads(&mut ports[0]);
    assert!(found.contains(&(0xEE, vec![0xEE; SMALL])));
}

const AREA_MEMORY: u64 = 4 << 20;
const AREA_LARGEST: usize = 256 << 10;
const AREA_DRAFTS: usize = 2;
const MARK: u8 = 0xA7;
const MANY_PUTS: u8 = 60;

fn area_octaves() -> Octaves {
    Octaves::sized(AREA_MEMORY, AREA_LARGEST + DRAFT_SLACK, AREA_DRAFTS).unwrap()
}

fn slotted() -> Opened<Id> {
    open_tiny_slotted::<Id>(LARGE_SEGMENT, LARGE_POOL, 1, area_octaves())
}

fn large_record(port: &mut Port<Id>) -> (Bytes, Payload) {
    let mut cursor = port.start();
    let Read::Record(record) = port.read(&mut cursor) else {
        panic!("a record was appended");
    };
    let payload = record.record.payload;
    assert!(
        payload.is_large(),
        "a payload above the by-copy cutoff is out of line"
    );
    let KindRef::Event(event) = record.kind() else {
        panic!("an event was appended");
    };
    let crate::journal::PayloadRef::Large(large) = event.payload else {
        panic!("a large payload is a handle");
    };
    (large.share(), payload)
}

fn held_large(port: &mut Port<Id>) -> (Bytes, u64) {
    let (held, payload) = large_record(port);
    (held, payload.at())
}

fn slot_of(writer: &Writer<Id>, at: u64) -> (usize, u32) {
    let area = writer.journal.layout.area.as_ref().unwrap();
    let octave = Octaves::octave_of(LARGE_CLASS);
    let slot = (at as usize - area.octave_at(octave)) / Octaves::bound(octave);
    (octave, slot as u32)
}

#[test]
fn a_large_update_in_the_slot_area_records_the_absolute_offset_of_its_wire() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = slotted();
    put_filled(&mut writer, MARK, LARGE_DATA);
    writer.end_sweep(SweepStats::default());

    let (held, at) = held_large(&mut ports[0]);

    let area = writer.journal.layout.area.as_ref().unwrap();
    let wire = area.region.bytes(at as usize, held.len());
    assert_eq!(wire, &[MARK; LARGE_DATA][..]);
    assert!(at as usize >= area.plan.large_at && (at as usize) < area.plan.file_len);
}

#[test]
fn a_heap_update_records_a_handle_and_no_address_and_its_buffer_is_exactly_its_class() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    put_filled(&mut writer, MARK, LARGE_DATA);
    writer.end_sweep(SweepStats::default());

    let (held, payload) = large_record(&mut ports[0]);

    let segment = &writer.journal.layout.pool[writer.open.as_ref().unwrap().slot()];
    // SAFETY: nothing was evicted, so the segment still holds its buffers
    let master = unsafe { segment.held(payload.handle) }.unwrap();
    assert_eq!((payload.handle, payload.at()), (0, 0));
    assert_eq!(master.len(), LARGE_CLASS);
    assert!(std::ptr::eq(
        master[payload.offset as usize..].as_ptr(),
        held.as_ptr()
    ));
    assert_eq!(held.len(), payload.len as usize);
}

#[test]
fn the_large_records_of_a_segment_take_its_seats_in_order_from_the_first() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    put_filled(&mut writer, MARK, LARGE_DATA);
    put_filled(&mut writer, 1, SMALL);
    put_filled(&mut writer, MARK, LARGE_DATA);
    writer.end_sweep(SweepStats::default());
    let mut cursor = ports[0].start();
    let mut handles = Vec::new();

    while let Read::Record(record) = ports[0].read(&mut cursor) {
        let payload = record.record.payload;
        handles.extend(payload.is_large().then_some(payload.handle));
    }

    assert_eq!(handles, [0, 1]);
    assert_eq!(writer.open.as_ref().unwrap().larges, 2);
}

fn forged_large(handle_past_the_held: u32) {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    put_filled(&mut writer, MARK, LARGE_DATA);
    writer.end_sweep(SweepStats::default());
    let (_, payload) = large_record(&mut ports[0]);
    let forged = Payload {
        handle: payload.handle + handle_past_the_held,
        ..payload
    };
    let segment = &writer.journal.layout.pool[writer.open.as_ref().unwrap().slot()];

    // SAFETY: nothing was evicted, so no seat of the segment is released while the forged record is read
    let _ = unsafe { segment.large(&forged) };
}

#[test]
#[should_panic(expected = "a large record names a buffer its segment holds")]
fn a_record_naming_a_seat_its_segment_does_not_hold_is_refused_without_reading_the_seat() {
    forged_large(1);
}

#[test]
#[should_panic(expected = "a large record names a buffer its segment holds")]
fn a_record_naming_a_handle_beyond_the_seats_of_its_segment_is_refused() {
    forged_large(u32::MAX);
}

const INTERLEAVED: u8 = 3;

fn first_slot_pinned_and_draining(writer: &mut Writer<Id>, port: &mut Port<Id>) -> usize {
    for byte in 0..INTERLEAVED {
        put_filled(writer, byte, LARGE_DATA);
        put_filled(writer, byte, SMALL);
    }
    writer.end_sweep(SweepStats::default());
    let first = writer.open.as_ref().unwrap().slot();
    let mut cursor = port.start();
    assert!(matches!(port.read(&mut cursor), Read::Record(_)));
    for byte in 0..MANY_PUTS {
        put_large(writer, byte);
    }
    assert!(
        writer
            .draining
            .iter()
            .any(|held| held.slot as usize == first)
    );
    first
}

#[test]
fn a_pin_delays_the_release_of_a_segment_and_reaping_releases_each_large_record_between_inline_ones()
 {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    let first = first_slot_pinned_and_draining(&mut writer, &mut ports[0]);
    let outstanding = writer.large.outstanding();
    let in_first = large_records_draining_in(&writer, first);
    assert!(in_first >= usize::from(INTERLEAVED));

    ports.clear();
    writer.reap();
    writer.end_sweep(SweepStats::default());

    assert_eq!(large_records_draining_in(&writer, first), 0);
    assert_eq!(writer.large.outstanding(), outstanding - in_first);
}

fn drafted_large(writer: &mut Writer<Id>) -> Draft {
    writer.draft(Room {
        prefix: 0,
        data: LARGE_DATA,
        suffix: 0,
    })
}

struct ReturnsAtWake {
    returns: Arc<Returns>,
    waiting: AtomicUsize,
    head: AtomicU64,
    observer: Observer<Id>,
}

impl Wake for ReturnsAtWake {
    fn wake(self: Arc<Self>) {
        self.waiting.store(self.returns.waiting(), Release);
        self.head.store(self.observer.head(), Release);
    }
}

#[test]
fn a_record_of_a_sweep_is_published_before_the_buffers_returned_in_that_sweep_are_collected() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    let seen = Arc::new(ReturnsAtWake {
        returns: Arc::clone(&writer.journal.layout.returns),
        waiting: AtomicUsize::new(usize::MAX),
        head: AtomicU64::new(0),
        observer,
    });
    let waker = Waker::from(Arc::clone(&seen));
    put_filled(&mut writer, 1, SMALL);
    let cursor = ports[0].start();
    assert_eq!(
        ports[0].watch(&Context::from_waker(&waker), cursor),
        Watched::Parked
    );
    drop(drafted_large(&mut writer));
    assert_eq!(seen.returns.waiting(), 1);

    writer.end_sweep(SweepStats::default());

    assert_eq!(seen.head.load(Acquire), 1);
    assert_eq!(seen.waiting.load(Acquire), 1);
    assert_eq!(seen.returns.waiting(), 0);
}

fn large_records_draining_in(writer: &Writer<Id>, slot: usize) -> usize {
    let draining = writer.draining.iter();
    let large: usize = draining
        .filter(|held| held.slot as usize == slot)
        .map(|held| held.large)
        .sum();
    large / LARGE_CLASS
}

#[test]
fn dropping_the_journal_releases_the_buffers_of_its_open_and_draining_segments() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);
    first_slot_pinned_and_draining(&mut writer, &mut ports[0]);
    let returns = Arc::clone(&writer.journal.layout.returns);
    let held = writer.large.outstanding();
    assert!(writer.open.as_ref().unwrap().larges > 0);
    assert_eq!(returns.waiting(), 0);

    drop((writer, ports, observer));

    assert_eq!(returns.waiting(), held);
}

fn a_held_clone_returns_its_buffer_only_when_it_drops(opened: Opened<Id>) {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = opened;
    put_filled(&mut writer, MARK, LARGE_DATA);
    writer.end_sweep(SweepStats::default());
    let (held, _) = large_record(&mut ports[0]);
    ports.clear();
    for byte in 0..MANY_PUTS {
        put_large(&mut writer, byte);
    }
    assert!(observer.tail() > 0, "the first segment was evicted");
    let outstanding = writer.large.outstanding();
    assert!(held.iter().all(|byte| *byte == MARK));

    drop(held);
    writer.end_sweep(SweepStats::default());

    assert_eq!(writer.large.outstanding(), outstanding - 1);
}

#[test]
fn a_clone_held_past_eviction_keeps_a_heap_buffer_out_of_the_pool_until_it_drops() {
    a_held_clone_returns_its_buffer_only_when_it_drops(open_tiny::<Id>(
        LARGE_SEGMENT,
        LARGE_POOL,
        1,
    ));
}

#[test]
fn a_clone_held_past_eviction_keeps_a_slot_buffer_out_of_the_pool_until_it_drops() {
    a_held_clone_returns_its_buffer_only_when_it_drops(slotted());
}

#[test]
fn a_record_in_the_slot_area_holds_a_file_offset_and_its_segment_holds_its_buffer_until_release() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = slotted();
    put_filled(&mut writer, MARK, LARGE_DATA);
    writer.end_sweep(SweepStats::default());
    let (held, payload) = large_record(&mut ports[0]);
    ports.clear();
    let area = writer.journal.layout.area.clone().unwrap();
    let slot_at = (payload.at() - u64::from(payload.offset)) as usize;
    let segment = &observer.journal.layout.pool[writer.open.as_ref().unwrap().slot()];
    let reads_the_slot =
        |master: &Bytes| std::ptr::eq(master.as_ptr(), area.region.at(slot_at).as_ptr());
    assert!((area.plan.large_at..area.plan.file_len).contains(&slot_at));
    // SAFETY: nothing was evicted, so the segment still holds its buffers
    assert!(unsafe { segment.held(payload.handle) }.is_some_and(reads_the_slot));

    for byte in 0..MANY_PUTS {
        put_large(&mut writer, byte);
    }

    assert!(observer.tail() > 0, "the first segment was evicted");
    // SAFETY: the writer is idle, so nothing releases a seat while it is read
    assert!(!unsafe { segment.held(payload.handle) }.is_some_and(reads_the_slot));
    assert!(held.iter().all(|byte| *byte == MARK));
}

#[test]
fn every_large_commit_asks_its_owner_for_its_bytes_exactly_once() {
    const PUTS: u8 = 7;
    let Opened { mut writer, .. } = open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1);

    for byte in 0..PUTS {
        put_large(&mut writer, byte);
    }

    assert_eq!(writer.journal.layout.returns.asked(), usize::from(PUTS));
}

#[test]
fn a_session_holding_a_large_buffer_after_eviction_keeps_its_slot_out_of_the_pool() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = slotted();
    put_filled(&mut writer, MARK, LARGE_DATA);
    writer.end_sweep(SweepStats::default());
    let (held, at) = held_large(&mut ports[0]);
    ports.clear();

    for byte in 0..MANY_PUTS {
        put_large(&mut writer, byte);
        let (octave, slot) = slot_of(&writer, at);
        assert!(!writer.large.free_slots(octave).contains(&slot));
    }

    assert!(observer.tail() > 0, "the first segment was evicted");
    assert!(held.iter().all(|byte| *byte == MARK));
}

#[test]
fn the_region_is_unmapped_only_after_the_last_handle_to_a_large_buffer_drops() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = slotted();
    put_filled(&mut writer, MARK, LARGE_DATA);
    writer.end_sweep(SweepStats::default());
    let (held, _) = held_large(&mut ports[0]);
    let region = Arc::downgrade(&writer.journal.layout.area.as_ref().unwrap().region);

    drop((writer, ports, observer));

    assert!(region.upgrade().is_some());
    assert!(held.iter().all(|byte| *byte == MARK));
    drop(held);
    assert!(region.upgrade().is_none());
}

#[test]
fn releasing_a_spare_clears_its_slot_and_frees_it_for_its_octave() {
    let Opened { mut writer, .. } = slotted();
    let mut draft = writer.draft(Room {
        prefix: 0,
        data: LARGE_DATA,
        suffix: 0,
    });
    writer.write(&mut draft, &[MARK; LARGE_DATA]);
    writer.discard(draft);
    let area = writer.journal.layout.area.clone().unwrap();
    let octave = Octaves::octave_of(LARGE_CLASS);
    let at = area.octave_at(octave);
    assert_eq!(area.region.bytes(at, LARGE_DATA), &[MARK; LARGE_DATA][..]);

    assert!(writer.large.release_largest());

    assert!(
        area.region
            .bytes(at, LARGE_CLASS)
            .iter()
            .all(|byte| *byte == 0)
    );
    assert_eq!(writer.large.free_slots(octave), [0]);
}

struct Drafting<const ROOM: usize>;

impl<const ROOM: usize> Source for Drafting<ROOM> {
    type Meta = Id;
    const LARGEST_DRAFT: usize = ROOM;

    fn poll(&mut self, _: &mut Writer<Id>) -> Polled {
        Polled::End
    }

    fn idle(&mut self) {}
}

fn pumped<const ROOM: usize>(opened: Opened<Id>) -> Result<(), ConfigError> {
    let (shutdown, _stop) = ShutdownSignal::manual();
    Pump::new(Drafting::<ROOM>, opened.writer, shutdown).map(drop)
}

#[test]
fn a_pump_refuses_a_source_whose_largest_draft_its_shared_journal_has_no_place_for() {
    const BEYOND: usize = 64 << 20;
    const WITHIN: usize = AREA_LARGEST + DRAFT_SLACK;

    assert!(matches!(
        pumped::<BEYOND>(slotted()),
        Err(ConfigError::DraftTooLarge { room: BEYOND, .. })
    ));
    assert!(pumped::<WITHIN>(slotted()).is_ok());
    assert!(pumped::<BEYOND>(open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1)).is_ok());
}

#[test]
fn a_source_of_inline_drafts_is_pumped_by_every_journal_and_its_largest_room_is_placed_inline() {
    const SMALLEST: usize = INLINE_DRAFTS + 1;
    let octaves = Octaves::sized(AREA_MEMORY, SMALLEST, AREA_DRAFTS).unwrap();
    let smallest = || open_tiny_slotted::<Id>(LARGE_SEGMENT, LARGE_POOL, 1, octaves);

    assert!(pumped::<INLINE_DRAFTS>(smallest()).is_ok());
    assert!(pumped::<SMALLEST>(smallest()).is_ok());
    assert!(pumped::<INLINE_DRAFTS>(open_tiny::<Id>(LARGE_SEGMENT, LARGE_POOL, 1)).is_ok());
    let Opened { mut writer, .. } = smallest();
    let draft = writer.draft(Room {
        prefix: 0,
        data: INLINE_DRAFTS,
        suffix: 0,
    });
    assert!(matches!(draft.home, Home::Arena { .. }));
    writer.discard(draft);
}

#[test]
fn the_largest_room_a_shared_journal_holds_can_be_drafted_and_one_byte_more_is_refused() {
    let Opened { mut writer, .. } = slotted();
    let Err(ConfigError::DraftTooLarge { largest, .. }) = writer.holds(usize::MAX) else {
        panic!("no journal holds a room of the whole address space");
    };

    assert!(writer.holds(largest).is_ok());
    assert!(writer.holds(largest + 1).is_err());
    assert!(writer.holds(0).is_ok());
    let draft = writer.draft(Room {
        prefix: 0,
        data: largest,
        suffix: 0,
    });
    writer.discard(draft);
}

#[test]
fn no_journal_holds_a_room_longer_than_a_record_can_name() {
    let Opened { writer, .. } = open_tiny::<Id>(SEGMENT, 4, 1);

    assert!(writer.holds(LARGEST_ROOM).is_ok());
    assert!(writer.holds(LARGEST_ROOM + 1).is_err());
}

#[test]
#[should_panic(expected = "no larger than the largest update")]
fn a_draft_beyond_the_largest_update_the_journal_was_opened_for_is_refused() {
    let Opened { mut writer, .. } = slotted();

    let _ = writer.draft(Room {
        prefix: 0,
        data: 64 << 20,
        suffix: 0,
    });
}

const TWO_SLOTS: usize = 2;
const SLOT_BOUND: usize = 64 << 10;
const SLOT_CLASS: usize = 40 << 10;
const OTHER_CLASS: usize = 60 << 10;

fn two_slotted() -> Opened<Id> {
    open_tiny_with_slots::<Id>(LARGE_SEGMENT, LARGE_POOL, SLOT_BOUND, TWO_SLOTS)
}

fn large_room(data: usize) -> Room {
    Room {
        prefix: 0,
        data,
        suffix: 0,
    }
}

#[test]
fn a_large_draft_is_refused_while_every_slot_of_its_octave_is_under_an_open_draft() {
    let Opened { mut writer, .. } = two_slotted();
    let mut open: Vec<Draft> = (0..TWO_SLOTS)
        .map(|_| writer.draft(large_room(SLOT_CLASS)))
        .collect();

    assert!(writer.try_draft(large_room(SLOT_CLASS)).is_none());
    assert!(writer.try_draft(large_room(OTHER_CLASS)).is_none());
    let inline = writer.try_draft(large_room(SMALL)).expect("an inline room");

    writer.discard(open.pop().expect("an open draft"));
    let again = writer.try_draft(large_room(SLOT_CLASS));
    assert!(again.is_some());
    assert!(writer.try_draft(large_room(SLOT_CLASS)).is_none());
    open.extend(again);
    open.push(inline);
    open.into_iter().for_each(|draft| writer.discard(draft));
}

#[test]
fn a_spare_of_another_class_gives_up_its_slot_to_a_draft_the_octave_has_no_other_slot_for() {
    let Opened { mut writer, .. } = two_slotted();
    let open: Vec<Draft> = (0..TWO_SLOTS)
        .map(|_| writer.draft(large_room(SLOT_CLASS)))
        .collect();
    open.into_iter().for_each(|draft| writer.discard(draft));

    let first = writer.try_draft(large_room(OTHER_CLASS));
    let second = writer.try_draft(large_room(OTHER_CLASS));

    assert!(first.is_some() && second.is_some());
    assert!(writer.try_draft(large_room(OTHER_CLASS)).is_none());
    first
        .into_iter()
        .chain(second)
        .for_each(|draft| writer.discard(draft));
}

#[test]
#[should_panic(expected = "a free slot")]
fn a_draft_that_must_be_taken_panics_when_its_octave_has_no_slot_free() {
    let Opened { mut writer, .. } = two_slotted();
    let _open: Vec<Draft> = (0..=TWO_SLOTS)
        .map(|_| writer.draft(large_room(SLOT_CLASS)))
        .collect();
}

#[test]
fn the_pool_is_conserved_and_evicted_segments_held_by_ports_stay_within_the_pin_slots() {
    const PORTS: usize = 2;
    let Opened {
        mut writer, ports, ..
    } = open_tiny::<Id>(SEGMENT, 6 + PIN_SLOTS * PORTS, PORTS);
    let mut ports: Vec<Port<Id>> = ports;
    let mut cursors: Vec<_> = ports.iter().map(|port| port.start()).collect();
    for byte in 0..=u8::MAX {
        put_filled(&mut writer, byte, BIG);
        writer.end_sweep(SweepStats::default());
        for (port, cursor) in ports.iter_mut().zip(&mut cursors) {
            if byte % 7 == 0 {
                let _ = port.read(cursor);
            }
        }
        assert_eq!(accounted(&writer), writer.journal.layout.pool.len());
        assert!(writer.draining.len() <= PIN_SLOTS * PORTS);
        assert!(writer.older.len() < writer.journal.layout.live);
    }
}

#[test]
fn a_draft_committed_as_its_evicted_segment_is_recycled_under_it_keeps_its_bytes() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 2 + PIN_SLOTS, 1);
    let held = drafted(&mut writer, 0xEE);
    let Home::Arena {
        slot: held_slot, ..
    } = held.home
    else {
        panic!("a small draft lives in the arena");
    };
    let is_draining = |writer: &Writer<Id>| {
        let mut draining = writer.draining.iter();
        draining.any(|draining| draining.slot == held_slot)
    };
    while !is_draining(&writer) {
        put_filled(&mut writer, 1, BIG);
    }
    writer.end_sweep(SweepStats::default());
    payloads(&mut ports[0]);
    let pinned = writer.open.as_ref().map(|open| open.number);
    while writer.open.as_ref().map(|open| open.number) == pinned {
        put_filled(&mut writer, 2, BIG);
    }
    while writer.has_room(SMALL) {
        put_filled(&mut writer, 3, SMALL);
    }

    writer.commit(Sealed::new(held, Id(0xEE), 0xEE));
    writer.end_sweep(SweepStats::default());

    assert_eq!(writer.relocations, 1);
    assert_eq!(writer.open.as_ref().map(|open| open.slot), Some(held_slot));
    let found = payloads(&mut ports[0]);
    assert_eq!(found.last(), Some(&(0xEE, vec![0xEE; SMALL])));
}

#[test]
fn a_draft_that_outlives_its_segment_while_the_pool_starves_is_abandoned_and_reported() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 2 + PIN_SLOTS, 1);
    let mut drafts: Vec<Draft> = Vec::new();
    for byte in 0..4u8 {
        drafts.push(drafted(&mut writer, byte));
        put_filled(&mut writer, byte, BIG);
        put_filled(&mut writer, byte, BIG);
    }
    for byte in 4..12u8 {
        put_filled(&mut writer, byte, BIG);
        put_filled(&mut writer, byte, BIG);
    }
    writer.end_sweep(SweepStats::default());
    for (byte, draft) in drafts.into_iter().enumerate() {
        writer.commit(Sealed::new(draft, Id(byte as u8 + 100), 1));
    }
    writer.end_sweep(SweepStats::default());
    let port = &mut ports[0];
    let mut cursor = port.start();
    let mut gaps = 0;
    loop {
        match port.read(&mut cursor) {
            Read::Record(record) => {
                gaps += usize::from(matches!(
                    record.kind(),
                    KindRef::Gap {
                        cause: Cause::Abandoned,
                        ..
                    }
                ));
            }
            Read::Lapped { .. } => {}
            Read::Idle | Read::Ended(_) => break,
        }
    }
    assert!(gaps >= 1, "an abandoned draft must be reported as a gap");
}

#[test]
fn a_publisher_claiming_the_largest_loss_and_horizon_cannot_overflow_the_counters() {
    let Opened { mut writer, .. } = open_tiny::<Id>(SEGMENT, 8, 1);
    let cause = Cause::Dropped {
        lane: 0,
        events: u64::MAX,
    };

    writer.gap(cause, Lost::AtMost(u64::MAX));
    writer.gap(cause, Lost::AtMost(u64::MAX));

    assert_eq!(writer.stats().lost_events, u64::MAX);
}

const NO_REPLAY: Result<Cursor, Incomplete> = Err(Incomplete {
    complete_from: Some(u64::MAX),
});

fn put_at_the_largest_horizon(writer: &mut Writer<Id>) {
    writer.put(&[1; SMALL], Id(1), u64::MAX);
    writer.end_sweep(SweepStats::default());
}

#[test]
fn a_first_event_at_the_largest_horizon_leaves_no_replay_complete() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 8, 1);

    put_at_the_largest_horizon(&mut writer);

    assert_eq!(ports[0].cursor_from(u64::MAX), NO_REPLAY);
    assert_eq!(payloads(&mut ports[0]).len(), 1);
}

#[test]
fn a_floor_past_a_horizon_one_below_the_largest_position_is_the_floor_past_the_largest() {
    let floor_past = |horizon: u64| {
        let Opened {
            mut writer,
            mut ports,
            observer,
        } = open_tiny::<Id>(SEGMENT, 8, 1);
        writer.put(&[1; SMALL], Id(1), horizon);
        writer.put(&[1; SMALL], Id(1), u64::MAX);
        writer.end_sweep(SweepStats::default());
        (observer.complete_from(), ports[0].cursor_from(u64::MAX))
    };

    let (below, replay) = floor_past(u64::MAX - 2);
    assert_eq!(below, Some(u64::MAX - 1));
    assert!(replay.is_ok());
    assert_eq!(floor_past(u64::MAX - 1), (Some(u64::MAX), NO_REPLAY));
    assert_eq!(floor_past(u64::MAX), (Some(u64::MAX), NO_REPLAY));
}

#[test]
fn a_loss_of_unknown_extent_at_the_largest_horizon_resumes_at_it_and_leaves_no_replay_complete() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    writer.put(&[1; SMALL], Id(1), 7);
    put_at_the_largest_horizon(&mut writer);
    assert!(ports[0].cursor_from(8).is_ok());

    writer.gap(Cause::Torn { lane: 0 }, Lost::Unknown);
    put_at_the_largest_horizon(&mut writer);

    assert_eq!(gap_resumes(&mut ports[0]), vec![u64::MAX]);
    assert_eq!(ports[0].cursor_from(u64::MAX), NO_REPLAY);
}

#[test]
fn a_generation_started_at_the_largest_horizon_resumes_at_it_and_leaves_no_replay_complete() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    writer.put(&[1; SMALL], Id(1), 7);
    put_at_the_largest_horizon(&mut writer);

    writer.gap(Cause::Reconnected, Lost::Unknown);
    writer.end_sweep(SweepStats::default());

    assert_eq!(gap_resumes(&mut ports[0]), vec![u64::MAX]);
    assert_eq!(writer.stats().horizon, u64::MAX);
    assert_eq!(ports[0].cursor_from(u64::MAX), NO_REPLAY);
}

#[test]
fn a_segment_evicted_at_the_largest_horizon_leaves_no_replay_complete() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    writer.put(&[1; SMALL], Id(1), u64::MAX - 2);
    writer.end_sweep(SweepStats::default());
    assert!(ports[0].cursor_from(u64::MAX).is_ok());

    while observer.tail() == 0 {
        put_at_the_largest_horizon(&mut writer);
    }

    assert_eq!(ports[0].cursor_from(u64::MAX), NO_REPLAY);
}

#[test]
fn the_floor_never_moves_back_once_it_reached_the_largest_position() {
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    put_at_the_largest_horizon(&mut writer);

    writer.gap(Cause::Reconnected, Lost::Unknown);
    writer.gap(Cause::Torn { lane: 0 }, Lost::AtMost(3));
    writer.put(&[1; SMALL], Id(1), 3);
    writer.end_sweep(SweepStats::default());

    assert_eq!(observer.complete_from(), Some(u64::MAX));
}

fn floor_after_a_generation(first: &[u64]) -> (Option<u64>, Vec<u64>) {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    writer.put(&[1; SMALL], Id(1), 7);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    for position in first {
        writer.put(&[2; SMALL], Id(2), *position);
    }
    writer.end_sweep(SweepStats::default());
    (observer.complete_from(), gap_resumes(&mut ports[0]))
}

#[test]
fn the_first_event_of_a_generation_past_its_resume_raises_the_floor_to_itself() {
    assert_eq!(floor_after_a_generation(&[]), (Some(8), vec![8]));
    assert_eq!(floor_after_a_generation(&[9]), (Some(9), vec![8]));
    assert_eq!(floor_after_a_generation(&[12]), (Some(12), vec![8]));
    assert_eq!(floor_after_a_generation(&[12, 30]), (Some(12), vec![8]));
    assert_eq!(floor_after_a_generation(&[u64::MAX]).0, Some(u64::MAX));
}

#[test]
fn a_generation_whose_first_event_is_at_its_resume_or_behind_it_is_replayed_whole_from_the_resume()
{
    assert_eq!(floor_after_a_generation(&[8]), (Some(8), vec![8]));
    assert_eq!(floor_after_a_generation(&[3]), (Some(8), vec![8]));
    assert_eq!(floor_after_a_generation(&[7, 12]), (Some(8), vec![8]));

    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    writer.put(&[1; SMALL], Id(1), 7);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    writer.put(&[2; SMALL], Id(2), 3);
    writer.end_sweep(SweepStats::default());
    let mut cursor = ports[0].cursor_from(8).expect("a replay from the resume");
    let Read::Record(record) = ports[0].read(&mut cursor) else {
        panic!("the first event of the generation");
    };
    assert!(matches!(record.kind(), KindRef::Event(event) if event.position == 3));
}

#[test]
fn a_loss_of_unknown_extent_before_the_first_event_of_a_generation_refuses_a_replay_from_its_resume()
 {
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    writer.put(&[1; SMALL], Id(1), 7);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    writer.gap(Cause::Torn { lane: 0 }, Lost::Unknown);
    writer.put(&[2; SMALL], Id(2), 3);
    writer.end_sweep(SweepStats::default());

    assert_eq!(observer.complete_from(), Some(9));
}

#[test]
fn a_loss_of_unknown_extent_still_pending_when_a_generation_starts_refuses_a_replay_from_its_resume()
 {
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    writer.put(&[1; SMALL], Id(1), 7);
    writer.gap(Cause::Torn { lane: 0 }, Lost::Unknown);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    assert_eq!(observer.complete_from(), Some(8));
    writer.put(&[2; SMALL], Id(2), 3);
    writer.end_sweep(SweepStats::default());

    assert_eq!(observer.complete_from(), Some(9));
}

#[test]
fn a_generation_started_before_any_event_leaves_the_floor_to_its_first_event() {
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    writer.gap(Cause::Reconnected, Lost::Unknown);
    writer.put(&[2; SMALL], Id(2), 5);
    writer.end_sweep(SweepStats::default());

    assert_eq!(observer.complete_from(), Some(6));
}

fn slots_of(observer: &Observer<Id>) -> u64 {
    1 << observer.journal.layout.shift
}

#[test]
fn the_head_is_stored_before_the_tail_passes_it_when_a_segment_with_unpublished_records_is_evicted()
{
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(SEGMENT, 1 + PIN_SLOTS, 1);
    let slots = slots_of(&observer);

    put_filled(&mut writer, 1, BIG);
    assert_eq!((observer.head(), observer.tail()), (0, 0));
    put_filled(&mut writer, 2, BIG);

    assert_eq!(observer.tail(), slots, "the first segment was evicted");
    assert_eq!(observer.head(), slots);
    assert_eq!(observer.retained_records(), 0);
    writer.end_sweep(SweepStats::default());
    assert_eq!(observer.head(), slots + 1);
}

#[test]
fn the_head_is_stored_at_the_tail_when_a_segment_sealed_early_is_evicted_with_every_record_published()
 {
    let Opened {
        mut writer,
        observer,
        ..
    } = open_tiny::<Id>(SEGMENT, 1 + PIN_SLOTS, 1);
    let slots = slots_of(&observer);
    put_filled(&mut writer, 1, BIG);
    writer.end_sweep(SweepStats::default());
    assert_eq!(observer.head(), 1);

    let draft = writer.draft(Room {
        prefix: 0,
        data: BIG,
        suffix: 0,
    });

    assert_eq!(
        observer.tail(),
        slots,
        "the segment sealed early was evicted"
    );
    assert_eq!(observer.head(), slots);
    assert_eq!(observer.retained_records(), 0);
    writer.discard(draft);
}

#[test]
fn a_head_stored_for_an_eviction_covers_every_record_of_the_segments_that_stay() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(SEGMENT, 2 + PIN_SLOTS, 1);
    let slots = slots_of(&observer);

    put_filled(&mut writer, 1, BIG);
    put_filled(&mut writer, 2, BIG);
    assert_eq!((observer.head(), observer.tail()), (0, 0));
    put_filled(&mut writer, 3, BIG);

    assert_eq!(observer.tail(), slots, "the first segment was evicted");
    assert_eq!(observer.head(), slots + 1);
    let mut cursor = ports[0].cursor_from(0).map(|cursor| cursor.position());
    assert_eq!(
        cursor,
        Err(Incomplete {
            complete_from: Some(2)
        })
    );
    cursor = ports[0].cursor_from(2).map(|cursor| cursor.position());
    assert_eq!(cursor, Ok(slots));
    writer.end_sweep(SweepStats::default());
    assert_eq!(observer.head(), 2 * slots + 1);
    assert_eq!(payloads(&mut ports[0]).len(), 2);
}

fn gap_resumes(port: &mut Port<Id>) -> Vec<u64> {
    let mut cursor = port.start();
    let mut found = Vec::new();
    loop {
        match port.read(&mut cursor) {
            Read::Record(record) => {
                if let KindRef::Gap { resume, .. } = record.kind() {
                    found.push(resume);
                }
            }
            Read::Lapped { .. } => {}
            Read::Idle | Read::Ended(_) => return found,
        }
    }
}

fn framed_room() -> Room {
    Room {
        prefix: 0,
        data: 8,
        suffix: 8,
    }
}

#[test]
fn bytes_written_after_a_suffix_was_framed_drop_the_suffix_and_the_wire_stays_inside_the_draft() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 4, 1);
    let mut draft = writer.draft(framed_room());
    writer.frame(&mut draft).put_suffix(&[7; 8]);
    writer.write(&mut draft, &[1; 16]);
    let sealed = Sealed::new(draft, Id(1), 1);

    assert_eq!(writer.wire(&sealed), &[1; 16]);
    writer.commit(sealed);
    writer.end_sweep(SweepStats::default());

    assert_eq!(payloads(&mut ports[0]), vec![(1, vec![1; 16])]);
}

#[test]
#[should_panic]
fn a_suffix_longer_than_what_the_data_left_of_the_draft_is_refused() {
    let Opened { mut writer, .. } = open_tiny::<Id>(SEGMENT, 4, 1);
    let mut draft = writer.draft(framed_room());
    writer.write(&mut draft, &[1; 12]);

    writer.frame(&mut draft).put_suffix(&[7; 8]);
}

#[test]
#[should_panic]
fn a_prefix_longer_than_its_room_is_refused() {
    let Opened { mut writer, .. } = open_tiny::<Id>(SEGMENT, 4, 1);
    let mut draft = writer.draft(framed_room());

    writer.frame(&mut draft).put_prefix(&[7; 1]);
}

#[test]
#[should_panic(expected = "a draft's room is larger than a record can name")]
fn a_room_whose_parts_overflow_when_added_is_refused() {
    let Opened { mut writer, .. } = open_tiny::<Id>(SEGMENT, 4, 1);

    let _ = writer.draft(Room {
        prefix: usize::MAX,
        data: 2,
        suffix: 0,
    });
}

#[test]
#[should_panic(expected = "a draft's room is larger than a record can name")]
fn a_room_longer_than_a_record_can_name_is_refused_before_any_memory_is_taken() {
    let Opened { mut writer, .. } = open_tiny::<Id>(SEGMENT, 4, 1);

    let _ = writer.draft(Room {
        prefix: 0,
        data: u32::MAX as usize,
        suffix: 1,
    });
}

fn two_writers() -> (Writer<Id>, Writer<Id>) {
    let first = open_tiny::<Id>(SEGMENT, 4, 1).writer;
    let second = open_tiny::<Id>(SEGMENT, 4, 1).writer;
    (first, second)
}

#[test]
#[should_panic(expected = "a draft belongs to the journal that made it")]
fn a_draft_cannot_be_written_through_the_writer_of_another_journal() {
    let (mut first, mut second) = two_writers();
    let mut draft = first.draft(framed_room());

    second.write(&mut draft, &[1; 8]);
}

#[test]
#[should_panic(expected = "a draft belongs to the journal that made it")]
fn a_draft_cannot_be_framed_through_the_writer_of_another_journal() {
    let (mut first, mut second) = two_writers();
    let mut draft = first.draft(framed_room());

    second.frame(&mut draft).put_suffix(&[1; 8]);
}

#[test]
#[should_panic(expected = "a draft belongs to the journal that made it")]
fn a_draft_cannot_be_read_through_the_writer_of_another_journal() {
    let (mut first, second) = two_writers();
    let sealed = Sealed::new(drafted(&mut first, 1), Id(1), 1);

    let _ = second.wire(&sealed);
}

#[test]
#[should_panic(expected = "a draft belongs to the journal that made it")]
fn a_draft_cannot_be_committed_to_another_journal() {
    let (mut first, mut second) = two_writers();
    let sealed = Sealed::new(drafted(&mut first, 1), Id(1), 1);

    second.commit(sealed);
}

#[test]
#[should_panic(expected = "a draft belongs to the journal that made it")]
fn a_draft_cannot_be_discarded_into_another_journal() {
    let (mut first, mut second) = two_writers();
    let draft = drafted(&mut first, 1);

    second.discard(draft);
}
