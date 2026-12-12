use {
    super::*,
    crate::journal::record::Record,
    crate::journal::{
        Ended, KindRef, NO_COMPLETE_REPLAY, Opened, Room, SweepStats, Writer, open_tiny,
    },
    std::{
        sync::atomic::Ordering::Release,
        thread,
        time::{Duration, Instant},
    },
};

const SEGMENT: usize = 4096;
const READERS: usize = 4;
const LIVE: usize = 8;
const RUN: Duration = Duration::from_secs(2);
const MIRI_RECORDS: u64 = 1_500;
const SMALL: usize = 100;
const BIG: usize = 1_500;

#[derive(Clone, Copy)]
struct Id(u64);

fn fill(seq: u64, index: usize) -> u8 {
    (seq.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 56) as u8 ^ index as u8
}

fn put(writer: &mut Writer<Id>, seq: u64, len: usize) {
    let bytes: Vec<u8> = (0..len).map(|index| fill(seq, index)).collect();
    writer.put(&bytes, Id(seq), seq);
}

fn checked(read: Read<'_, Id>) -> Option<u64> {
    let Read::Record(record) = read else {
        return None;
    };
    let KindRef::Event(event) = record.kind() else {
        panic!("no gaps expected");
    };
    let seq = event.meta.0;
    assert!(
        event
            .payload
            .bytes()
            .iter()
            .enumerate()
            .all(|(index, byte)| *byte == fill(seq, index)),
        "a payload changed while pinned"
    );
    Some(seq)
}

fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn a_pinned_segment_is_never_reused() {
    let Opened {
        mut writer, ports, ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS * READERS, READERS);
    let readers: Vec<_> = ports
        .into_iter()
        .enumerate()
        .map(|(index, mut port)| {
            thread::spawn(move || {
                let mut cursor = port.start();
                let (mut last, mut evictions, mut rng) = (None, 0u64, 0x1234_5678 + index as u64);
                loop {
                    match port.read(&mut cursor) {
                        Read::Ended(_) => return evictions,
                        Read::Lapped { .. } => evictions += 1,
                        Read::Idle => thread::yield_now(),
                        read @ Read::Record(_) => {
                            let seq = checked(read).unwrap();
                            assert!(last.is_none_or(|last| seq > last), "reordered");
                            last = Some(seq);
                            if xorshift(&mut rng).is_multiple_of(4_000) {
                                thread::sleep(Duration::from_micros(200));
                            }
                        }
                    }
                }
            })
        })
        .collect();

    let started = Instant::now();
    let (mut seq, mut rng) = (0, 99u64);
    while cfg!(miri) && seq < MIRI_RECORDS || !cfg!(miri) && started.elapsed() < RUN {
        for _ in 0..256 {
            put(&mut writer, seq, (xorshift(&mut rng) % 300) as usize);
            seq += 1;
        }
        writer.end_sweep(SweepStats::default());
    }
    writer.close(Ended::SourceExhausted);
    let evictions: u64 = readers.into_iter().map(|r| r.join().unwrap()).sum();
    assert!(seq > 0 && (cfg!(miri) || evictions > 0));
}

fn pinned(port: &Port<Id>) -> Vec<u64> {
    port.pins.iter().flatten().map(|pin| pin.number).collect()
}

// one thread writes and reads, so a writer that waited for a pin would wait for ever: the test ends only if no append ever waits
#[test]
fn ports_that_stopped_reading_with_two_segments_pinned_each_never_make_the_writer_wait() {
    const POOLS_FLOODED: u64 = if cfg!(miri) { 2 } else { 20 };
    const FLOODED_SEGMENTS: u64 = POOLS_FLOODED * (LIVE + PIN_SLOTS * READERS) as u64;
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS * READERS, READERS);
    let shift = ports[0].journal.layout.shift;
    let segments_written = |observer: &crate::journal::Observer<Id>| observer.head() >> shift;
    let mut seq = 0;
    for (index, port) in ports.iter_mut().enumerate() {
        let second_of_its_pair = (PIN_SLOTS * index + 1) as u64;
        while segments_written(&observer) < second_of_its_pair {
            put(&mut writer, seq, SMALL);
            writer.end_sweep(SweepStats::default());
            seq += 1;
        }
        let mut cursor = port.start();
        while checked(port.read(&mut cursor)).is_some() {}
    }
    let held: Vec<u64> = ports.iter().flat_map(pinned).collect();
    let mut distinct = held.clone();
    distinct.sort_unstable();
    distinct.dedup();
    assert_eq!(distinct.len(), PIN_SLOTS * READERS, "{held:?}");

    let flooded_to = segments_written(&observer) + FLOODED_SEGMENTS;
    while segments_written(&observer) < flooded_to {
        put(&mut writer, seq, SMALL);
        writer.end_sweep(SweepStats::default());
        seq += 1;
    }

    assert_eq!(ports.iter().flat_map(pinned).collect::<Vec<_>>(), held);
    let oldest_kept = observer.tail() >> shift;
    assert!(held.iter().all(|number| *number < oldest_kept));
}

#[test]
fn a_segment_filled_exactly_is_sealed_before_the_head_reaches_its_end() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    let slots = 1u64 << port.journal.layout.shift;
    for seq in 0..slots {
        put(&mut writer, seq, 0);
    }
    writer.end_sweep(SweepStats::default());
    assert_eq!(observer.head(), slots);
    for seq in 0..slots {
        assert_eq!(checked(port.read(&mut cursor)), Some(seq));
    }
    assert!(matches!(port.read(&mut cursor), Read::Idle));
    assert_eq!(port.cursor_from(slots - 1).unwrap().position(), slots - 1);
    assert_eq!(port.cursor_from(slots + 5).unwrap().position(), slots);
    put(&mut writer, slots, 0);
    writer.end_sweep(SweepStats::default());
    assert_eq!(checked(port.read(&mut cursor)), Some(slots));
    assert!(matches!(port.read(&mut cursor), Read::Idle));
}

#[test]
fn a_segment_whose_arena_is_exhausted_is_sealed_and_the_next_record_opens_the_next() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    let slots = 1u64 << port.journal.layout.shift;
    let per_segment = SEGMENT / (BIG + size_of::<Record<Id>>());
    let total = per_segment as u64 * 3 + 1;
    for seq in 0..total {
        put(&mut writer, seq, BIG);
    }
    writer.end_sweep(SweepStats::default());
    assert_eq!(observer.head(), 3 * slots + 1);
    for seq in 0..total {
        assert_eq!(checked(port.read(&mut cursor)), Some(seq));
    }
    assert!(matches!(port.read(&mut cursor), Read::Idle));
    assert_eq!(
        port.cursor_from(per_segment as u64).unwrap().position(),
        slots
    );
}

#[test]
fn a_segment_evicted_under_a_pin_stays_readable_until_the_pin_moves_on() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 2 + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    for seq in 0..10 {
        put(&mut writer, seq, SMALL);
    }
    writer.end_sweep(SweepStats::default());
    assert_eq!(checked(port.read(&mut cursor)), Some(0));
    for seq in 10..30 {
        put(&mut writer, seq, BIG);
        writer.end_sweep(SweepStats::default());
    }
    let evicted_through = port.control.tail.load(Acquire);
    assert!(evicted_through > cursor.position());
    let mut expected = 1;
    loop {
        match port.read(&mut cursor) {
            Read::Lapped { .. } => break,
            read => assert_eq!(checked(read), Some(expected)),
        }
        expected += 1;
    }
    assert!(expected >= 10, "the pinned segment stayed readable");
    let mut last = None;
    while let Some(seq) = checked(port.read(&mut cursor)) {
        last = Some(seq);
    }
    assert_eq!(last, Some(29));
}

fn run_is_cleared(port: &Port<Id>) -> bool {
    port.run.start == port.run.end
}

#[test]
fn a_run_is_cleared_when_the_pin_it_rests_on_is_released_and_the_next_read_locates_again() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    let slots = 1u64 << port.journal.layout.shift;
    for seq in 0..3 * slots {
        put(&mut writer, seq, 0);
    }
    writer.end_sweep(SweepStats::default());
    assert_eq!(checked(port.read(&mut cursor)), Some(0));
    assert!(!run_is_cleared(&port));

    for number in 1..=PIN_SLOTS as u64 {
        assert!(matches!(port.lookup(number * slots), Lookup::Found(_)));
    }

    assert!(run_is_cleared(&port));
    assert_eq!(checked(port.read(&mut cursor)), Some(1));
    assert!(!run_is_cleared(&port));
}

#[test]
fn a_port_that_released_its_pins_does_not_read_a_recycled_segment_through_its_old_run() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let mut cursor = port.start();
    for seq in 0..4 {
        put(&mut writer, seq, SMALL);
    }
    writer.end_sweep(SweepStats::default());
    assert_eq!(checked(port.read(&mut cursor)), Some(0));
    port.release();
    assert!(run_is_cleared(&port));

    let mut seq = 4;
    while port.control.tail.load(Acquire) <= cursor.position() {
        put(&mut writer, seq, BIG);
        writer.end_sweep(SweepStats::default());
        seq += 1;
    }

    assert!(matches!(port.read(&mut cursor), Read::Lapped { .. }));
    assert!(run_is_cleared(&port));
}

#[test]
fn a_lookup_of_a_sequence_that_was_never_written_finds_no_record() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let slots = 1u64 << port.journal.layout.shift;
    put(&mut writer, 0, BIG);
    writer.end_sweep(SweepStats::default());

    assert!(matches!(port.lookup(0), Lookup::Found(record) if record.seq() == 0));
    for unwritten in [1, slots / 2, slots - 1, slots, 5 * slots] {
        assert!(
            matches!(port.lookup(unwritten), Lookup::Lapped { .. }),
            "sequence {unwritten}"
        );
    }
}

#[test]
fn a_lookup_past_the_seal_of_a_segment_that_was_sealed_early_finds_no_record() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let slots = 1u64 << port.journal.layout.shift;
    let per_segment = (SEGMENT / (BIG + size_of::<Record<Id>>())) as u64;
    for seq in 0..per_segment + 1 {
        put(&mut writer, seq, BIG);
    }
    writer.end_sweep(SweepStats::default());

    assert!(matches!(port.lookup(per_segment - 1), Lookup::Found(_)));
    assert!(matches!(port.lookup(per_segment), Lookup::Lapped { .. }));
    assert!(matches!(port.lookup(slots - 1), Lookup::Lapped { .. }));
    assert!(matches!(port.lookup(slots), Lookup::Found(record) if record.seq() == slots));
}

#[test]
fn a_lookup_finds_a_record_once_it_is_written_and_never_the_one_after() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let slots = 1u64 << port.journal.layout.shift;
    let per_segment = (SEGMENT / (BIG + size_of::<Record<Id>>())) as u64;
    for seq in 0..per_segment {
        assert!(matches!(port.lookup(seq), Lookup::Lapped { .. }), "{seq}");
        put(&mut writer, seq, BIG);
        assert!(matches!(port.lookup(seq), Lookup::Lapped { .. }), "{seq}");
        writer.end_sweep(SweepStats::default());
        assert!(matches!(port.lookup(seq), Lookup::Found(record) if record.seq() == seq));
        assert!(matches!(port.lookup(seq + 1), Lookup::Lapped { .. }));
    }

    put(&mut writer, per_segment, BIG);
    writer.end_sweep(SweepStats::default());

    assert!(matches!(port.lookup(per_segment - 1), Lookup::Found(_)));
    assert!(matches!(port.lookup(per_segment), Lookup::Lapped { .. }));
    assert!(matches!(port.lookup(slots), Lookup::Found(record) if record.seq() == slots));
    assert!(matches!(port.lookup(slots + 1), Lookup::Lapped { .. }));
}

#[test]
fn a_pin_slot_taken_over_by_an_earlier_segment_does_not_keep_how_far_the_later_one_was_written() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let slots = 1u64 << port.journal.layout.shift;
    let per_segment = (SEGMENT / (BIG + size_of::<Record<Id>>())) as u64;
    for seq in 0..3 * per_segment + 1 {
        put(&mut writer, seq, BIG);
    }
    writer.end_sweep(SweepStats::default());
    let last_of_third = 2 * slots + per_segment - 1;
    assert!(matches!(port.lookup(last_of_third), Lookup::Found(_)));
    assert!(matches!(port.lookup(slots), Lookup::Found(_)));

    assert!(matches!(port.lookup(per_segment), Lookup::Lapped { .. }));
    assert!(matches!(port.lookup(slots - 1), Lookup::Lapped { .. }));
    assert!(matches!(port.lookup(per_segment - 1), Lookup::Found(_)));
    assert!(
        port.pins.iter().flatten().all(|pin| pin.number != 2
            && pin.written <= (pin.number << port.journal.layout.shift) + per_segment),
        "the first segment took the slot of the third"
    );
}

fn small_room() -> Room {
    Room {
        prefix: 0,
        data: SMALL,
        suffix: 0,
    }
}

#[test]
fn a_cursor_asked_for_while_every_record_is_evicted_and_the_head_ends_a_segment_starts_at_the_head()
{
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, 1 + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let slots = 1u64 << port.journal.layout.shift;
    for seq in 0..slots {
        put(&mut writer, seq, 0);
    }
    writer.end_sweep(SweepStats::default());
    let draft = writer.draft(small_room());
    assert_eq!(port.tail(), slots, "the full segment was evicted");
    assert_eq!(port.head().position(), slots);

    assert_eq!(port.cursor_from(slots).unwrap().position(), slots);
    assert_eq!(port.cursor_from(slots + 9).unwrap().position(), slots);
    assert_eq!(
        port.cursor_from(0),
        Err(Incomplete {
            complete_from: Some(slots)
        })
    );
    writer.discard(draft);
}

#[test]
fn a_cursor_asked_for_while_the_head_ends_a_segment_that_was_sealed_early_counts_only_its_sealed_records()
 {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let slots = 1u64 << port.journal.layout.shift;
    let per_segment = (SEGMENT / (BIG + size_of::<Record<Id>>())) as u64;
    for seq in 0..per_segment {
        put(&mut writer, seq, BIG);
    }
    let draft = writer.draft(Room {
        prefix: 0,
        data: BIG,
        suffix: 0,
    });
    writer.end_sweep(SweepStats::default());
    assert_eq!(port.head().position(), slots, "the head opened a segment");

    for position in 1..per_segment {
        assert_eq!(port.cursor_from(position).unwrap().position(), position);
    }
    for position in per_segment..per_segment + 4 {
        assert_eq!(port.cursor_from(position).unwrap().position(), slots);
    }
    writer.discard(draft);
}

#[test]
fn a_tail_loaded_past_the_head_is_a_head_loaded_too_early_and_both_are_loaded_again() {
    let Opened {
        mut writer,
        mut ports,
        observer,
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let slots = 1u64 << port.journal.layout.shift;
    put(&mut writer, 0, SMALL);
    writer.end_sweep(SweepStats::default());
    let tail = &observer.journal.control.tail;

    tail.store(slots, Release);
    assert_eq!(port.first_reaching(0), None);
    tail.store(1, Release);
    assert_eq!(port.first_reaching(0), Some(1));
    tail.store(0, Release);
    assert_eq!(port.first_reaching(0), Some(0));
}

#[test]
fn a_lap_names_the_replay_floor_as_complete_from_does_unset_set_or_past_every_position() {
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<Id>(SEGMENT, LIVE + PIN_SLOTS, 1);
    let mut port = ports.remove(0);
    let mut seq = 0;
    while port.control.tail.load(Acquire) == 0 {
        put(&mut writer, seq, BIG);
        writer.end_sweep(SweepStats::default());
        seq += 1;
    }

    let unwritten = seq << port.journal.layout.shift;
    for (word, named) in [
        (0, None),
        (7, Some(7)),
        (u64::MAX, Some(NO_COMPLETE_REPLAY)),
    ] {
        port.control.complete_from.store(word, Release);
        let mut cursor = port.start();

        assert!(
            matches!(port.read(&mut cursor), Read::Lapped { resume } if resume == named),
            "{word}"
        );
        assert!(
            matches!(port.lookup(unwritten), Lookup::Lapped { resume } if resume == named),
            "{word}"
        );
        assert_eq!(port.complete_from(), named);
    }
}
