use {
    super::*,
    crate::journal::record::Record,
    crate::journal::{Ended, KindRef, Opened, SweepStats, Writer, open_tiny},
    std::{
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
