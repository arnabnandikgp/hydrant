use {
    super::{BIG, Id, Rig, SEGMENT, SMALL},
    crate::journal::{
        Cause, Incomplete, Lost, Opened, Room,
        follower::{Follower, memory::Memory},
        open_tiny,
    },
    std::sync::atomic::Ordering::Release,
};

fn cursor_of(rig: &Rig, position: u64) -> Result<u64, Incomplete> {
    let mut follower = rig.follower();
    follower.seek(position).map(|()| follower.cursor)
}

#[test]
fn seek_answers_incomplete_before_any_event_and_below_the_floor() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    assert_eq!(
        follower.seek(0),
        Err(Incomplete {
            complete_from: None
        })
    );

    rig.put_many(3, SMALL);
    rig.flood();
    let floor = rig.observer.complete_from().unwrap();

    assert_eq!(
        cursor_of(&rig, floor - 1),
        Err(Incomplete {
            complete_from: Some(floor)
        })
    );
    assert!(cursor_of(&rig, floor).is_ok());
}

#[test]
fn a_floor_at_the_largest_position_refuses_every_seek() {
    let rig = Rig::new();
    rig.writer.borrow_mut().put(&[1; SMALL], Id(0), u64::MAX);
    rig.publish();

    assert_eq!(
        cursor_of(&rig, u64::MAX),
        Err(Incomplete {
            complete_from: Some(u64::MAX)
        })
    );
}

#[test]
fn seek_lands_where_a_port_does_for_every_slot_of_a_capture_with_gaps_and_early_seals() {
    let rig = Rig::new();
    for step in 0..60 {
        rig.put(if step % 7 == 3 { BIG } else { SMALL });
        if step % 11 == 5 {
            rig.writer.borrow_mut().gap(
                Cause::Dropped { lane: 1, events: 2 },
                Lost::AtMost(step + 1),
            );
        }
        if step % 5 == 0 {
            rig.publish();
        }
    }
    rig.publish();
    let floor = rig.observer.complete_from().unwrap();
    assert!(floor > 1, "the capture has evicted segments");
    let mut port = rig.oracle_port();

    for position in 0..80 {
        let expected = port.cursor_from(position).map(|cursor| cursor.position());
        assert_eq!(cursor_of(&rig, position), expected, "position {position}");
    }
}

#[test]
fn seek_lands_on_the_first_record_whose_horizon_reaches_the_slot_even_when_earlier_events_have_lower_positions()
 {
    let Opened {
        mut writer,
        observer,
        ports: _ports,
    } = open_tiny::<Id>(SEGMENT, 8, 1);
    for id in 0..10u64 {
        writer.put(&[1; SMALL], Id(id), id * 2);
    }
    writer.end_sweep(crate::journal::SweepStats::default());
    let mut follower = Follower::<Id, _>::over(Memory::of(&observer), 0).unwrap();

    follower.seek(7).unwrap();

    assert_eq!(follower.cursor, 4);
}

#[test]
fn seek_counts_only_the_sealed_records_of_a_segment_sealed_early_when_the_head_ends_it() {
    let rig = Rig::new();
    let slots = 1u64 << rig.observer.journal.layout.shift;
    let last = [rig.put(BIG), rig.put(BIG)][1];
    let draft = rig.writer.borrow_mut().draft(Room {
        prefix: 0,
        data: BIG,
        suffix: 0,
    });
    rig.publish();
    assert_eq!(rig.observer.head(), slots, "the head opened a segment");
    let mut port = rig.oracle_port();

    assert_eq!(cursor_of(&rig, last), Ok(last));
    for position in 2..8 {
        let expected = port.cursor_from(position).map(|cursor| cursor.position());
        assert_eq!(cursor_of(&rig, position), expected, "position {position}");
        assert_eq!(cursor_of(&rig, position), Ok(slots), "position {position}");
    }
    rig.writer.borrow_mut().discard(draft);
}

#[test]
fn seek_starts_at_the_head_when_every_record_is_evicted_and_the_head_ends_a_segment() {
    let Opened {
        mut writer,
        observer,
        ports: _ports,
    } = open_tiny::<Id>(SEGMENT, 3, 1);
    let slots = 1u64 << observer.journal.layout.shift;
    for id in 0..slots {
        writer.put(&[], Id(id), id);
    }
    writer.end_sweep(crate::journal::SweepStats::default());
    let draft = writer.draft(Room {
        prefix: 0,
        data: SMALL,
        suffix: 0,
    });
    assert_eq!(observer.tail(), slots, "the full segment was evicted");
    let mut follower = Follower::<Id, _>::over(Memory::of(&observer), 0).unwrap();

    follower.seek(slots).unwrap();

    assert_eq!(follower.cursor, slots);
    assert_eq!(
        follower.seek(0),
        Err(Incomplete {
            complete_from: Some(slots)
        })
    );
    writer.discard(draft);
}

#[test]
fn seek_takes_a_tail_past_the_head_for_a_head_read_too_early_and_reads_both_again() {
    let rig = Rig::new();
    rig.put_many(3, SMALL);
    let slots = 1u64 << rig.observer.journal.layout.shift;
    let tail = &rig.observer.journal.control.tail;
    let mut follower = rig.follower();

    tail.store(slots, Release);
    assert_eq!(
        follower.seek(2),
        Err(Incomplete {
            complete_from: Some(1)
        })
    );
    tail.store(3, Release);
    assert_eq!(follower.seek(2).map(|()| follower.cursor), Ok(3));
    tail.store(0, Release);
    assert_eq!(follower.seek(2).map(|()| follower.cursor), Ok(2));
}
