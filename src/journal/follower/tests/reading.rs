use {
    super::{BIG, Id, Rig, Row, SEGMENT, SMALL, drain, fill},
    crate::journal::{
        Cause, Ended, Lost, NO_COMPLETE_REPLAY, Opened, SweepStats,
        follower::{
            Copied, Follower, Next, Parked, Spare, Transport, Width, geometry::COMPLETE_FROM_AT,
            memory::Memory,
        },
        open_tiny,
    },
    std::io,
};

#[test]
fn an_empty_journal_is_idle_and_one_published_event_is_returned_with_every_field() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    assert!(matches!(follower.next(), Next::Idle));

    let id = rig.put(SMALL);
    rig.publish();

    match follower.next() {
        Next::Event(event) => {
            assert_eq!(event.seq, 0);
            assert_eq!(event.position, id);
            assert_eq!(event.horizon, id);
            assert_eq!(*event.meta, Id(id));
            assert_eq!(event.len, SMALL);
        }
        other => panic!("{other:?}"),
    }
    assert!(matches!(follower.next(), Next::Idle));
}

#[test]
fn the_held_seq_is_that_of_the_event_returned_last_and_none_otherwise() {
    let rig = Rig::new();
    let mut follower = rig.follower();
    assert_eq!(follower.held_seq(), None);
    rig.put_many(2, SMALL);
    rig.publish();

    assert!(matches!(follower.next(), Next::Event(_)));
    assert_eq!(follower.held_seq(), Some(0));
    assert!(matches!(follower.next(), Next::Event(_)));
    assert_eq!(follower.held_seq(), Some(1));
    assert!(matches!(follower.next(), Next::Idle));
    assert_eq!(follower.held_seq(), None);
}

#[test]
fn an_unpublished_record_is_not_visible_until_the_head_moves() {
    let rig = Rig::new();
    let mut follower = rig.follower();

    rig.put(SMALL);

    assert!(matches!(follower.next(), Next::Idle));
    rig.publish();
    assert!(matches!(follower.next(), Next::Event(_)));
}

#[test]
fn a_follower_starts_at_the_head_it_found_at_attach() {
    let rig = Rig::new();
    rig.put_many(3, SMALL);

    let mut follower = rig.follower();
    let last = rig.put(SMALL);
    rig.publish();

    assert_eq!(drain(&mut follower).len(), 1);
    assert_eq!(follower.cursor, 4);
    assert_eq!(last, 3);
}

#[test]
fn a_follower_returns_every_record_a_port_returns_across_full_and_sealed_early_segments() {
    let rig = Rig::new();
    let mut follower = rig.follower_from_start();
    rig.put_many(6, SMALL);
    rig.put_many(9, BIG);
    rig.put_many(5, 0);
    rig.put_many(2, BIG);

    let seen = drain(&mut follower);

    assert_eq!(seen, rig.oracle());
    assert!(seen.len() >= 20);
    assert!(
        seen.iter()
            .any(|row| matches!(row, Row::Event { seq, .. } if *seq >= 32))
    );
}

#[test]
fn a_segment_sealed_before_it_is_full_is_skipped_and_the_next_one_continues() {
    let rig = Rig::new();
    let mut follower = rig.follower_from_start();
    rig.put_many(8, BIG);
    let layout = &rig.observer.journal.layout;
    let slot = layout.table[0].load(std::sync::atomic::Ordering::Relaxed) as usize;
    let sealed = u64::from(layout.heads[slot].sealed());
    assert!(
        sealed < layout.capacity(),
        "{sealed} records seal the first segment early"
    );

    let seqs: Vec<u64> = drain(&mut follower)
        .iter()
        .map(|row| match row {
            Row::Event { seq, .. } => *seq,
            Row::Gap { .. } => unreachable!(),
        })
        .collect();

    assert_eq!(seqs.len(), 8);
    assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(seqs.iter().any(|seq| *seq >= layout.capacity()));
    assert!(
        !seqs
            .iter()
            .any(|seq| (sealed..layout.capacity()).contains(seq))
    );
}

#[test]
fn a_gap_record_is_returned_with_its_cause_and_resume_and_the_follower_goes_on() {
    let rig = Rig::new();
    let mut follower = rig.follower_from_start();
    rig.put(SMALL);
    rig.writer
        .borrow_mut()
        .gap(Cause::Dropped { lane: 3, events: 5 }, Lost::AtMost(40));
    rig.put(SMALL);
    rig.publish();

    let seen = drain(&mut follower);

    assert_eq!(seen, rig.oracle());
    assert!(matches!(
        seen[1],
        Row::Gap {
            cause: Cause::Dropped { lane: 3, events: 5 },
            resume: 41
        }
    ));
    assert!(matches!(seen[2], Row::Event { id: 1, .. }));
}

#[test]
fn a_payload_can_be_copied_whole_or_in_any_sub_range() {
    let rig = Rig::new();
    let mut follower = rig.follower_from_start();
    let id = rig.put(SMALL);
    rig.publish();

    let Next::Event(event) = follower.next() else {
        panic!("an event");
    };
    let len = event.len;
    let mut part = [0; 5];
    assert_eq!(follower.copy(3..8, &mut part), Copied::Whole);
    assert_eq!(part, [fill(id); 5]);
    let mut none = [];
    assert_eq!(follower.copy(len..len, &mut none), Copied::Whole);
}

#[test]
fn a_payload_range_outside_the_segment_is_refused_and_never_read() {
    let rig = Rig::new();
    let mut follower = rig.follower_from_start();
    rig.put(SMALL);
    rig.publish();
    let record = follower.geometry.segment_at(
        rig.observer.journal.layout.table[0].load(std::sync::atomic::Ordering::Relaxed) as usize,
    ) as usize;
    let offset_at = record + 24;
    let region = &rig.observer.journal.layout.region;
    // SAFETY: the offset word of the first record lies inside the region, aligned, and nothing else touches it during the test
    unsafe { region.at(offset_at).cast::<u32>().write(SEGMENT as u32) };

    let Next::Event(event) = follower.next() else {
        panic!("an event");
    };
    let len = event.len;
    let mut out = vec![0; len];

    assert_eq!(follower.copy(0..len, &mut out), Copied::Refused);
    assert!(out.iter().all(|byte| *byte == 0));
}

#[test]
fn a_follower_that_fell_behind_is_lapped_resumes_at_the_tail_and_reads_on() {
    let rig = Rig::new();
    let mut follower = rig.follower_from_start();
    rig.put_many(3, SMALL);
    rig.flood();

    let Next::Lapped { resume } = follower.next() else {
        panic!("lapped");
    };

    assert_eq!(resume, rig.observer.complete_from());
    assert_eq!(follower.cursor, rig.observer.tail());
    assert!(matches!(follower.next(), Next::Event(_)));
}

/// A journal whose replay floor word reads as the one given.
struct Floored(Memory<Id>, u64);

impl Transport for Floored {
    fn load(&self, at: usize, width: Width) -> u64 {
        match at {
            COMPLETE_FROM_AT => self.1,
            _ => self.0.load(at, width),
        }
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        self.0.copy(at, out)
    }

    fn park(&self, seen: u64) -> Parked {
        self.0.park(seen)
    }
}

#[test]
fn a_lap_names_the_replay_floor_as_complete_from_does_unset_set_or_past_every_position() {
    for (word, named) in [
        (0, None),
        (7, Some(7)),
        (u64::MAX, Some(NO_COMPLETE_REPLAY)),
    ] {
        let rig = Rig::new();
        let mut follower = Follower::<Id, _>::over(Floored(rig.memory(), word), 0).unwrap();
        follower.cursor = 0;
        rig.put_many(3, SMALL);
        rig.flood();

        assert!(
            matches!(follower.next(), Next::Lapped { resume } if resume == named),
            "{word}"
        );
        assert_eq!(follower.complete_from(), named);
    }
}

#[test]
fn a_closed_journal_ends_the_follower_after_it_drains_with_either_ending() {
    for ended in [Ended::SourceExhausted, Ended::Shutdown] {
        let Opened {
            mut writer,
            observer,
            ports: _ports,
        } = open_tiny::<Id>(SEGMENT, 8, 1);
        let mut follower =
            Follower::<Id, _>::over(Memory::of(&observer), 0).expect("an attachable journal");
        follower.cursor = 0;
        writer.put(&[1; SMALL], Id(1), 1);
        writer.end_sweep(SweepStats::default());
        writer.close(ended);

        assert!(matches!(follower.next(), Next::Event(_)));
        assert!(matches!(follower.next(), Next::Ended(seen) if seen == ended));
        assert!(matches!(follower.next(), Next::Ended(seen) if seen == ended));
    }
}

#[test]
fn a_follower_leaves_every_byte_of_the_journal_as_it_found_it() {
    let rig = Rig::new();
    rig.put_many(40, SMALL);
    let before = snapshot(&rig);
    let mut follower = rig.follower_from_start();

    drain(&mut follower);
    let _ = follower.seek(3);
    let _ = follower.park();

    assert_eq!(snapshot(&rig), before);
}

fn snapshot(rig: &Rig) -> Vec<u8> {
    use crate::journal::follower::{Spare, transport::Transport};
    let memory = rig.memory();
    let segments = if cfg!(miri) { 0 } else { 8 * SEGMENT };
    let mut bytes = vec![0; crate::journal::region::CONTROL_BYTES + segments];
    memory
        .copy(0, &mut Spare::of_initialised(&mut bytes))
        .unwrap();
    bytes
}
