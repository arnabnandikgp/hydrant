use {
    super::{BIG, Id, POOL, Rig, SMALL, STEP_EVERY, fill},
    crate::journal::follower::{
        Copied, Follower, Next,
        geometry::{HEAD_AT, SEALED_IN_HEAD},
        memory::{Memory, Op},
    },
    std::{cell::Cell, rc::Rc, sync::atomic::Ordering::Relaxed},
};

type Reader = Follower<Id, Memory<Id>>;

fn flood_once_after(
    follower: &Reader,
    rig: &Rig,
    trigger: impl Fn(Op) -> bool + 'static,
) -> Rc<Cell<bool>> {
    let fired = Rc::new(Cell::new(false));
    let (flag, rig) = (Rc::clone(&fired), rig.clone());
    follower.transport.after_each(move |op| {
        if trigger(op) && !flag.replace(true) {
            rig.flood();
        }
    });
    fired
}

fn three_small() -> (Rig, Reader) {
    let rig = Rig::new();
    let follower = rig.follower_from_start();
    rig.put_many(3, SMALL);
    (rig, follower)
}

fn first_slot_and_sealed(rig: &Rig) -> (usize, u64) {
    let layout = &rig.observer.journal.layout;
    let slot = layout.table[0].load(Relaxed) as usize;
    (slot, u64::from(layout.heads[slot].sealed()))
}

#[test]
fn a_table_slot_outside_the_pool_is_lapped() {
    let (rig, mut follower) = three_small();
    let poker = rig.clone();
    follower.transport.after_each(move |op| {
        if op == Op::Load(HEAD_AT) {
            poker.observer.journal.layout.table[0].store(POOL as u32 + 3, Relaxed);
        }
    });

    assert!(matches!(follower.next(), Next::Lapped { .. }));
}

#[test]
fn a_segment_recycled_after_the_head_load_is_lapped_at_the_table_check() {
    let (rig, mut follower) = three_small();
    let fired = flood_once_after(&follower, &rig, |op| op == Op::Load(HEAD_AT));

    assert!(matches!(follower.next(), Next::Lapped { .. }));
    assert!(fired.get());
}

#[test]
fn a_segment_recycled_after_the_table_load_is_lapped_at_the_number_check() {
    let (rig, mut follower) = three_small();
    let entry = follower.geometry.table_entry(0);
    let fired = flood_once_after(&follower, &rig, move |op| op == Op::Load(entry));

    assert!(matches!(follower.next(), Next::Lapped { .. }));
    assert!(fired.get());
}

#[test]
fn a_segment_recycled_after_the_sealed_count_load_is_lapped_before_the_skip() {
    let rig = Rig::new();
    let mut follower = rig.follower_from_start();
    rig.put_many(8, BIG);
    let (slot, sealed) = first_slot_and_sealed(&rig);
    assert!(sealed < 32);
    for _ in 0..sealed {
        assert!(matches!(follower.next(), Next::Event(_)));
    }
    let at = follower.geometry.head_of(slot) + SEALED_IN_HEAD;
    let fired = flood_once_after(&follower, &rig, move |op| op == Op::Load(at));

    assert!(matches!(follower.next(), Next::Lapped { .. }));
    assert!(fired.get());
}

#[test]
fn a_segment_recycled_after_the_record_copy_is_lapped_and_the_copied_record_is_not_returned() {
    let (rig, mut follower) = three_small();
    let fired = flood_once_after(&follower, &rig, |op| matches!(op, Op::Copy { .. }));

    assert!(matches!(follower.next(), Next::Lapped { .. }));
    assert!(fired.get());
}

#[test]
fn a_segment_recycled_after_the_payload_copy_makes_the_copy_lapped() {
    let (rig, mut follower) = three_small();
    let Next::Event(event) = follower.next() else {
        panic!("an event");
    };
    let len = event.len;
    let fired = flood_once_after(
        &follower,
        &rig,
        move |op| matches!(op, Op::Copy { len: copied, .. } if copied == len),
    );
    let mut out = vec![0; len];

    assert_eq!(follower.copy(0..len, &mut out), Copied::Lapped);
    assert!(fired.get());
    assert!(matches!(follower.next(), Next::Lapped { .. }));
}

// the segment after the evicted one is still kept, so only the follower can say that the event was lost
#[test]
fn a_copy_lapped_on_the_last_record_a_segment_can_hold_is_followed_by_lapped() {
    let rig = Rig::new();
    let mut follower = rig.follower_from_start();
    let capacity = follower.geometry.capacity();
    let shift = follower.geometry.shift;
    rig.put_many(capacity as usize + 1, 0);
    assert_eq!(
        rig.observer.head(),
        capacity + 1,
        "one record past a full segment"
    );
    for _ in 1..capacity {
        assert!(matches!(follower.next(), Next::Event(_)));
    }
    assert!(matches!(follower.next(), Next::Event(last) if last.seq == capacity - 1));
    while rig.observer.tail() >> shift == 0 {
        rig.put_many(1, SMALL);
    }
    assert_eq!(
        rig.observer.tail() >> shift,
        1,
        "only the first segment is evicted"
    );

    assert_eq!(follower.copy(0..0, &mut []), Copied::Lapped);
    assert!(matches!(follower.next(), Next::Lapped { .. }));
    assert!(matches!(follower.next(), Next::Event(first_kept) if first_kept.seq == capacity));
}

fn setup() -> (Rig, Reader) {
    let rig = Rig::new();
    let follower = rig.follower_from_start();
    for step in 0..30 {
        rig.put(if step % 4 == 0 { BIG } else { SMALL });
    }
    rig.publish();
    (rig, follower)
}

fn read_checked(follower: &mut Reader) -> usize {
    let mut events = 0;
    loop {
        let (id, position, len) = match follower.next() {
            Next::Event(event) => (event.meta.0, event.position, event.len),
            Next::Lapped { .. } => continue,
            Next::Idle => return events,
            other => panic!("unexpected {other:?}"),
        };
        let mut out = vec![0; len];
        if follower.copy(0..len, &mut out) == Copied::Whole {
            assert!(
                out.iter().all(|byte| *byte == fill(id)),
                "payload of {id} torn"
            );
        }
        assert_eq!(
            position, id,
            "meta and position belong to different records"
        );
        events += 1;
    }
}

#[test]
fn a_writer_stepped_after_any_single_operation_never_yields_a_torn_record() {
    let (_rig, mut follower) = setup();
    assert!(read_checked(&mut follower) >= 30);
    let operations = follower.transport.operations().len();
    assert!(operations > 100);

    let mut stepped = 0;
    for step in (0..operations).step_by(STEP_EVERY) {
        let (rig, mut follower) = setup();
        let counted = Rc::new(Cell::new(0));
        let ticks = Rc::clone(&counted);
        let fired = flood_once_after(&follower, &rig, move |_| {
            ticks.set(ticks.get() + 1);
            ticks.get() == step + 1
        });

        read_checked(&mut follower);

        stepped += usize::from(fired.get());
    }
    assert!(
        stepped > operations / (4 * STEP_EVERY),
        "{stepped} of {operations} steps fired"
    );
}

#[test]
fn a_whole_copy_into_a_vector_sets_its_length_and_a_lapped_one_leaves_it_empty() {
    let (rig, mut follower) = three_small();
    let Next::Event(event) = follower.next() else {
        panic!("an event");
    };
    let (len, id) = (event.len, event.meta.0);
    let mut out = vec![9; 3];
    assert_eq!(follower.copy_into(0..len, &mut out), Copied::Whole);
    assert_eq!(out, vec![fill(id); len]);
    let mut refused = vec![5; 2];
    assert_eq!(
        follower.copy_into(0..len + 1, &mut refused),
        Copied::Refused
    );
    assert_eq!(refused, [5; 2]);

    let fired = flood_once_after(
        &follower,
        &rig,
        move |op| matches!(op, Op::Copy { len: copied, .. } if copied == len),
    );
    let mut kept = vec![7; len + 5];
    assert_eq!(follower.copy_into(0..len, &mut kept), Copied::Lapped);
    assert!(fired.get());
    assert!(kept.is_empty());
    let mut empty = Vec::new();
    assert_eq!(follower.copy_into(0..len, &mut empty), Copied::Lapped);
    assert!(empty.is_empty());
}
