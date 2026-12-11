use {
    super::{Id, Rig, SMALL},
    crate::journal::{
        Cause, Lost,
        follower::{
            Copied, Follower, Next, Parked, Spare, Width, memory::Memory, transport::Transport,
        },
    },
    std::{io, sync::atomic::Ordering::Relaxed},
};

const PAYLOAD_TAG_AT: usize = 16;
const PAYLOAD_LEN_AT: usize = 28;
const KIND_AT: usize = 40;
const CAUSE_TAG_AT: usize = 48;
const NOT_A_TAG: u32 = 99;

fn first_record(rig: &Rig) -> usize {
    let slot = rig.observer.journal.layout.table[0].load(Relaxed) as usize;
    let follower = rig.follower();
    follower.geometry.segment_at(slot) as usize
}

fn poke(rig: &Rig, at: usize, value: u32) {
    let region = &rig.observer.journal.layout.region;
    // SAFETY: the word lies in the first record of the region, aligned, and nothing else touches it during the test
    unsafe { region.at(at).cast::<u32>().write(value) };
}

#[test]
fn a_record_with_a_discriminant_outside_its_enum_is_corruption_not_a_value() {
    for offset in [PAYLOAD_TAG_AT, KIND_AT] {
        let rig = Rig::new();
        rig.put_many(1, SMALL);
        poke(&rig, first_record(&rig) + offset, NOT_A_TAG);
        let mut follower = rig.follower_from_start();

        assert!(matches!(follower.next(), Next::Gone), "{offset}");
        assert!(matches!(follower.next(), Next::Gone));
    }
}

#[test]
fn a_gap_with_a_cause_outside_its_enum_is_corruption_too() {
    let rig = Rig::new();
    rig.writer
        .borrow_mut()
        .gap(Cause::Dropped { lane: 1, events: 2 }, Lost::AtMost(1));
    rig.publish();
    poke(&rig, first_record(&rig) + CAUSE_TAG_AT, NOT_A_TAG);

    assert!(matches!(rig.follower_from_start().next(), Next::Gone));
}

#[test]
#[allow(clippy::reversed_empty_ranges)]
fn a_copy_that_does_not_follow_an_event_or_leaves_its_payload_or_its_buffer_is_refused() {
    let rig = Rig::new();
    rig.put_many(1, SMALL);
    let mut follower = rig.follower_from_start();
    let mut out = [0; SMALL];
    assert_eq!(follower.copy(0..SMALL, &mut out), Copied::Refused);

    assert!(matches!(follower.next(), Next::Event(_)));
    assert_eq!(
        follower.copy(0..SMALL + 1, &mut [0; SMALL + 1]),
        Copied::Refused
    );
    assert_eq!(follower.copy(0..SMALL, &mut [0; 3]), Copied::Refused);
    assert_eq!(follower.copy(5..2, &mut []), Copied::Refused);
    assert_eq!(follower.copy(0..SMALL, &mut out), Copied::Whole);
    assert!(matches!(follower.next(), Next::Idle));
    assert_eq!(follower.copy(0..SMALL, &mut out), Copied::Refused);
}

#[test]
fn a_payload_length_larger_than_the_segment_reserves_nothing() {
    let rig = Rig::new();
    rig.put_many(1, SMALL);
    poke(&rig, first_record(&rig) + PAYLOAD_LEN_AT, u32::MAX);
    let mut follower = rig.follower_from_start();
    let Next::Event(event) = follower.next() else {
        panic!("an event");
    };
    let len = event.len;
    let mut out = Vec::new();

    assert_eq!(len, u32::MAX as usize);
    assert_eq!(follower.copy_into(0..len, &mut out), Copied::Refused);
    assert_eq!(out.capacity(), 0);
}

struct Silent(Memory<Id>);

impl Transport for Silent {
    fn load(&self, at: usize, width: Width) -> u64 {
        self.0.load(at, width)
    }

    fn copy(&self, _at: u64, _out: &mut Spare<'_>) -> io::Result<()> {
        Ok(())
    }

    fn park(&self, seen: u64) -> Parked {
        self.0.park(seen)
    }
}

#[test]
fn a_transport_that_reports_success_without_writing_exposes_no_bytes() {
    let rig = Rig::new();
    rig.put_many(1, SMALL);
    let mut follower = Follower::<Id, _>::over(Silent(rig.memory()), 0).unwrap();
    follower.cursor = 0;

    assert!(matches!(follower.next(), Next::Gone));
}

#[test]
fn a_slot_that_took_a_record_this_process_wrote_holds_nothing_its_type_forbids() {
    let rig = Rig::new();
    rig.put(SMALL);
    rig.writer
        .borrow_mut()
        .gap(Cause::Torn { lane: 1 }, Lost::AtMost(1));
    rig.publish();
    let mut follower = rig.follower_from_start();

    for _ in 0..2 {
        assert!(matches!(follower.next(), Next::Event(_) | Next::Gap { .. }));
        // SAFETY: the slot is plain bytes that the follower owns, and a copy of it owns nothing
        let slot = unsafe { std::ptr::read(&raw const *follower.slot) };
        // the writer left the padding of the record unwritten, and moving the slot by value is the read that tells whether its type allows that
        std::hint::black_box(slot);
    }
}
