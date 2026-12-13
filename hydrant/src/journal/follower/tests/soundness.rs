use {
    super::{BIG, Id, Rig, SCHEMA, SMALL, drain},
    crate::journal::{
        Cause, Ended, Incomplete, Lost,
        follower::{
            Copied, Follower, Next, Parked, Spare, Width,
            geometry::FILE_LEN_AT,
            memory::Memory,
            transport::{Transport, load_mapped},
        },
    },
    std::{cell::Cell, io, mem::MaybeUninit, rc::Rc, sync::atomic::Ordering::Relaxed},
};

const PAYLOAD_TAG_AT: usize = 16;
const PAYLOAD_LEN_AT: usize = 28;
const KIND_AT: usize = 40;
const CAUSE_TAG_AT: usize = 48;
const NOT_A_TAG: u32 = 99;
const HORIZON_BYTES: usize = size_of::<u64>();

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
#[expect(
    clippy::reversed_empty_ranges,
    reason = "a range that ends before it starts is one of the ranges the copy refuses"
)]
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

/// A journal whose records can be read and whose payloads cannot.
struct PayloadsUnreadable(Memory<Id>);

impl Transport for PayloadsUnreadable {
    fn load(&self, at: usize, width: Width) -> u64 {
        self.0.load(at, width)
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        match out.remaining() {
            SMALL => Err(io::ErrorKind::UnexpectedEof.into()),
            _ => self.0.copy(at, out),
        }
    }

    fn park(&self, seen: u64) -> Parked {
        self.0.park(seen)
    }
}

#[test]
fn a_payload_the_transport_fails_to_read_ends_the_follower_before_it_returns_the_next_event() {
    let rig = Rig::new();
    rig.put_many(2, SMALL);
    let mut follower = Follower::<Id, _>::over(PayloadsUnreadable(rig.memory()), 0).unwrap();
    follower.cursor = 0;
    assert!(matches!(follower.next(), Next::Event(_)));

    assert_eq!(follower.copy(0..SMALL, &mut [0; SMALL]), Copied::Lapped);

    assert!(matches!(follower.next(), Next::Gone));
    let writer = Rc::into_inner(rig.writer).expect("the only writer");
    writer.into_inner().close(Ended::Shutdown);
    assert!(matches!(follower.next(), Next::Gone));
}

#[test]
fn a_follower_whose_payload_could_not_be_read_refuses_a_seek_and_stays_gone() {
    let rig = Rig::new();
    rig.put_many(3, SMALL);
    rig.flood();
    let floor = rig.observer.complete_from().unwrap();
    let mut follower = Follower::<Id, _>::over(PayloadsUnreadable(rig.memory()), 0).unwrap();
    rig.put_many(2, SMALL);
    assert!(matches!(follower.next(), Next::Event(_)));
    assert_eq!(follower.copy(0..SMALL, &mut [0; SMALL]), Copied::Lapped);

    assert_eq!(
        follower.seek(floor),
        Err(Incomplete {
            complete_from: None
        })
    );

    assert!(matches!(follower.next(), Next::Gone));
    assert_eq!(follower.park(), Parked::Gone);
}

/// A journal one copy of whose records fails, and every other read succeeds.
struct FailsOnce {
    memory: Memory<Id>,
    failed: Cell<bool>,
}

impl Transport for FailsOnce {
    fn load(&self, at: usize, width: Width) -> u64 {
        self.memory.load(at, width)
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        match self.failed.replace(true) {
            false => Err(io::ErrorKind::UnexpectedEof.into()),
            true => self.memory.copy(at, out),
        }
    }

    fn park(&self, seen: u64) -> Parked {
        self.memory.park(seen)
    }
}

#[test]
fn a_record_the_transport_failed_to_copy_once_ends_the_follower_for_good() {
    let rig = Rig::new();
    rig.put_many(2, SMALL);
    let memory = rig.memory();
    let failed = Cell::new(false);
    let mut follower = Follower::<Id, _>::over(FailsOnce { memory, failed }, 0).unwrap();
    follower.cursor = 0;

    assert!(matches!(follower.next(), Next::Gone));

    assert!(matches!(follower.next(), Next::Gone));
    let writer = Rc::into_inner(rig.writer).expect("the only writer");
    writer.into_inner().close(Ended::Shutdown);
    assert!(matches!(follower.next(), Next::Gone));
    assert_eq!(
        follower.seek(0).map_err(|refused| refused.complete_from),
        Err(None)
    );
    assert!(matches!(follower.next(), Next::Gone));
}

/// A journal whose records can be read and whose horizons, read alone by a seek, cannot.
struct HorizonsUnreadable(Memory<Id>);

impl Transport for HorizonsUnreadable {
    fn load(&self, at: usize, width: Width) -> u64 {
        self.0.load(at, width)
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        match out.remaining() {
            HORIZON_BYTES => Err(io::ErrorKind::UnexpectedEof.into()),
            _ => self.0.copy(at, out),
        }
    }

    fn park(&self, seen: u64) -> Parked {
        self.0.park(seen)
    }
}

#[test]
fn a_seek_that_could_not_read_a_horizon_ends_the_follower_before_it_returns_the_next_event() {
    let rig = Rig::new();
    rig.put_many(3, SMALL);
    rig.flood();
    let floor = rig.observer.complete_from().unwrap();
    let mut follower = Follower::<Id, _>::over(HorizonsUnreadable(rig.memory()), 0).unwrap();
    rig.put_many(2, SMALL);

    assert!(follower.seek(floor).is_err());

    assert!(matches!(follower.next(), Next::Gone));
    assert_eq!(follower.park(), Parked::Gone);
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

/// The bytes of a journal behind a shared reference: memory a follower may read and has no permission to write, as a mapping made read-only is.
struct ReadOnly(Rc<[MaybeUninit<u64>]>);

impl ReadOnly {
    fn of(rig: &Rig) -> Self {
        let len = rig.memory().load(FILE_LEN_AT, Width::Whole) as usize;
        let mut words = vec![MaybeUninit::<u64>::uninit(); len.div_ceil(size_of::<u64>())];
        let region = rig.observer.journal.layout.region.at(0).as_ptr();
        // SAFETY: the region holds `len` bytes, which the vector has room for, and its writer is not writing
        unsafe { std::ptr::copy_nonoverlapping(region, words.as_mut_ptr().cast::<u8>(), len) };
        Self(words.into())
    }

    fn bytes(&self) -> usize {
        size_of_val::<[_]>(&self.0)
    }
}

impl Transport for ReadOnly {
    fn load(&self, at: usize, width: Width) -> u64 {
        let size = match width {
            Width::Half => size_of::<u32>(),
            Width::Whole => size_of::<u64>(),
        };
        assert!(at.is_multiple_of(size) && at + size <= self.bytes());
        let shared: &[MaybeUninit<u64>] = &self.0;
        // SAFETY: the word lies inside the slice, aligned for its width, was copied from a control word the writer stored, and nothing writes it
        unsafe { load_mapped(shared.as_ptr().cast(), at, width) }
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        let (at, len) = (at as usize, out.remaining());
        assert!(at + len <= self.bytes());
        // SAFETY: the range lies inside the slice and the spare has room for it; a record's padding is copied as the writer left it, for the follower's slot
        unsafe {
            std::ptr::copy_nonoverlapping(
                self.0.as_ptr().cast::<u8>().add(at),
                out.next_write(),
                len,
            );
            out.advance(len);
        }
        Ok(())
    }

    fn park(&self, _seen: u64) -> Parked {
        Parked::TimedOut
    }
}

#[test]
fn a_follower_loads_the_header_words_of_memory_it_has_no_permission_to_write() {
    let rig = Rig::new();
    rig.put(SMALL);
    rig.put(BIG);
    rig.writer
        .borrow_mut()
        .gap(Cause::Torn { lane: 1 }, Lost::AtMost(2));
    rig.put(SMALL);
    rig.publish();
    let mut follower = Follower::<Id, _>::over(ReadOnly::of(&rig), SCHEMA).unwrap();
    follower.cursor = 0;

    assert_eq!(drain(&mut follower), rig.oracle());
}
