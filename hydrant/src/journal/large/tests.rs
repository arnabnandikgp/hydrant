use {
    super::*,
    crate::journal::{Opened, open_tiny_slotted},
};

const LONGEST: usize = 12 << 20;
const WALK: usize = 509;

#[test]
fn a_class_wastes_at_most_an_eighth_of_what_it_holds() {
    for len in (SMALLEST_CLASS + 1..=LONGEST).step_by(WALK) {
        let class = class_of(len);
        assert!(class >= len);
        assert!(
            (class - len) * STEPS_PER_OCTAVE <= class,
            "{len} -> {class}"
        );
    }
}

#[test]
fn the_worst_length_just_above_a_power_of_two_costs_exactly_an_eighth_more() {
    let worst = SMALLEST_CLASS + 1;

    assert_eq!(
        class_of(worst),
        SMALLEST_CLASS + SMALLEST_CLASS / STEPS_PER_OCTAVE
    );
    assert_eq!(class_of(1 << 20), 1 << 20);
    assert_eq!(class_of((1 << 20) + 1), (1 << 20) + (1 << 17));
}

#[test]
fn a_length_at_or_below_the_smallest_class_takes_it_and_classes_never_shrink_as_length_grows() {
    assert_eq!(class_of(1), SMALLEST_CLASS);
    assert_eq!(class_of(SMALLEST_CLASS), SMALLEST_CLASS);
    let mut last = 0;
    for len in (1..=LONGEST).step_by(WALK) {
        let class = class_of(len);
        assert!(class >= last);
        last = class;
    }
}

#[test]
#[should_panic(expected = "a free slot")]
fn slots_beyond_the_count_of_an_octave_are_never_handed_out() {
    let Opened { observer, .. } = open_tiny_slotted::<u8>(1 << 20, 10, 1, octaves());
    let area = observer.journal.layout.area.clone().unwrap();
    let octave = area.octaves.count - 1;
    let slots = area.octaves.slots(octave);
    let mut pool = pool_over(area);
    let class = Octaves::bound(octave);

    let held: Vec<_> = (0..slots).map(|_| pool.take(class)).collect();
    assert_eq!(held.len(), slots);
    let _ = pool.take(class);
}

#[test]
fn every_slot_of_an_octave_is_distinct_and_lies_inside_its_region() {
    let Opened { observer, .. } = open_tiny_slotted::<u8>(1 << 20, 10, 1, octaves());
    let area = observer.journal.layout.area.clone().unwrap();
    let mut pool = pool_over(area.clone());

    let held: Vec<_> = (0..area.octaves.slots(0)).map(|_| pool.take(1)).collect();

    let mut offsets: Vec<_> = held.iter().filter_map(|buf| buf.wire_offset(0)).collect();
    offsets.sort_unstable();
    offsets.dedup();
    assert_eq!(offsets.len(), held.len());
    let first = area.octave_at(0) as u64;
    assert!(
        offsets
            .iter()
            .all(|at| (first..first + area.octaves.bytes as u64).contains(at))
    );
    assert!(
        offsets
            .iter()
            .all(|at| (at - first).is_multiple_of(SMALLEST_CLASS as u64))
    );
}

const SEGMENT: usize = 1 << 20;
const POOL: usize = 5;

#[test]
fn every_segment_has_seats_of_its_own_for_every_large_record_that_fits_it() {
    let seating = Seating::over(POOL, SEGMENT);
    let per_segment = SEGMENT / SMALLEST_CLASS;

    let firsts: Vec<usize> = (0..POOL)
        .map(|slot| seating.of(slot).first.addr().get())
        .collect();

    assert!((0..POOL).all(|slot| seating.of(slot).len as usize == per_segment));
    assert!(
        firsts
            .windows(2)
            .all(|pair| pair[1] - pair[0] == per_segment * size_of::<Seat>())
    );
    assert_eq!(Seating::over(POOL, PAGE).of(POOL - 1).len, 1);
    assert_eq!(Seating::over(POOL, SMALLEST_CLASS + 1).of(0).len, 2);
}

#[test]
fn a_seat_gives_its_handle_only_between_hold_and_release_and_none_past_the_last_seat() {
    let seating = Seating::over(POOL, SEGMENT);
    let (seats, others) = (seating.of(1), seating.of(2));

    // SAFETY: this thread is the only one that knows the seats
    unsafe {
        assert!(seats.master(0).is_none());
        seats.hold(0, Bytes::from_static(b"first"));
        seats.hold(1, Bytes::from_static(b"second"));

        assert_eq!(seats.master(0).unwrap(), &b"first"[..]);
        assert_eq!(seats.master(1).unwrap(), &b"second"[..]);
        assert!(seats.master(2).is_none());
        assert!(seats.master(seats.len).is_none());
        assert!(seats.master(u32::MAX).is_none());
        assert!(others.master(0).is_none());
        seats.release();

        assert!(seats.master(0).is_none());
        assert!(seats.master(1).is_none());
    }
}

struct Counted(Arc<AtomicUsize>);

impl AsRef<[u8]> for Counted {
    fn as_ref(&self) -> &[u8] {
        &[]
    }
}

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_add(1, Release);
    }
}

#[test]
fn releasing_the_seats_of_a_segment_drops_every_handle_it_held_once_and_they_are_held_again_from_the_first()
 {
    const HELD_HANDLES: u32 = 3;
    let seating = Seating::over(POOL, SEGMENT);
    let seats = seating.of(0);
    let dropped = Arc::new(AtomicUsize::new(0));
    let hold = |handle| {
        let master = Bytes::from_owner(Counted(Arc::clone(&dropped)));
        // SAFETY: this thread is the only one that knows the seats, and the seat is empty
        unsafe { seats.hold(handle, master) };
    };

    (0..HELD_HANDLES).for_each(hold);
    // SAFETY: this thread is the only one that knows the seats
    unsafe { seats.release() };
    assert_eq!(dropped.load(Acquire), HELD_HANDLES as usize);
    // SAFETY: this thread is the only one that knows the seats
    unsafe { seats.release() };
    assert_eq!(dropped.load(Acquire), HELD_HANDLES as usize);

    hold(0);
    // SAFETY: this thread is the only one that knows the seats
    unsafe { seats.release() };
    assert_eq!(dropped.load(Acquire), HELD_HANDLES as usize + 1);
}

#[test]
#[should_panic(expected = "a segment has a seat for every large record that fits it")]
fn a_handle_past_the_seats_of_a_segment_is_never_held() {
    let seating = Seating::over(POOL, SEGMENT);
    let seats = seating.of(0);

    // SAFETY: this thread is the only one that knows the seats
    unsafe { seats.hold(seats.len, Bytes::new()) };
}

const PAGE: usize = 4096;

fn classes() -> impl Iterator<Item = usize> {
    std::iter::successors(Some(SMALLEST_CLASS), |class| Some(class_of(class + 1)))
        .take_while(|class| *class <= LONGEST)
}

#[test]
fn every_class_is_a_whole_number_of_pages_and_a_heap_buffer_asks_the_allocator_for_exactly_its_class()
 {
    assert!(classes().count() > STEPS_PER_OCTAVE);
    assert!(classes().all(|class| class.is_multiple_of(PAGE)));
    assert!(classes().all(|class| Span::layout(class).size() == class));
    assert!(
        (0..9)
            .map(|octave| SMALLEST_CLASS << octave)
            .all(|power| Span::layout(class_of(power)).size() == power)
    );
}

#[test]
fn a_heap_span_is_a_zeroed_block_of_its_class_that_a_draft_writes_and_its_handle_reads_whole() {
    let returns = Arc::new(Returns::keeping(None));
    let mut pool = LargePool::new(Arc::clone(&returns), None);
    let mut buf = pool.take(SMALLEST_CLASS);
    assert_eq!(buf.capacity(), SMALLEST_CLASS);
    assert!(buf.bytes().iter().all(|byte| *byte == 0));
    assert!(buf.wire_offset(0).is_none());
    let base = buf.bytes().as_ptr();
    buf.bytes_mut().fill(7);

    let master = LargePool::hold(buf);

    assert!(ptr::eq(master.as_ptr(), base));
    assert_eq!(master.len(), SMALLEST_CLASS);
    assert!(master.iter().all(|byte| *byte == 7));
    assert_eq!(returns.waiting(), 0);
    drop(master);
    assert_eq!(returns.waiting(), 1);
}

fn pool_over(area: Area) -> LargePool {
    let returns = Arc::new(Returns::keeping(Some(&area)));
    LargePool::new(returns, Some(area))
}

fn octaves() -> Octaves {
    Octaves::sized(1 << 20, 256 << 10, 2).unwrap()
}
