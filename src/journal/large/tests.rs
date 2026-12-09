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

#[test]
fn every_slot_of_every_octave_has_a_seat_of_its_own_inside_the_table() {
    let Opened { observer, .. } = open_tiny_slotted::<u8>(1 << 20, 10, 1, octaves());
    let area = observer.journal.layout.area.clone().unwrap();
    let seats = area.owners.seats();
    let total: usize = (0..area.octaves.count)
        .map(|octave| area.octaves.slots(octave))
        .sum();

    let mut found: Vec<usize> = (0..area.octaves.count)
        .flat_map(|octave| {
            let first = area.octave_at(octave);
            (0..area.octaves.slots(octave)).map(move |slot| first + slot * Octaves::bound(octave))
        })
        .map(|slot_at| ptr::from_ref(seats.of(slot_at)).addr() - seats.first.addr().get())
        .collect();

    found.sort_unstable();
    found.dedup();
    assert_eq!(found.len(), total);
    assert!(
        found
            .iter()
            .all(|at| at.is_multiple_of(size_of::<AtomicPtr<LargeBuf>>()))
    );
    assert!(found.last().unwrap() / size_of::<AtomicPtr<LargeBuf>>() < total);
}

const PAGE: usize = 4096;

fn classes() -> impl Iterator<Item = usize> {
    std::iter::successors(Some(SMALLEST_CLASS), |class| Some(class_of(class + 1)))
        .take_while(|class| *class <= LONGEST)
}

#[test]
fn every_class_is_a_whole_number_of_pages_so_the_word_before_it_fits_the_slack_of_its_chunk() {
    assert!(classes().count() > STEPS_PER_OCTAVE);
    assert!(classes().all(|class| class.is_multiple_of(PAGE)));
    assert!(OWN_ADDRESS_BYTES <= size_of::<usize>());
}

#[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
const MAPPED_CHUNK_HEADER: usize = 2 * size_of::<usize>();
#[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
const PAIRS_AT_MOST: usize = 8;

#[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
fn is_mapped(usable: usize) -> bool {
    (usable + MAPPED_CHUNK_HEADER).is_multiple_of(PAGE)
}

#[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
fn usable_of(bytes: usize, held: &mut Vec<*mut libc::c_void>) -> usize {
    // SAFETY: `calloc` returns a block that `malloc_usable_size` accepts, and the caller frees it once
    unsafe {
        let block = libc::calloc(1, bytes);
        assert!(!block.is_null());
        held.push(block);
        libc::malloc_usable_size(block)
    }
}

#[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
fn usable_with_and_without_the_word(class: usize) -> (usize, usize) {
    let mut held = Vec::new();
    let pair = loop {
        let with_word = usable_of(class + OWN_ADDRESS_BYTES, &mut held);
        let bare = usable_of(class, &mut held);
        let same_place = is_mapped(with_word) == is_mapped(bare);
        if same_place || held.len() >= 2 * PAIRS_AT_MOST {
            break (with_word, bare);
        }
    };
    // SAFETY: every held block came from `calloc` above and is freed exactly once
    held.into_iter()
        .for_each(|block| unsafe { libc::free(block) });
    pair
}

#[cfg(all(target_os = "linux", target_env = "gnu", not(miri)))]
#[test]
fn the_word_before_a_heap_buffer_takes_no_larger_chunk_from_glibc_for_any_class() {
    for class in classes() {
        let (with_word, bare) = usable_with_and_without_the_word(class);
        assert_eq!(with_word, bare, "{class}");
    }
}

#[test]
fn a_heap_block_starts_with_its_own_address_and_its_span_follows_it() {
    let span = Span::heap(SMALLEST_CLASS);
    let block = span.block();

    // SAFETY: the block is live and was just allocated by `Span::heap`
    let found = unsafe { Span::after_own_address(block.as_ptr(), block.len()) };

    assert_eq!(found.base, span.base);
    assert_eq!(found.len, SMALLEST_CLASS);
    assert_eq!(block.len(), SMALLEST_CLASS + OWN_ADDRESS_BYTES);
    assert!(span.bytes().iter().all(|byte| *byte == 0));
    span.free();
}

fn pool_over(area: Area) -> LargePool {
    let returns = Arc::new(Returns::keeping(Some(&area)));
    LargePool::new(returns, Some(area))
}

fn octaves() -> Octaves {
    Octaves::sized(1 << 20, 256 << 10, 2).unwrap()
}
