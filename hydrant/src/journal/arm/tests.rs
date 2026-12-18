use {
    super::*,
    std::{cell::Cell, sync::atomic::Ordering::Relaxed},
};

#[cfg(not(miri))]
mod model;

struct Counted {
    crossed: Cell<u32>,
    crosses: bool,
}

impl Counted {
    fn crossing() -> Self {
        Self {
            crossed: Cell::new(0),
            crosses: true,
        }
    }

    fn refusing() -> Self {
        Self {
            crosses: false,
            ..Self::crossing()
        }
    }
}

impl Barrier for Counted {
    fn cross(&self) -> bool {
        self.crossed.set(self.crossed.get() + 1);
        self.crosses
    }
}

fn armed_from(state: u64, barrier: &Counted) -> (bool, u64, u32) {
    let word = AtomicU64::new(state);
    let armed = arm(&word, barrier);
    (armed, word.load(Relaxed), barrier.crossed.get())
}

const ONCE_ARMED: u64 = ARMING_STEP | ARMED;
const TWICE: u64 = 2 * ARMING_STEP;

#[test]
fn a_reader_that_finds_the_word_unarmed_arms_it_counts_the_arming_and_crosses_one_barrier() {
    assert_eq!(
        armed_from(UNARMED, &Counted::crossing()),
        (true, ONCE_ARMED, 1)
    );
    assert_eq!(
        armed_from(TWICE, &Counted::crossing()),
        (true, TWICE + ONCE_ARMED, 1)
    );
}

#[test]
fn a_reader_that_finds_the_word_armed_or_pinned_crosses_no_barrier_and_leaves_it() {
    assert_eq!(
        armed_from(ONCE_ARMED, &Counted::crossing()),
        (true, ONCE_ARMED, 0)
    );
    assert_eq!(armed_from(PINNED, &Counted::crossing()), (true, PINNED, 0));
}

#[test]
fn a_reader_that_finds_another_one_arming_crosses_a_barrier_of_its_own_and_says_so() {
    assert_eq!(
        armed_from(TWICE | ARMING, &Counted::crossing()),
        (true, TWICE | ARMED, 1)
    );
}

/// A barrier during which the writer disarms and another reader arms again.
struct Overtaken<'w>(&'w AtomicU64);

impl Barrier for Overtaken<'_> {
    fn cross(&self) -> bool {
        self.0.fetch_add(ARMING_STEP, Relaxed);
        true
    }
}

#[test]
fn a_reader_does_not_say_the_writer_crossed_a_barrier_of_an_arming_later_than_the_one_it_crossed_for()
 {
    let word = AtomicU64::new(TWICE | ARMING);

    assert!(arm(&word, &Overtaken(&word)));

    assert_eq!(word.load(Relaxed), TWICE + ARMING_STEP + ARMING);
}

#[test]
fn a_reader_whose_barrier_is_refused_is_not_armed_and_leaves_the_writer_running_its_own() {
    assert_eq!(
        armed_from(UNARMED, &Counted::refusing()),
        (false, ARMING_STEP | ARMING, 1)
    );
}

#[test]
fn a_word_armed_or_being_armed_is_disarmed_and_only_an_unarmed_one_is_armed_again_and_both_keep_the_count()
 {
    for (from, disarmed, after) in [
        (TWICE | UNARMED, false, TWICE | UNARMED),
        (TWICE | ARMING, true, TWICE | UNARMED),
        (TWICE | ARMED, true, TWICE | UNARMED),
        (PINNED, false, PINNED),
    ] {
        let word = AtomicU64::new(from);
        assert_eq!(disarm(&word), disarmed);
        assert_eq!(word.load(Relaxed), after);
    }
    for (from, after) in [
        (TWICE | UNARMED, TWICE | ARMED),
        (TWICE | ARMING, TWICE | ARMING),
        (TWICE | ARMED, TWICE | ARMED),
        (PINNED, PINNED),
    ] {
        let word = AtomicU64::new(from);
        rearm(&word);
        assert_eq!(word.load(Relaxed), after);
    }
}

#[test]
fn a_journal_starts_pinned_where_the_kernel_gives_no_barrier_and_unarmed_where_it_does() {
    let initial = InProcess::initial();

    assert_eq!(initial == UNARMED, InProcess.cross());
    assert!(matches!(initial, UNARMED | PINNED));
}
