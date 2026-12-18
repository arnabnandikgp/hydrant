use {
    super::{
        Journal, WAKE_FANOUT,
        arm::{self, Barrier},
        futex::{ALL, Futex, Kernel, Waited, low_half},
        region::{Backing, Followers, Region},
    },
    crate::ring::reader::PARK,
    std::{
        io,
        sync::{
            Arc,
            atomic::{
                AtomicBool, AtomicU32, AtomicU64,
                Ordering::{Acquire, Relaxed, Release, SeqCst},
            },
        },
        thread,
        time::{Duration, Instant},
    },
};

pub(super) const BELL_LINK: &str = "bell";
pub(super) const BELL_TEMPORARY_LINK: &str = "bell.tmp";
pub(super) const BELL_BYTES: usize = 4096;
pub(super) const BELL_MAGIC: u64 = u64::from_le_bytes(*b"HYDRBELL");
/// The version of a bell whose daemon runs its barrier with every publish, which a follower parks on without arming.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) const BELL_VERSION_FENCED: u32 = 2;
/// The version of a bell that carries the word a follower arms before it sleeps, and the two words it asks the daemon for a barrier with.
pub(super) const BELL_VERSION: u32 = 3;
/// The tag of the head the last follower to park saw, or 0.
pub(super) const WAITING_AT: usize = 0;
/// The arming, as `arm` names it: eight bytes.
pub(super) const ARMED_AT: usize = 8;
/// How many barriers the followers have asked the daemon for.
pub(super) const ASKED_AT: usize = 16;
/// The count of `ASKED_AT` the daemon last crossed a barrier for.
pub(super) const SERVED_AT: usize = 20;
/// The least time between two barriers the daemon crosses for its followers, so that one that asks without end interrupts the daemon's threads ten thousand times a second at most.
const ARM_PAUSE: Duration = Duration::from_micros(100);
pub(super) const MAGIC_AT: usize = 64;
pub(super) const VERSION_AT: usize = 72;
pub(super) const GENERATION_AT: usize = 80;
const TAG_BIT: u32 = 0x8000_0000;

pub(crate) const fn tag(head: u64) -> u32 {
    head as u32 | TAG_BIT
}

#[derive(Default)]
pub(crate) struct Ring {
    pub(super) word: AtomicU32,
    pub(super) stopped: AtomicBool,
}

pub(crate) struct Bell {
    region: Region,
    ring: Arc<Ring>,
}

impl Bell {
    /// A bell for the journal of `generation`, which it carries so that a follower pairs it with no other journal. Its arming starts as `armed`.
    pub(super) fn new(backing: Backing, generation: u64, armed: u64) -> io::Result<Self> {
        let region = Region::new(backing, BELL_BYTES, Followers::Write)?;
        // SAFETY: the region is page aligned, zero filled and a page long, so the four words lie in it at offsets aligned for them, and nothing else refers to it yet
        unsafe {
            (*region.at(ARMED_AT).as_ptr().cast::<AtomicU64>()).store(armed, Relaxed);
            (*region.at(MAGIC_AT).as_ptr().cast::<AtomicU64>()).store(BELL_MAGIC, Relaxed);
            (*region.at(GENERATION_AT).as_ptr().cast::<AtomicU64>()).store(generation, Relaxed);
            (*region.at(VERSION_AT).as_ptr().cast::<AtomicU32>()).store(BELL_VERSION, Release);
        }
        Ok(Self {
            region,
            ring: Arc::default(),
        })
    }

    pub(super) fn region(&self) -> &Region {
        &self.region
    }

    pub(super) fn ring(&self) -> Arc<Ring> {
        Arc::clone(&self.ring)
    }

    #[inline(always)]
    fn word(&self, at: usize) -> &AtomicU32 {
        debug_assert!(at.is_multiple_of(align_of::<AtomicU32>()) && at < MAGIC_AT);
        // SAFETY: the region is page aligned, a page long, zero filled, and mapped for as long as `self` lives, and `at` is aligned and inside its first line
        unsafe { &*self.region.at(at).as_ptr().cast::<AtomicU32>() }
    }

    #[inline(always)]
    pub(super) fn waiting(&self) -> &AtomicU32 {
        self.word(WAITING_AT)
    }

    #[inline(always)]
    pub(super) fn armed(&self) -> &AtomicU64 {
        // SAFETY: the region is page aligned, a page long and mapped for as long as `self` lives, and the offset is eight-aligned inside its first line
        unsafe { &*self.region.at(ARMED_AT).as_ptr().cast::<AtomicU64>() }
    }

    pub(super) fn asked(&self) -> &AtomicU32 {
        self.word(ASKED_AT)
    }

    pub(super) fn served(&self) -> &AtomicU32 {
        self.word(SERVED_AT)
    }

    #[cold]
    #[inline(never)]
    fn wake(&self, head: &AtomicU64, seen: u32, published: u64) {
        wake_followers(
            &Kernel,
            self.waiting(),
            &self.ring,
            low_half(head),
            seen,
            published,
        );
    }
}

pub(super) fn wake_followers<F: Futex>(
    futex: &F,
    waiting: &AtomicU32,
    ring: &Ring,
    head: &AtomicU32,
    seen: u32,
    published: u64,
) {
    let woken = futex.wake(head, WAKE_FANOUT as u32);
    if woken as usize >= WAKE_FANOUT {
        ring.word.fetch_add(1, Release);
        futex.wake(&ring.word, 1);
    }
    if seen != tag(published) {
        let _ = waiting.compare_exchange(seen, 0, Relaxed, Relaxed);
    }
}

/// Whether tag `left` names a head published after the one `right` names, for heads less than two to the 30 apart.
const fn newer(left: u32, right: u32) -> bool {
    (left.wrapping_sub(right) << 1) as i32 > 0
}

/// Leaves `tag` for the writer, unless a tag of a newer head is there.
///
/// The word holds one tag for all the followers, and the writer clears a tag that names a head older than the one it publishes. So a tag is never stored over a newer one: the writer would take the older for stale and clear it, and the follower that left the newer would sleep through the next publish. The follower that leaves a newer tag in place does not sleep: a head past the one it saw is in memory, which it loads next.
fn leave_tag(waiting: &AtomicU32, tag: u32) {
    let mut left = waiting.load(SeqCst);
    while left == 0 || newer(tag, left) {
        match waiting.compare_exchange(left, tag, SeqCst, SeqCst) {
            Ok(_) => return,
            Err(now) => left = now,
        }
    }
}

/// The head of a journal as a follower that parks reads it: the writer's own atomic, or a word of a mapping the follower may only read.
///
/// # Safety
///
/// `low_half` returns the address of the first four bytes of the word `load` reads, aligned and mapped for reading for as long as the value is borrowed, and whatever writes the word does so atomically or from outside the Rust program.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) unsafe trait Head {
    /// The head, loaded in sequentially consistent order.
    fn load(&self) -> u64;

    fn low_half(&self) -> *const u32;
}

// SAFETY: the address is that of the atomic itself, which is borrowed, and an atomic is written atomically
unsafe impl Head for AtomicU64 {
    fn load(&self) -> u64 {
        self.load(SeqCst)
    }

    fn low_half(&self) -> *const u32 {
        low_half(self).as_ptr()
    }
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) fn sleep_on<F: Futex, H: Head>(
    futex: &F,
    waiting: &AtomicU32,
    arm: impl FnOnce() -> bool,
    head: &H,
    seen: u64,
) -> Waited {
    leave_tag(waiting, tag(seen));
    // the tag is stored, with a barrier, before the arming is looked at, and the head is loaded after it: see `arm`
    if !arm() {
        return Waited::TimedOut;
    }
    if head.load() != seen {
        return Waited::Changed;
    }
    // SAFETY: the contract of `Head` is the one `wait` asks of its word, and `head` is borrowed for the call
    unsafe { futex.wait(head.low_half(), seen as u32, Some(PARK)) }
}

pub(super) fn serve_wakes<F: Futex>(futex: &F, ring: &Ring, head: &AtomicU32) {
    loop {
        let seen = ring.word.load(Acquire);
        futex.wake(head, ALL);
        if ring.stopped.load(Acquire) {
            return;
        }
        // SAFETY: the word is an atomic borrowed for the call
        unsafe { futex.wait(ring.word.as_ptr(), seen, None) };
    }
}

/// The barrier of a follower, which cannot reach the daemon's threads itself: it asks the daemon's helper thread, through two words of the bell, to cross one for it, and waits a park period at most for the answer.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(super) struct Asked<'b, F> {
    pub(super) futex: &'b F,
    pub(super) asked: &'b AtomicU32,
    pub(super) served: &'b AtomicU32,
}

impl<F: Futex> Barrier for Asked<'_, F> {
    fn cross(&self) -> bool {
        let ticket = self.asked.fetch_add(1, SeqCst).wrapping_add(1);
        self.futex.wake(self.asked, ALL);
        let deadline = Instant::now() + PARK;
        loop {
            let served = self.served.load(SeqCst);
            if served.wrapping_sub(ticket) as i32 >= 0 {
                return true;
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return false;
            }
            // SAFETY: the word is an atomic borrowed for the call
            unsafe { self.futex.wait(self.served.as_ptr(), served, Some(left)) };
        }
    }
}

/// Crosses a barrier for every follower that asks: the count asked for is loaded before the barrier and stored as served after it, so a follower whose ticket it covers armed the word before the barrier.
pub(super) fn serve_arms<F: Futex, B: Barrier>(
    futex: &F,
    barrier: &B,
    asked: &AtomicU32,
    served: &AtomicU32,
    stopped: &AtomicBool,
) {
    loop {
        let seen = asked.load(SeqCst);
        if stopped.load(Acquire) {
            return;
        }
        if served.load(SeqCst) != seen && barrier.cross() {
            served.store(seen, SeqCst);
            futex.wake(served, ALL);
            thread::sleep(ARM_PAUSE);
            continue;
        }
        // SAFETY: the word is an atomic borrowed for the call
        unsafe { futex.wait(asked.as_ptr(), seen, None) };
    }
}

impl<M> Journal<M> {
    /// Wakes the followers when one left its tag, and says whether one had.
    #[inline(always)]
    pub(super) fn ring_bell(&self, published: u64) -> bool {
        let seen = self.bell.waiting().load(Relaxed);
        if seen != 0 {
            self.bell.wake(&self.control.head, seen, published);
        }
        seen != 0
    }

    /// Whether a reader may be asleep, so that the publish that loads this must run its barrier and look for one.
    #[inline(always)]
    pub(super) fn is_armed(&self) -> bool {
        arm::state(self.armed.load(Relaxed) | self.bell.armed().load(Relaxed)) != arm::UNARMED
    }

    /// Disarms after a run of publishes that woke nobody, and takes it back for the readers whose flag is found set after a barrier.
    #[cold]
    #[inline(never)]
    pub(super) fn disarm(&self) {
        let ports = arm::disarm(&self.armed);
        let followers = arm::disarm(self.bell.armed());
        if !ports && !followers {
            return;
        }
        std::sync::atomic::fence(SeqCst);
        if ports && self.any_parked() {
            arm::rearm(&self.armed);
        }
        if followers && self.bell.waiting().load(SeqCst) != 0 {
            arm::rearm(self.bell.armed());
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{cell::RefCell, ptr, time::Duration},
    };

    const HEAD: u64 = 40;
    const GENERATION: u64 = 0x6e65_6761_7469_6f6e;

    struct Recording {
        sleepers: u32,
        wakes: RefCell<Vec<(*const AtomicU32, u32)>>,
    }

    impl Recording {
        fn with_sleepers(sleepers: u32) -> Self {
            Self {
                sleepers,
                wakes: RefCell::default(),
            }
        }

        fn woke(&self, word: &AtomicU32) -> Vec<u32> {
            self.wakes
                .borrow()
                .iter()
                .filter(|(at, _)| ptr::eq(*at, word))
                .map(|(_, count)| *count)
                .collect()
        }
    }

    impl Futex for Recording {
        fn wake(&self, word: &AtomicU32, count: u32) -> u32 {
            self.wakes.borrow_mut().push((ptr::from_ref(word), count));
            self.sleepers.min(count)
        }

        unsafe fn wait(&self, _: *const u32, _: u32, _: Option<Duration>) -> Waited {
            Waited::TimedOut
        }
    }

    struct Pump {
        head: AtomicU64,
        waiting: AtomicU32,
        ring: Ring,
    }

    impl Pump {
        fn waited_on(head: u64, waiting: u32) -> Self {
            Self {
                head: AtomicU64::new(head),
                waiting: AtomicU32::new(waiting),
                ring: Ring::default(),
            }
        }

        fn publish(&self, futex: &Recording, published: u64) {
            self.head.store(published, Release);
            let seen = self.waiting.load(Relaxed);
            wake_followers(
                futex,
                &self.waiting,
                &self.ring,
                low_half(&self.head),
                seen,
                published,
            );
        }
    }

    #[test]
    fn a_new_bell_carries_the_magic_the_version_and_the_generation_a_follower_checks_before_it_parks()
     {
        let bell = Bell::new(Backing::Private, GENERATION, arm::UNARMED).unwrap();
        // SAFETY: the three words lie in the first page of the region, aligned, and live as long as `bell`
        let (magic, version, generation) = unsafe {
            (
                (*bell.region.at(MAGIC_AT).as_ptr().cast::<AtomicU64>()).load(Acquire),
                (*bell.region.at(VERSION_AT).as_ptr().cast::<AtomicU32>()).load(Acquire),
                (*bell.region.at(GENERATION_AT).as_ptr().cast::<AtomicU64>()).load(Acquire),
            )
        };

        assert_eq!(
            (magic, version, generation),
            (BELL_MAGIC, BELL_VERSION, GENERATION)
        );
    }

    #[test]
    fn a_tag_is_never_zero_and_differs_for_heads_less_than_two_to_the_31_apart() {
        assert_eq!(tag(0), TAG_BIT);
        assert_ne!(tag(7), tag(8));
        assert_ne!(tag(u64::from(u32::MAX >> 1)), tag(0));
        assert_eq!(tag(5 | (1 << 63)), tag(5));
    }

    #[test]
    fn a_publish_wakes_at_most_the_fanout_on_the_head_word_and_rings_only_when_it_woke_that_many() {
        for (sleepers, rings) in [(0, 0), (3, 0), (4, 1), (9, 1)] {
            let futex = Recording::with_sleepers(sleepers);
            let pump = Pump::waited_on(HEAD, tag(HEAD));

            pump.publish(&futex, HEAD + 1);

            let head = low_half(&pump.head);
            assert_eq!(futex.woke(head), [WAKE_FANOUT as u32]);
            assert_eq!(futex.woke(&pump.ring.word), vec![1; rings]);
            assert_eq!(pump.ring.word.load(Relaxed), rings as u32);
        }
    }

    #[test]
    fn a_tag_naming_an_older_head_is_cleared_and_one_naming_the_new_head_is_kept() {
        let futex = Recording::with_sleepers(1);
        let older = Pump::waited_on(HEAD, tag(HEAD));
        let current = Pump::waited_on(HEAD, tag(HEAD + 1));

        older.publish(&futex, HEAD + 1);
        current.publish(&futex, HEAD + 1);

        assert_eq!(older.waiting.load(Relaxed), 0);
        assert_eq!(current.waiting.load(Relaxed), tag(HEAD + 1));
    }

    #[test]
    fn a_tag_stored_between_the_load_and_the_clear_is_not_cleared() {
        let futex = Recording::with_sleepers(0);
        let pump = Pump::waited_on(HEAD, tag(HEAD));
        pump.waiting.store(tag(HEAD + 1), Relaxed);

        wake_followers(
            &futex,
            &pump.waiting,
            &pump.ring,
            low_half(&pump.head),
            tag(HEAD),
            HEAD + 1,
        );

        assert_eq!(pump.waiting.load(Relaxed), tag(HEAD + 1));
    }

    #[test]
    fn a_follower_that_sees_the_head_move_after_storing_its_tag_does_not_sleep() {
        let futex = Recording::with_sleepers(0);
        let waiting = AtomicU32::new(0);
        let head = AtomicU64::new(HEAD + 1);

        let waited = sleep_on(&futex, &waiting, || true, &head, HEAD);

        assert_eq!(waited, Waited::Changed);
        assert_eq!(waiting.load(Relaxed), tag(HEAD));
        assert!(futex.wakes.borrow().is_empty());
    }

    #[test]
    fn a_tag_is_left_over_an_older_one_and_over_none_and_never_over_a_newer_one() {
        for (left, mine, after) in [
            (0, tag(HEAD), tag(HEAD)),
            (tag(HEAD - 1), tag(HEAD), tag(HEAD)),
            (tag(HEAD), tag(HEAD), tag(HEAD)),
            (tag(HEAD + 1), tag(HEAD), tag(HEAD + 1)),
            (tag(u64::from(u32::MAX >> 1)), tag(1 << 31), tag(1 << 31)),
        ] {
            let waiting = AtomicU32::new(left);

            leave_tag(&waiting, mine);

            assert_eq!(waiting.load(Relaxed), after, "{left:#x} {mine:#x}");
        }
    }

    #[test]
    fn a_follower_that_cannot_arm_the_bell_does_not_sleep_and_leaves_its_tag() {
        let futex = Recording::with_sleepers(0);
        let waiting = AtomicU32::new(0);
        let head = AtomicU64::new(HEAD);

        let waited = sleep_on(&futex, &waiting, || false, &head, HEAD);

        assert_eq!(waited, Waited::TimedOut);
        assert_eq!(waiting.load(Relaxed), tag(HEAD));
    }

    #[test]
    fn a_follower_arms_after_it_left_its_tag_and_before_it_loads_the_head() {
        let futex = Recording::with_sleepers(0);
        let waiting = AtomicU32::new(0);
        let head = AtomicU64::new(HEAD);
        let arm = || {
            assert_eq!(waiting.load(Relaxed), tag(HEAD));
            head.store(HEAD + 1, Relaxed);
            true
        };

        assert_eq!(
            sleep_on(&futex, &waiting, arm, &head, HEAD),
            Waited::Changed
        );
    }

    struct Crossed(AtomicU32);

    impl Barrier for Crossed {
        fn cross(&self) -> bool {
            self.0.fetch_add(1, Relaxed);
            true
        }
    }

    #[test]
    fn the_armer_crosses_no_barrier_before_one_is_asked_for_and_stops_after_a_stop() {
        let futex = Recording::with_sleepers(0);
        let (asked, served) = (AtomicU32::new(0), AtomicU32::new(0));
        let crossed = Crossed(AtomicU32::new(0));

        serve_arms(&futex, &crossed, &asked, &served, &AtomicBool::new(true));

        assert_eq!(crossed.0.load(Relaxed), 0);
        assert!(futex.wakes.borrow().is_empty());
    }

    /// A futex whose wait on the word asked through stops the armer, and whose other waits return at once.
    struct StopsWhenIdle<'s> {
        stopped: &'s AtomicBool,
        asked: &'s AtomicU32,
        wakes: RefCell<Vec<*const AtomicU32>>,
    }

    impl Futex for StopsWhenIdle<'_> {
        fn wake(&self, word: &AtomicU32, _: u32) -> u32 {
            self.wakes.borrow_mut().push(ptr::from_ref(word));
            0
        }

        unsafe fn wait(&self, word: *const u32, _: u32, _: Option<Duration>) -> Waited {
            if ptr::eq(word, self.asked.as_ptr()) {
                self.stopped.store(true, Release);
            }
            Waited::Woken
        }
    }

    #[test]
    fn the_armer_crosses_one_barrier_for_all_that_was_asked_before_it_and_says_so_to_those_who_wait()
     {
        let (asked, served) = (AtomicU32::new(3), AtomicU32::new(1));
        let stopped = AtomicBool::new(false);
        let futex = StopsWhenIdle {
            stopped: &stopped,
            asked: &asked,
            wakes: RefCell::default(),
        };
        let crossed = Crossed(AtomicU32::new(0));

        serve_arms(&futex, &crossed, &asked, &served, &stopped);

        assert_eq!(crossed.0.load(Relaxed), 1);
        assert_eq!(served.load(Relaxed), 3);
        assert_eq!(*futex.wakes.borrow(), [ptr::from_ref(&served)]);
    }

    /// A futex whose wake of the word asked through is the armer's whole answer: it stores what was asked as served.
    struct AnswersAtOnce<'s> {
        asked: &'s AtomicU32,
        served: &'s AtomicU32,
        answers: bool,
    }

    impl Futex for AnswersAtOnce<'_> {
        fn wake(&self, word: &AtomicU32, _: u32) -> u32 {
            if self.answers && ptr::eq(word, self.asked) {
                self.served.store(self.asked.load(Relaxed), Relaxed);
            }
            0
        }

        unsafe fn wait(&self, _: *const u32, _: u32, _: Option<Duration>) -> Waited {
            thread::sleep(Duration::from_millis(1));
            Waited::TimedOut
        }
    }

    #[test]
    fn a_follower_asks_for_a_barrier_with_a_ticket_and_is_answered_once_that_ticket_is_served() {
        let (asked, served) = (AtomicU32::new(u32::MAX), AtomicU32::new(u32::MAX));
        let futex = AnswersAtOnce {
            asked: &asked,
            served: &served,
            answers: true,
        };
        let barrier = Asked {
            futex: &futex,
            asked: &asked,
            served: &served,
        };

        assert!(barrier.cross());

        assert_eq!((asked.load(Relaxed), served.load(Relaxed)), (0, 0));
    }

    #[test]
    fn a_follower_whose_daemon_never_answers_gives_up_after_a_park_period() {
        let (asked, served) = (AtomicU32::new(7), AtomicU32::new(7));
        let futex = AnswersAtOnce {
            asked: &asked,
            served: &served,
            answers: false,
        };
        let barrier = Asked {
            futex: &futex,
            asked: &asked,
            served: &served,
        };
        let started = Instant::now();

        assert!(!barrier.cross());

        assert!(started.elapsed() >= PARK);
        assert_eq!((asked.load(Relaxed), served.load(Relaxed)), (8, 7));
    }

    #[test]
    fn a_follower_that_sees_the_same_head_waits_on_its_low_half_for_one_park_period() {
        let futex = Recording::with_sleepers(0);
        let waiting = AtomicU32::new(0);
        let head = AtomicU64::new(HEAD);

        assert_eq!(
            sleep_on(&futex, &waiting, || true, &head, HEAD),
            Waited::TimedOut
        );
        assert_eq!(waiting.load(Relaxed), tag(HEAD));
    }

    #[test]
    fn the_ringer_wakes_everything_on_the_head_word_once_per_pass_and_stops_after_a_stop() {
        let futex = Recording::with_sleepers(2);
        let ring = Ring::default();
        let head = AtomicU32::new(0);
        ring.stopped.store(true, Release);

        serve_wakes(&futex, &ring, &head);

        assert_eq!(futex.woke(&head), [super::ALL]);
    }
}

#[cfg(all(test, not(miri)))]
mod model;
