use {
    super::{
        Journal, WAKE_FANOUT,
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
    },
};

pub(super) const BELL_LINK: &str = "bell";
pub(super) const BELL_TEMPORARY_LINK: &str = "bell.tmp";
pub(super) const BELL_BYTES: usize = 4096;
pub(super) const BELL_MAGIC: u64 = u64::from_le_bytes(*b"HYDRBELL");
pub(super) const BELL_VERSION: u32 = 2;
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
    /// A bell for the journal of `generation`, which it carries so that a follower pairs it with no other journal.
    pub(super) fn new(backing: Backing, generation: u64) -> io::Result<Self> {
        let region = Region::new(backing, BELL_BYTES, Followers::Write)?;
        // SAFETY: the region is page aligned, zero filled and a page long, so the three words lie in it at offsets aligned for them, and nothing else refers to it yet
        unsafe {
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
    fn waiting(&self) -> &AtomicU32 {
        // SAFETY: the region is page aligned, at least a word long, zero filled, and mapped for as long as `self` lives
        unsafe { &*self.region.at(0).as_ptr().cast::<AtomicU32>() }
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
    head: &H,
    seen: u64,
) -> Waited {
    waiting.store(tag(seen), SeqCst);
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

impl<M> Journal<M> {
    #[inline(always)]
    pub(super) fn ring_bell(&self, published: u64) {
        let seen = self.bell.waiting().load(Relaxed);
        if seen != 0 {
            self.bell.wake(&self.control.head, seen, published);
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
        let bell = Bell::new(Backing::Private, GENERATION).unwrap();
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

        let waited = sleep_on(&futex, &waiting, &head, HEAD);

        assert_eq!(waited, Waited::Changed);
        assert_eq!(waiting.load(Relaxed), tag(HEAD));
        assert!(futex.wakes.borrow().is_empty());
    }

    #[test]
    fn a_follower_that_sees_the_same_head_waits_on_its_low_half_for_one_park_period() {
        let futex = Recording::with_sleepers(0);
        let waiting = AtomicU32::new(0);
        let head = AtomicU64::new(HEAD);

        assert_eq!(sleep_on(&futex, &waiting, &head, HEAD), Waited::TimedOut);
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
