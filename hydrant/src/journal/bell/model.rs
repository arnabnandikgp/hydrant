use {
    super::{Ring, serve_wakes, sleep_on, tag, wake_followers},
    crate::journal::{
        WAKE_FANOUT,
        futex::{ALL, Futex, Waited, low_half},
    },
    std::{
        cell::RefCell,
        collections::HashSet,
        ptr,
        sync::{
            Arc, Condvar, Mutex, MutexGuard, PoisonError,
            atomic::{
                self, AtomicU32, AtomicU64, AtomicUsize,
                Ordering::{Relaxed, Release, SeqCst},
            },
            mpsc,
        },
        thread::{self, JoinHandle},
        time::{Duration, Instant},
    },
};

const FOLLOWERS: usize = 2 * WAKE_FANOUT - 2;
const LOCKSTEP_ROUNDS: u64 = 300;
const RACING_ROUNDS: u64 = 3_000;
const DEADLINE: Duration = Duration::from_secs(30);
const STRANDED_AFTER: Duration = Duration::from_millis(150);
const POLL: Duration = Duration::from_micros(50);
const JITTER_MASK: u64 = 0b111;

type Hook = Box<dyn FnMut() + Send>;

#[derive(Default)]
struct Queue {
    waiters: Vec<(usize, u64)>,
    woken: HashSet<u64>,
    next: u64,
}

#[derive(Default)]
struct Model {
    queue: Mutex<Queue>,
    changed: Condvar,
    after_wake: Mutex<Option<Hook>>,
}

impl Model {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn asleep_on(&self, word: &AtomicU32) -> usize {
        let at = ptr::from_ref(word) as usize;
        self.lock()
            .waiters
            .iter()
            .filter(|(on, _)| *on == at)
            .count()
    }
}

impl Futex for Model {
    fn wake(&self, word: &AtomicU32, count: u32) -> u32 {
        let at = ptr::from_ref(word) as usize;
        let mut queue = self.lock();
        let mut woken = 0;
        let mut index = 0;
        while index < queue.waiters.len() && woken < count {
            if queue.waiters[index].0 == at {
                let (_, token) = queue.waiters.remove(index);
                queue.woken.insert(token);
                woken += 1;
            } else {
                index += 1;
            }
        }
        drop(queue);
        self.changed.notify_all();
        if let Some(hook) = self
            .after_wake
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            hook();
        }
        woken
    }

    unsafe fn wait(&self, word: *const u32, expected: u32, _timeout: Option<Duration>) -> Waited {
        let mut queue = self.lock();
        // SAFETY: the tests of the model wait only on atomics they hold for the call, which other threads store to
        if unsafe { AtomicU32::from_ptr(word.cast_mut()) }.load(SeqCst) != expected {
            return Waited::Changed;
        }
        let token = queue.next;
        queue.next += 1;
        queue.waiters.push((word as usize, token));
        while !queue.woken.remove(&token) {
            queue = self
                .changed
                .wait(queue)
                .unwrap_or_else(PoisonError::into_inner);
        }
        Waited::Woken
    }
}

struct Rig {
    futex: Arc<Model>,
    head: Arc<AtomicU64>,
    waiting: Arc<AtomicU32>,
    ring: Arc<Ring>,
    progress: Arc<Vec<AtomicU64>>,
}

impl Rig {
    fn new(followers: usize) -> Self {
        Self {
            futex: Arc::default(),
            head: Arc::default(),
            waiting: Arc::default(),
            ring: Arc::default(),
            progress: Arc::new((0..followers).map(|_| AtomicU64::new(0)).collect()),
        }
    }

    fn start_ringer(&self) -> JoinHandle<()> {
        let (futex, head, ring) = (
            Arc::clone(&self.futex),
            Arc::clone(&self.head),
            Arc::clone(&self.ring),
        );
        thread::spawn(move || serve_wakes(&*futex, &ring, low_half(&head)))
    }

    fn stop_ringer(&self, ringer: JoinHandle<()>) {
        self.ring.stopped.store(true, Release);
        self.ring.word.fetch_add(1, Release);
        self.futex.wake(&self.ring.word, ALL);
        ringer.join().unwrap();
    }

    fn start_follower(&self, index: usize, rounds: u64) -> JoinHandle<()> {
        let (futex, head, waiting, progress) = (
            Arc::clone(&self.futex),
            Arc::clone(&self.head),
            Arc::clone(&self.waiting),
            Arc::clone(&self.progress),
        );
        thread::spawn(move || {
            for round in 1..=rounds {
                loop {
                    let seen = head.load(SeqCst);
                    if seen >= round {
                        break;
                    }
                    sleep_on(&*futex, &waiting, || true, &*head, seen);
                }
                progress[index].store(round, SeqCst);
            }
        })
    }

    fn publish(&self, published: u64) {
        self.head.store(published, Release);
        atomic::fence(SeqCst);
        let seen = self.waiting.load(Relaxed);
        if seen != 0 {
            wake_followers(
                &*self.futex,
                &self.waiting,
                &self.ring,
                low_half(&self.head),
                seen,
                published,
            );
        }
    }

    fn wait_until(&self, what: &str, done: impl Fn() -> bool) {
        let deadline = Instant::now() + DEADLINE;
        while !done() {
            assert!(Instant::now() < deadline, "stuck waiting for {what}");
            thread::sleep(POLL);
        }
    }

    fn all_reached(&self, round: u64) -> bool {
        self.progress
            .iter()
            .all(|reached| reached.load(SeqCst) >= round)
    }

    fn all_asleep(&self) -> bool {
        self.futex.asleep_on(low_half(&self.head)) == self.progress.len()
    }
}

#[test]
fn every_follower_asleep_on_a_stale_head_is_woken_by_the_next_publish_with_the_ringer_in_play() {
    let rig = Rig::new(FOLLOWERS);
    let ringer = rig.start_ringer();
    let followers: Vec<_> = (0..FOLLOWERS)
        .map(|index| rig.start_follower(index, LOCKSTEP_ROUNDS))
        .collect();

    for round in 1..=LOCKSTEP_ROUNDS {
        rig.wait_until("every follower to sleep", || rig.all_asleep());
        rig.publish(round);
        rig.wait_until("every follower to wake", || rig.all_reached(round));
    }

    followers
        .into_iter()
        .for_each(|follower| follower.join().unwrap());
    rig.stop_ringer(ringer);
}

fn jitter(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state & JITTER_MASK
}

#[test]
fn no_wake_is_lost_when_followers_arrive_while_the_pump_publishes_at_random_moments() {
    let rig = Rig::new(FOLLOWERS);
    let ringer = rig.start_ringer();
    let followers: Vec<_> = (0..FOLLOWERS)
        .map(|index| rig.start_follower(index, RACING_ROUNDS))
        .collect();
    let mut state = 0x9E37_79B9_7F4A_7C15;

    for round in 1..=RACING_ROUNDS {
        (0..jitter(&mut state)).for_each(|_| thread::yield_now());
        rig.publish(round);
        rig.wait_until("every follower to reach the round", || {
            rig.all_reached(round)
        });
    }

    followers
        .into_iter()
        .for_each(|follower| follower.join().unwrap());
    rig.stop_ringer(ringer);
}

fn plain_flag_wake<F: Futex>(futex: &F, waiting: &AtomicU32, head: &AtomicU32, published: u64) {
    futex.wake(head, WAKE_FANOUT as u32);
    waiting.store(0, Relaxed);
    let _ = published;
}

fn strand_after_a_late_tag(wake: impl Fn(&Rig, u64)) -> bool {
    let rig = Rig::new(1);
    rig.waiting.store(tag(0), SeqCst);
    let (go, started) = mpsc::channel::<()>();
    let late = {
        let (futex, head, waiting) = (
            Arc::clone(&rig.futex),
            Arc::clone(&rig.head),
            Arc::clone(&rig.waiting),
        );
        thread::spawn(move || {
            started.recv().unwrap();
            sleep_on(&*futex, &waiting, || true, &*head, 1);
        })
    };
    let hooked = {
        let (futex, head) = (Arc::clone(&rig.futex), Arc::clone(&rig.head));
        let go = RefCell::new(Some(go));
        move || {
            if let Some(go) = go.borrow_mut().take() {
                go.send(()).unwrap();
                let deadline = Instant::now() + DEADLINE;
                while futex.asleep_on(low_half(&head)) == 0 {
                    assert!(Instant::now() < deadline, "the late follower never slept");
                    thread::sleep(POLL);
                }
            }
        }
    };
    *rig.futex.after_wake.lock().unwrap() = Some(Box::new(hooked));

    rig.head.store(1, Release);
    atomic::fence(SeqCst);
    wake(&rig, 1);
    rig.head.store(2, Release);
    atomic::fence(SeqCst);
    if rig.waiting.load(Relaxed) != 0 {
        wake(&rig, 2);
    }
    thread::sleep(STRANDED_AFTER);
    *rig.futex.after_wake.lock().unwrap() = None;
    let stranded = rig.futex.asleep_on(low_half(&rig.head)) == 1;
    rig.futex.wake(low_half(&rig.head), ALL);
    late.join().unwrap();
    stranded
}

#[test]
fn a_tag_stored_after_the_wake_and_before_the_clear_survives_and_is_woken_by_the_next_publish() {
    let stranded = strand_after_a_late_tag(|rig, published| {
        wake_followers(
            &*rig.futex,
            &rig.waiting,
            &rig.ring,
            low_half(&rig.head),
            tag(0),
            published,
        )
    });

    assert!(!stranded);
}

#[test]
fn the_same_schedule_strands_a_follower_when_the_flag_is_cleared_unconditionally() {
    let stranded = strand_after_a_late_tag(|rig, published| {
        plain_flag_wake(&*rig.futex, &rig.waiting, low_half(&rig.head), published)
    });

    assert!(stranded);
}

#[test]
fn the_model_futex_sleeps_only_while_the_word_equals_the_expected_value_and_wakes_in_arrival_order()
{
    let model = Arc::new(Model::default());
    let word = Arc::new(AtomicU32::new(7));
    let reached = Arc::new(AtomicUsize::new(0));
    // SAFETY: the word is an atomic this test holds
    assert_eq!(
        unsafe { model.wait(word.as_ptr(), 8, None) },
        Waited::Changed
    );
    let sleepers: Vec<_> = (0..3)
        .map(|_| {
            let (model, word, reached) =
                (Arc::clone(&model), Arc::clone(&word), Arc::clone(&reached));
            thread::spawn(move || {
                // SAFETY: the word is an atomic this thread holds
                unsafe { model.wait(word.as_ptr(), 7, None) };
                reached.fetch_add(1, Relaxed);
            })
        })
        .collect();
    while model.asleep_on(&word) < 3 {
        thread::yield_now();
    }

    assert_eq!(model.wake(&word, 2), 2);
    while reached.load(Relaxed) < 2 {
        thread::yield_now();
    }
    thread::sleep(STRANDED_AFTER);
    assert_eq!(reached.load(Relaxed), 2);
    assert_eq!(model.wake(&word, ALL), 1);
    sleepers
        .into_iter()
        .for_each(|sleeper| sleeper.join().unwrap());
}
