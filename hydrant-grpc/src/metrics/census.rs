use {
    super::traffic::Ledger,
    hydrant::shard::Reason,
    std::{
        sync::{
            Arc, Mutex, MutexGuard,
            atomic::{
                AtomicBool, AtomicU64, AtomicUsize,
                Ordering::{AcqRel, Acquire, Relaxed},
            },
        },
        thread::{self, Thread},
    },
};

pub(crate) const CLOSES: usize = Reason::NAMES.len() + 2;
const CLIENT: usize = Reason::NAMES.len();
const STALLED: usize = CLIENT + 1;

pub(crate) fn close_names() -> impl Iterator<Item = &'static str> {
    Reason::NAMES.iter().copied().chain(["client", "stalled"])
}

struct Waiting {
    thread: Thread,
    threshold: usize,
}

#[derive(Default)]
struct Roster {
    joined_total: AtomicUsize,
    active: AtomicUsize,
    closes: [AtomicU64; CLOSES],
    authorized: AtomicU64,
    unauthorized: AtomicU64,
    traffic: Ledger,
    waiting: Mutex<Option<Waiting>>,
}

impl Roster {
    fn waiting(&self) -> MutexGuard<'_, Option<Waiting>> {
        self.waiting.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wake_if_crossed(&self, active: usize) {
        if let Some(waiting) = &*self.waiting()
            && active >= waiting.threshold
        {
            waiting.thread.unpark();
        }
    }
}

/// The census of a server's subscribers: how many have a subscription open, why sessions closed, how many requests were authorized, and what each subscriber was sent. A clone shares the counts. Outside this crate it is only built and handed to [`ServeConfig`](crate::serve::ServeConfig).
#[derive(Default)]
pub struct Subscribers {
    roster: Arc<Roster>,
    joined: AtomicBool,
}

impl Clone for Subscribers {
    fn clone(&self) -> Self {
        Self {
            roster: Arc::clone(&self.roster),
            joined: AtomicBool::new(false),
        }
    }
}

impl Subscribers {
    pub(crate) fn joined(&self) {
        if self.joined.swap(true, AcqRel) {
            return;
        }
        self.roster.joined_total.fetch_add(1, Relaxed);
        let active = self.roster.active.fetch_add(1, AcqRel) + 1;
        self.roster.wake_if_crossed(active);
    }

    pub(crate) fn active(&self) -> usize {
        self.roster.active.load(Acquire)
    }

    pub(crate) fn joined_total(&self) -> usize {
        self.roster.joined_total.load(Relaxed)
    }

    pub(crate) fn closed(&self, reason: Reason) {
        self.roster.closes[reason.index()].fetch_add(1, Relaxed);
    }

    pub(crate) fn left(&self) {
        self.roster.closes[CLIENT].fetch_add(1, Relaxed);
    }

    pub(crate) fn stalled(&self) {
        self.roster.closes[STALLED].fetch_add(1, Relaxed);
    }

    pub(crate) fn closes(&self) -> [u64; CLOSES] {
        self.roster
            .closes
            .each_ref()
            .map(|count| count.load(Relaxed))
    }

    pub(crate) fn authorized(&self) {
        self.roster.authorized.fetch_add(1, Relaxed);
    }

    pub(crate) fn unauthorized(&self) {
        self.roster.unauthorized.fetch_add(1, Relaxed);
    }

    pub(crate) fn authorized_total(&self) -> u64 {
        self.roster.authorized.load(Relaxed)
    }

    pub(crate) fn unauthorized_total(&self) -> u64 {
        self.roster.unauthorized.load(Relaxed)
    }

    pub(crate) fn traffic(&self) -> &Ledger {
        &self.roster.traffic
    }

    pub(crate) fn wake_waiter(&self) {
        if let Some(waiting) = &*self.roster.waiting() {
            waiting.thread.unpark();
        }
    }

    pub(crate) fn wait_for_active(&self, threshold: usize, interrupted: impl Fn() -> bool) {
        if self.active() >= threshold {
            return;
        }
        *self.roster.waiting() = Some(Waiting {
            thread: thread::current(),
            threshold,
        });
        if self.active() < threshold && !interrupted() {
            thread::park();
        }
        *self.roster.waiting() = None;
    }
}

impl Drop for Subscribers {
    fn drop(&mut self) {
        if self.joined.swap(false, AcqRel) {
            self.roster.active.fetch_sub(1, AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::time::{Duration, Instant},
    };

    const PATIENCE: Duration = Duration::from_secs(30);
    const HEAD_START: Duration = Duration::from_millis(50);
    const NEVER: fn() -> bool = || false;

    #[test]
    fn a_handle_counts_once_while_alive_and_leaves_the_active_count_when_dropped() {
        let subscribers = Subscribers::default();
        let member = subscribers.clone();
        member.joined();
        member.joined();

        assert_eq!((subscribers.active(), subscribers.joined_total()), (1, 1));
        drop(member);

        assert_eq!((subscribers.active(), subscribers.joined_total()), (0, 1));
    }

    #[test]
    fn each_reason_and_a_client_that_left_are_counted_on_their_own() {
        let subscribers = Subscribers::default();
        subscribers.closed(Reason::Lagged);
        subscribers.closed(Reason::Lagged);
        subscribers.closed(Reason::Shutdown);
        subscribers.left();
        subscribers.stalled();

        assert_eq!(subscribers.closes(), [0, 2, 0, 0, 1, 0, 1, 1]);
        assert_eq!(close_names().count(), CLOSES);
    }

    #[test]
    fn handles_that_never_joined_do_not_count() {
        let subscribers = Subscribers::default();
        drop(subscribers.clone());

        assert_eq!((subscribers.active(), subscribers.joined_total()), (0, 0));
    }

    #[test]
    fn the_join_that_crosses_the_threshold_unparks_the_waiter() {
        let subscribers = Subscribers::default();
        let joiner = subscribers.clone();
        let handle = thread::spawn(move || {
            thread::sleep(HEAD_START);
            joiner.joined();
            joiner
        });

        let started = Instant::now();
        subscribers.wait_for_active(1, NEVER);

        assert!(started.elapsed() < PATIENCE / 2);
        assert_eq!(subscribers.active(), 1);
        drop(handle.join().unwrap());
    }

    #[test]
    fn a_join_below_the_threshold_leaves_the_waiter_parked_until_it_is_woken() {
        let subscribers = Subscribers::default();
        let (joiner, waker) = (subscribers.clone(), subscribers.clone());
        let started = Instant::now();
        let handle = thread::spawn(move || {
            joiner.joined();
            thread::sleep(HEAD_START);
            waker.wake_waiter();
            joiner
        });

        subscribers.wait_for_active(2, NEVER);

        assert!(started.elapsed() >= HEAD_START);
        assert!(started.elapsed() < PATIENCE / 2);
        drop(handle.join().unwrap());
    }

    #[test]
    fn an_interrupted_waiter_does_not_park() {
        let subscribers = Subscribers::default();

        let started = Instant::now();
        subscribers.wait_for_active(1, || true);

        assert!(started.elapsed() < PATIENCE / 2);
    }

    #[test]
    fn waking_the_waiter_returns_it_without_a_join() {
        let subscribers = Subscribers::default();
        let waker = subscribers.clone();
        let handle = thread::spawn(move || {
            thread::sleep(HEAD_START);
            waker.wake_waiter();
        });

        let started = Instant::now();
        subscribers.wait_for_active(1, NEVER);

        assert!(started.elapsed() < PATIENCE / 2);
        handle.join().unwrap();
    }
}
