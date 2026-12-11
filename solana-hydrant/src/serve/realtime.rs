use {
    crate::{account::AccountMeta, capture_source::Stamped},
    hydrant::{
        journal::Writer,
        pump::{Polled, Source, SourceState, SourceStats},
    },
    std::{
        thread,
        time::{Duration, Instant},
    },
};

const LONGEST_NAP: Duration = Duration::from_micros(500);

enum Clock {
    Unstarted,
    Running { first_ns: u64, started: Instant },
}

pub struct Realtime<S> {
    inner: S,
    clock: Clock,
    waiting: Option<Duration>,
}

impl<S: Source<Meta = AccountMeta> + Stamped> Realtime<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            clock: Clock::Unstarted,
            waiting: None,
        }
    }

    fn wait_for(&mut self, published_at_ns: u64) -> Duration {
        if published_at_ns == 0 {
            return Duration::ZERO;
        }
        let Clock::Running { first_ns, started } = &self.clock else {
            self.clock = Clock::Running {
                first_ns: published_at_ns,
                started: Instant::now(),
            };
            return Duration::ZERO;
        };
        let due = Duration::from_nanos(published_at_ns.saturating_sub(*first_ns));
        due.saturating_sub(started.elapsed())
    }
}

impl<S: Source<Meta = AccountMeta> + Stamped> Source for Realtime<S> {
    type Meta = AccountMeta;
    const LARGEST_DRAFT: usize = S::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<AccountMeta>) -> Polled {
        let wait = self
            .inner
            .next_stamp_ns()
            .map_or(Duration::ZERO, |stamp| self.wait_for(stamp));
        if !wait.is_zero() {
            self.waiting = Some(wait);
            return Polled::Empty;
        }
        self.waiting = None;
        self.inner.poll(writer)
    }

    fn idle(&mut self) {
        match self.waiting {
            Some(wait) => thread::sleep(wait.min(LONGEST_NAP)),
            None => self.inner.idle(),
        }
    }

    fn finish(&mut self, writer: &mut Writer<AccountMeta>) {
        self.inner.finish(writer);
    }

    fn state(&self) -> SourceState {
        self.inner.state()
    }

    fn stats(&self) -> SourceStats {
        self.inner.stats()
    }
}
