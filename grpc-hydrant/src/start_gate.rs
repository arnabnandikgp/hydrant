use {
    crate::{drain::Listeners, metrics::Subscribers},
    hydrant::{
        journal::{Ended, Writer},
        pump::{Polled, Source, SourceState, SourceStats},
        shutdown::ShutdownSignal,
    },
};

enum Gate {
    Closed,
    Open,
}

pub struct StartGate<S> {
    inner: S,
    subscribers: Subscribers,
    wait_for: usize,
    gate: Gate,
    shutdown: ShutdownSignal,
    listeners: Listeners,
}

impl<S: Source> StartGate<S> {
    pub fn new(
        inner: S,
        subscribers: Subscribers,
        wait_for: usize,
        shutdown: ShutdownSignal,
        listeners: Listeners,
    ) -> Self {
        let waiter = subscribers.clone();
        shutdown.on_request(move || waiter.wake_waiter());
        Self {
            inner,
            subscribers,
            wait_for,
            gate: Gate::Closed,
            shutdown,
            listeners,
        }
    }
}

impl<S: Source> Source for StartGate<S> {
    type Meta = S::Meta;
    const LARGEST_DRAFT: usize = S::LARGEST_DRAFT;

    fn poll(&mut self, writer: &mut Writer<S::Meta>) -> Polled {
        if self.shutdown.requested() {
            return Polled::End;
        }
        if matches!(self.gate, Gate::Closed) {
            if self.subscribers.active() < self.wait_for {
                return Polled::Empty;
            }
            self.gate = Gate::Open;
        }
        self.inner.poll(writer)
    }

    fn idle(&mut self) {
        match self.gate {
            Gate::Closed => self
                .subscribers
                .wait_for_active(self.wait_for, || self.shutdown.requested()),
            Gate::Open => self.inner.idle(),
        }
    }

    fn finish(&mut self, writer: &mut Writer<S::Meta>) {
        if self.shutdown.requested() {
            self.listeners.close();
        }
        self.inner.finish(writer);
    }

    fn ended(&self) -> Ended {
        self.inner.ended()
    }

    fn state(&self) -> SourceState {
        self.inner.state()
    }

    fn stats(&self) -> SourceStats {
        self.inner.stats()
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        hydrant::journal::{JournalConfig, open},
        std::{
            sync::{
                Arc,
                atomic::{AtomicUsize, Ordering::Relaxed},
            },
            time::{Duration, Instant},
        },
    };

    const PATIENCE: Duration = Duration::from_secs(10);

    #[derive(Clone, Copy)]
    struct Tick;

    fn writer() -> Writer<Tick> {
        open::<Tick>(JournalConfig::default()).unwrap().writer
    }

    struct Counted(Arc<AtomicUsize>);

    const COUNTED_DRAFT: usize = 3 << 20;

    impl Source for Counted {
        type Meta = Tick;
        const LARGEST_DRAFT: usize = COUNTED_DRAFT;

        fn poll(&mut self, _: &mut Writer<Tick>) -> Polled {
            self.0.fetch_add(1, Relaxed);
            Polled::Empty
        }

        fn idle(&mut self) {}

        fn state(&self) -> SourceState {
            SourceState::PublisherDead
        }

        fn stats(&self) -> SourceStats {
            SourceStats {
                cells: 5,
                ..SourceStats::default()
            }
        }
    }

    fn closed_listeners() -> Listeners {
        Listeners::stopped_by(ShutdownSignal::manual().1).0
    }

    #[test]
    fn a_gated_source_names_the_largest_draft_of_the_source_behind_the_gate() {
        assert_eq!(StartGate::<Counted>::LARGEST_DRAFT, COUNTED_DRAFT);
    }

    fn gated(wait_for: usize) -> (StartGate<Counted>, Subscribers, Arc<AtomicUsize>) {
        let polled = Arc::new(AtomicUsize::new(0));
        let subscribers = Subscribers::default();
        let (shutdown, _) = ShutdownSignal::manual();
        let counted = Counted(Arc::clone(&polled));
        let gated = StartGate::new(
            counted,
            subscribers.clone(),
            wait_for,
            shutdown,
            closed_listeners(),
        );
        (gated, subscribers, polled)
    }

    #[test]
    fn one_connect_then_disconnect_does_not_open_a_gate_waiting_for_one_active_subscriber() {
        let (mut gated, subscribers, polled) = gated(1);
        let member = subscribers.clone();
        member.joined();
        drop(member);

        assert!(matches!(gated.poll(&mut writer()), Polled::Empty));

        assert_eq!(polled.load(Relaxed), 0);
        assert_eq!(subscribers.joined_total(), 1);
    }

    #[test]
    fn a_gated_source_reports_the_state_and_statistics_of_its_inner_source_even_while_closed() {
        let (gated, _, _) = gated(1);

        assert_eq!(gated.state(), SourceState::PublisherDead);
        assert_eq!(gated.stats().cells, 5);
    }

    #[test]
    fn the_gate_opens_while_enough_subscribers_are_active() {
        let (mut gated, subscribers, polled) = gated(1);
        let member = subscribers.clone();
        member.joined();

        gated.poll(&mut writer());

        assert_eq!(polled.load(Relaxed), 1);
    }

    #[test]
    fn an_idle_closed_gate_parks_until_the_threshold_is_crossed() {
        let (mut gated, subscribers, _) = gated(1);
        let member = subscribers.clone();
        let joiner = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            member.joined();
            member
        });

        let started = Instant::now();
        while subscribers.active() == 0 {
            gated.idle();
        }

        assert!(started.elapsed() < PATIENCE);
        drop(joiner.join().unwrap());
    }

    #[test]
    fn a_shutdown_request_wakes_an_idle_closed_gate_and_ends_the_source() {
        let (shutdown, trigger) = ShutdownSignal::manual();
        let counted = Counted(Arc::default());
        let mut gated = StartGate::new(
            counted,
            Subscribers::default(),
            1,
            shutdown,
            closed_listeners(),
        );
        let requester = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            trigger.request();
        });

        let started = Instant::now();
        gated.idle();

        assert!(started.elapsed() < PATIENCE);
        assert!(matches!(gated.poll(&mut writer()), Polled::End));
        requester.join().unwrap();
    }

    #[test]
    fn finishing_after_a_shutdown_request_stops_the_listeners_and_waits_until_they_are_closed() {
        const CLOSING_TAKES: Duration = Duration::from_millis(30);
        let (stopping, stop) = ShutdownSignal::manual();
        let stopped = stopping.notified();
        let (listeners, open) = Listeners::stopped_by(stop);
        let (shutdown, trigger) = ShutdownSignal::manual();
        let counted = Counted(Arc::default());
        let mut gated = StartGate::new(counted, Subscribers::default(), 0, shutdown, listeners);
        trigger.request();
        let acceptor = std::thread::spawn(move || {
            stopped.blocking_recv().unwrap();
            std::thread::sleep(CLOSING_TAKES);
            let closed_at = Instant::now();
            drop(open);
            closed_at
        });

        gated.finish(&mut writer());

        assert!(acceptor.join().unwrap() <= Instant::now());
    }
}
