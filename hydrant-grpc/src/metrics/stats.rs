use {
    super::{Audience, Extra, Vocabulary, census::Subscribers, traffic::Readout},
    hydrant::{
        acceptor::{DroppedConnections, Load},
        journal::Observer,
        pump::PumpReport,
    },
    std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

/// What the metrics are read from at each scrape. A clone reads the same sources.
pub struct Stats<M> {
    pub(crate) observer: Observer<M>,
    pub(crate) subscribers: Subscribers,
    pub(crate) dropped: DroppedConnections,
    pub(crate) discarded: Discarded,
    pub(crate) loads: Vec<Load>,
    pub(crate) audience: Audience,
    pub(crate) vocabulary: &'static Vocabulary,
    pub(crate) extra: Arc<[Extra]>,
}

/// A counter of events dropped before they reached the journal, exposed under the name of [`Vocabulary::discarded`]. A clone counts into the same total.
#[derive(Clone, Default)]
pub struct Discarded(Arc<AtomicU64>);

pub(super) struct Readings<'s, M> {
    pub(super) stats: &'s Stats<M>,
    pub(super) pump: PumpReport,
    pub(super) window: Window,
    pub(super) traffic: Readout,
}

impl<M> Stats<M> {
    pub(super) fn read(&self) -> Readings<'_, M> {
        Readings {
            stats: self,
            pump: self.pump(),
            window: self.window(),
            traffic: self.traffic(),
        }
    }

    /// Stats for a process that writes a journal and serves no gRPC: its endpoint exposes the journal series alone, without the subscriber and connection series.
    pub fn journal_only(
        observer: Observer<M>,
        discarded: Discarded,
        vocabulary: &'static Vocabulary,
    ) -> Self {
        Self {
            observer,
            subscribers: Subscribers::default(),
            dropped: DroppedConnections::default(),
            discarded,
            loads: Vec::new(),
            audience: Audience::Ring,
            vocabulary,
            extra: Arc::default(),
        }
    }

    /// The same stats with `extra` written after the server's own series at each scrape, in the order given.
    pub fn with_extra(self, extra: Vec<Extra>) -> Self {
        Self {
            extra: extra.into(),
            ..self
        }
    }

    pub(crate) fn pump(&self) -> PumpReport {
        PumpReport::from(self.observer.pump())
    }

    pub(super) fn window(&self) -> Window {
        Window::of(&self.observer)
    }

    pub(crate) fn open_connections(&self) -> u64 {
        self.loads.iter().map(Load::open).sum::<usize>() as u64
    }

    pub(crate) fn traffic(&self) -> Readout {
        self.subscribers.traffic().read()
    }
}

impl<M> Clone for Stats<M> {
    fn clone(&self) -> Self {
        Self {
            observer: self.observer.clone(),
            subscribers: self.subscribers.clone(),
            dropped: self.dropped.clone(),
            discarded: self.discarded.clone(),
            loads: self.loads.clone(),
            audience: self.audience,
            vocabulary: self.vocabulary,
            extra: Arc::clone(&self.extra),
        }
    }
}

impl Discarded {
    /// Counts one dropped event.
    pub fn record(&self) {
        self.0.fetch_add(1, Relaxed);
    }

    /// The events counted so far.
    pub fn count(&self) -> u64 {
        self.0.load(Relaxed)
    }
}

pub(super) struct Window {
    pub(super) oldest: Option<u64>,
    pub(super) positions: u64,
}

impl Window {
    fn of<M>(observer: &Observer<M>) -> Self {
        let oldest = observer.complete_from();
        let positions = oldest.map_or(0, |oldest| (observer.horizon() + 1).saturating_sub(oldest));
        Self { oldest, positions }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        hydrant::journal::{JournalConfig, Opened, SweepStats, open},
    };

    #[test]
    fn the_window_follows_the_journal_as_positions_are_appended() {
        let Opened {
            mut writer,
            observer,
            ..
        } = open::<()>(JournalConfig::default()).unwrap();
        assert_eq!(Window::of(&observer).positions, 0);

        for position in 10..=19 {
            writer.put(&[0; 8], (), position);
        }
        writer.end_sweep(SweepStats::default());

        let window = Window::of(&observer);
        assert_eq!((window.oldest, window.positions), (Some(11), 9));
    }
}
