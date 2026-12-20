//! The thread that moves events from a [`Source`] into a journal.
//!
//! A [`Pump`] polls its source in sweeps of at most 64 polls. After each sweep it publishes what the source wrote and the counters, and looks at the shutdown signal. While its sweeps end on an empty poll it keeps up with the source, and each record is published to the readers as it is written; after a sweep of 64 polls that never found the source empty it is behind, and the records of the next sweep are published 16 at a time. It is the only writer of its journal.

use {
    crate::{
        journal::{
            CAUSES, Cause, ConfigError, Ended, INLINE_RESERVATION_MAX, Lost, Meta, PumpStats,
            SweepStats, Writer,
        },
        pin,
        shutdown::ShutdownSignal,
    },
    std::{
        io,
        thread::{self, JoinHandle},
    },
};

/// What a source knows of the publisher behind it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SourceState {
    /// No stream is published.
    #[default]
    Absent,
    /// A stream is published and its publisher runs.
    Live,
    /// A stream is published and the process that published it has exited. On the turn to this state the pump writes a `PublisherGone` gap.
    PublisherDead,
}

/// Counters of a source, each a total since the source started.
///
/// A later version may add a counter: start from `default()` and set the ones that are counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SourceStats {
    /// Cells read from the ring.
    pub cells: u64,
    /// Cells the ring refused from its publishers because it was full.
    pub rejected_cells: u64,
}

/// What one [`Source::poll`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Polled {
    /// Something was read or written. The pump polls again.
    Progress,
    /// Nothing was ready. The pump ends the sweep and calls [`Source::idle`].
    Empty,
    /// The source will yield nothing more. The pump finishes it and closes the journal.
    End,
}

/// The `LARGEST_DRAFT` of a source that drafts no room above the inline reservation, or none at all.
/// Every journal places such a room in its open segment whatever largest update it was opened for, so a pump has nothing to refuse.
pub const INLINE_DRAFTS: usize = INLINE_RESERVATION_MAX;

/// What a [`Pump`] reads: the reader of a ring, a capture file, a test.
///
/// Every method is called on the pump's thread.
pub trait Source: Send + 'static {
    /// The metadata of the records the source writes.
    type Meta: Meta;
    /// The largest room the source drafts without having measured it against its writer, which a pump checks before it starts.
    /// It has no default, so a source that wraps another cannot leave the other's unnamed, and one that drafts only small rooms says so with `INLINE_DRAFTS`.
    ///
    /// ```compile_fail,E0046
    /// use hydrant::{journal::Writer, pump::{Polled, Source}};
    ///
    /// struct Unnamed;
    ///
    /// impl Source for Unnamed {
    ///     type Meta = u64;
    ///
    ///     fn poll(&mut self, _: &mut Writer<u64>) -> Polled {
    ///         Polled::End
    ///     }
    ///
    ///     fn idle(&mut self) {}
    /// }
    /// ```
    const LARGEST_DRAFT: usize;

    /// Reads what is ready, at most a bounded amount, and writes it to `writer` as events and gaps. It must not block: the shutdown signal is looked at only between sweeps.
    fn poll(&mut self, writer: &mut Writer<Self::Meta>) -> Polled;
    /// Called after a sweep that ended on [`Polled::Empty`]. This is where a source spins or sleeps, for a bounded time.
    fn idle(&mut self);

    /// Called once when the pump stops, before the journal closes, to write what the source still holds.
    fn finish(&mut self, _writer: &mut Writer<Self::Meta>) {}

    /// How the journal ends when `poll` returned [`Polled::End`]. A shutdown requested by then ends it as `Shutdown` whatever this says.
    fn ended(&self) -> Ended {
        Ended::SourceExhausted
    }

    /// The state of the publisher, read after every sweep.
    fn state(&self) -> SourceState {
        SourceState::Live
    }

    /// The counters published to the journal's observers after every sweep.
    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}

/// What a pump did, returned when it stops.
///
/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct PumpReport {
    /// Events appended to the journal.
    pub events: u64,
    /// Bytes of payload of those events, as stored.
    pub bytes: u64,
    /// Gap records written, by [`Cause::index`].
    pub by_cause: [u64; CAUSES],
    /// Events the publishers lost, as far as they were counted: the sum over the `Dropped` and `MissedBeforeAttach` gaps. It saturates.
    pub lost: u64,
    /// Cells the ring refused from its publishers because it was full, as the source counted them last.
    pub rejected_cells: u64,
}

impl PumpReport {
    /// Gap records written, of every cause.
    pub fn gaps(&self) -> u64 {
        self.by_cause.iter().sum()
    }
}

impl From<PumpStats> for PumpReport {
    fn from(stats: PumpStats) -> Self {
        Self {
            events: stats.appended,
            bytes: stats.bytes,
            by_cause: stats.gaps,
            lost: stats.lost_events,
            rejected_cells: stats.rejected_cells,
        }
    }
}

const SWEEP_POLLS: usize = 64;

enum Sweep {
    Swept,
    Empty,
    Ended,
}

/// A source, the writer of a journal and a shutdown signal, run until the source ends or the signal is requested.
pub struct Pump<S: Source> {
    source: S,
    writer: Writer<S::Meta>,
    shutdown: ShutdownSignal,
    state: SourceState,
}

impl<S: Source> Pump<S> {
    /// Refuses a writer whose journal has no place for the largest draft of the source.
    ///
    /// # Errors
    ///
    /// `ConfigError::DraftTooLarge` when [`Source::LARGEST_DRAFT`] is a room the writer's journal cannot hold.
    pub fn new(
        source: S,
        writer: Writer<S::Meta>,
        shutdown: ShutdownSignal,
    ) -> Result<Self, ConfigError> {
        writer.holds(S::LARGEST_DRAFT)?;
        Ok(Self {
            source,
            writer,
            shutdown,
            state: SourceState::Absent,
        })
    }

    /// Runs the pump on a new thread named `hydrant-pump`, pinned to `cpu` when one is given, as [`pin::current_thread`] pins.
    ///
    /// # Errors
    ///
    /// The error of the operating system when the thread cannot be spawned.
    pub fn spawn(self, cpu: Option<usize>) -> io::Result<JoinHandle<PumpReport>> {
        thread::Builder::new()
            .name("hydrant-pump".into())
            .spawn(move || {
                pin::current_thread(cpu);
                self.run()
            })
    }

    /// Runs the pump on the calling thread until the source returns [`Polled::End`] or the shutdown signal is requested, which is noticed within one sweep and one `idle`.
    ///
    /// Before it returns it calls [`Source::finish`] and closes the journal, so every reader reads on to `Ended`.
    pub fn run(mut self) -> PumpReport {
        self.writer.publish_each_record(true);
        loop {
            let sweep = self.sweep();
            self.writer
                .publish_each_record(!matches!(sweep, Sweep::Swept));
            self.follow_publisher();
            let stats = self.source.stats();
            self.writer.end_sweep(SweepStats {
                cells: stats.cells,
                rejected_cells: stats.rejected_cells,
            });
            match sweep {
                Sweep::Ended => {
                    let ended = self.source.ended();
                    return self.close(ended);
                }
                _ if self.shutdown.requested() => return self.close(Ended::Shutdown),
                Sweep::Empty => self.source.idle(),
                Sweep::Swept => {}
            }
        }
    }

    fn follow_publisher(&mut self) {
        let state = self.source.state();
        let died = state == SourceState::PublisherDead && self.state != state;
        self.state = state;
        if died {
            self.writer.gap(Cause::PublisherGone, Lost::Unknown);
        }
    }

    fn close(mut self, ended: Ended) -> PumpReport {
        self.source.finish(&mut self.writer);
        let ended = if self.shutdown.requested() {
            Ended::Shutdown
        } else {
            ended
        };
        let report = PumpReport::from(self.writer.stats());
        self.writer.close(ended);
        #[cfg(feature = "hop-timing")]
        crate::hop::dump();
        drop(self.source);
        report
    }

    fn sweep(&mut self) -> Sweep {
        for _ in 0..SWEEP_POLLS {
            match self.source.poll(&mut self.writer) {
                Polled::Progress => {}
                Polled::Empty => return Sweep::Empty,
                Polled::End => return Sweep::Ended,
            }
        }
        Sweep::Swept
    }
}
