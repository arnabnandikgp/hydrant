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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SourceState {
    #[default]
    Absent,
    Live,
    PublisherDead,
}

/// A later version may add a counter: start from `default()` and set the ones that are counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SourceStats {
    pub cells: u64,
    pub rejected_cells: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Polled {
    Progress,
    Empty,
    End,
}

/// The `LARGEST_DRAFT` of a source that drafts no room above the inline reservation, or none at all.
/// Every journal places such a room in its open segment whatever largest update it was opened for, so a pump has nothing to refuse.
pub const INLINE_DRAFTS: usize = INLINE_RESERVATION_MAX;

pub trait Source: Send + 'static {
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

    fn poll(&mut self, writer: &mut Writer<Self::Meta>) -> Polled;
    fn idle(&mut self);

    fn finish(&mut self, _writer: &mut Writer<Self::Meta>) {}

    fn ended(&self) -> Ended {
        Ended::SourceExhausted
    }

    fn state(&self) -> SourceState {
        SourceState::Live
    }

    fn stats(&self) -> SourceStats {
        SourceStats::default()
    }
}

/// A later version may add a field: it is read by field and never built or matched in full outside this crate.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct PumpReport {
    pub events: u64,
    pub bytes: u64,
    pub by_cause: [u64; CAUSES],
    pub lost: u64,
    pub rejected_cells: u64,
}

impl PumpReport {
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

pub struct Pump<S: Source> {
    source: S,
    writer: Writer<S::Meta>,
    shutdown: ShutdownSignal,
    state: SourceState,
}

impl<S: Source> Pump<S> {
    /// Refuses a writer whose journal has no place for the largest draft of the source.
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

    pub fn spawn(self, cpu: Option<usize>) -> io::Result<JoinHandle<PumpReport>> {
        thread::Builder::new()
            .name("hydrant-pump".into())
            .spawn(move || {
                pin::current_thread(cpu);
                self.run()
            })
    }

    pub fn run(mut self) -> PumpReport {
        loop {
            let sweep = self.sweep();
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
