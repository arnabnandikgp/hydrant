use {
    crate::{
        journal::{CAUSES, Cause, ConfigError, Ended, Lost, Meta, PumpStats, SweepStats, Writer},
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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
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

pub trait Source: Send + 'static {
    type Meta: Meta;
    /// The largest room the source drafts without having measured it against its writer, which a pump checks before it starts; 0 for a source that makes no such draft.
    /// A source that wraps another names the other's.
    const LARGEST_DRAFT: usize = 0;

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

#[derive(Debug, Default, Clone, Copy)]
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
