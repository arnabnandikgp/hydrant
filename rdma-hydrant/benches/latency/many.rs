use {
    crate::{export::connect_when_exported, stamp::Stamp},
    hydrant::journal::{Next, Source},
    rdma_hydrant::Remote,
    std::{
        error::Error,
        net::SocketAddr,
        thread,
        time::{Duration, Instant},
    },
};

#[derive(clap::Args)]
pub struct Fleet {
    /// Seconds to follow after the first event
    seconds: u64,
    /// Remote readers to attach to the one exporter
    #[arg(long)]
    readers: usize,
    /// Threads that share the readers, each polling its share in turn
    #[arg(long)]
    threads: usize,
}

pub fn run(addr: SocketAddr, fleet: &Fleet) -> Result<(), Box<dyn Error>> {
    let mut remotes = vec![connect_when_exported(addr)?];
    for _ in 1..fleet.readers {
        remotes.push(Remote::connect(addr)?);
    }
    let window = Duration::from_secs(fleet.seconds);
    let share = fleet.readers.div_ceil(fleet.threads.max(1));
    let mut followed: Vec<Followed> = remotes.into_iter().map(Followed::new).collect();
    thread::scope(|scope| {
        for group in followed.chunks_mut(share) {
            scope.spawn(move || follow(group, window));
        }
    });
    Tally::of(&followed).print(fleet);
    Ok(())
}

fn follow(group: &mut [Followed], window: Duration) {
    let mut first: Option<Instant> = None;
    while first.is_none_or(|first| first.elapsed() < window) && group.iter().any(Followed::open) {
        for followed in group.iter_mut().filter(|followed| followed.open()) {
            if followed.step() == Step::Event {
                first.get_or_insert_with(Instant::now);
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    Event,
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Standing {
    Open,
    Finished,
}

struct Followed {
    remote: Remote<Stamp>,
    events: u64,
    gaps: u64,
    lapped: u64,
    skipped: u64,
    expected_seq: Option<u64>,
    standing: Standing,
}

impl Followed {
    fn new(remote: Remote<Stamp>) -> Self {
        Self {
            remote,
            events: 0,
            gaps: 0,
            lapped: 0,
            skipped: 0,
            expected_seq: None,
            standing: Standing::Open,
        }
    }

    fn open(&self) -> bool {
        self.standing == Standing::Open
    }

    fn step(&mut self) -> Step {
        let seq = match self.remote.next() {
            Next::Event(event) => event.meta.seq,
            Next::Idle => return Step::Other,
            Next::Gap { .. } => {
                self.gaps += 1;
                return Step::Other;
            }
            Next::Lapped { .. } => {
                self.lapped += 1;
                self.expected_seq = None;
                return Step::Other;
            }
            Next::Ended(_) | Next::Gone => {
                self.standing = Standing::Finished;
                return Step::Other;
            }
        };
        self.count(seq);
        Step::Event
    }

    fn count(&mut self, seq: u64) {
        self.events += 1;
        if let Some(expected) = self.expected_seq {
            self.skipped += seq.saturating_sub(expected);
        }
        self.expected_seq = Some(seq + 1);
    }
}

struct Tally {
    fewest: u64,
    most: u64,
    lapped: u64,
    lapped_readers: usize,
    gaps: u64,
    skipped: u64,
}

impl Tally {
    fn of(followed: &[Followed]) -> Self {
        Self {
            fewest: followed.iter().map(|one| one.events).min().unwrap_or(0),
            most: followed.iter().map(|one| one.events).max().unwrap_or(0),
            lapped: followed.iter().map(|one| one.lapped).sum(),
            lapped_readers: followed.iter().filter(|one| one.lapped > 0).count(),
            gaps: followed.iter().map(|one| one.gaps).sum(),
            skipped: followed.iter().map(|one| one.skipped).sum(),
        }
    }

    fn print(&self, fleet: &Fleet) {
        let Self {
            fewest,
            most,
            lapped,
            lapped_readers,
            gaps,
            skipped,
        } = self;
        println!(
            "many readers={} threads={} events_min={fewest} events_max={most} lapped={lapped} lapped_readers={lapped_readers} gaps={gaps} skipped_seqs={skipped}",
            fleet.readers, fleet.threads
        );
    }
}
