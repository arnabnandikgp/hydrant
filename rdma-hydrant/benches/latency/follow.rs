use {
    crate::{
        clock::{NANOS_PER_SECOND, monotonic_ns},
        export::connect_when_exported,
        mix::HUGE_BYTES,
        samples::Samples,
        stamp::{SCHEMA, Stamp},
    },
    hydrant::{
        journal::{Copied, Follower, Next, Source},
        pin,
    },
    std::{error::Error, net::SocketAddr, path::Path},
};

const INLINE_LIMIT: usize = 16 * 1024;
const BEHIND_HUGE: usize = 8;
const MAX_RATE: u64 = 50_000;
const TOUCHED: u8 = u8::MAX;

#[derive(clap::Args)]
pub struct Plan {
    /// Seconds to follow after the first event
    seconds: u64,
    /// Seconds after the first event from which samples count as steady
    #[arg(long)]
    steady_after: u64,
    #[arg(long)]
    cpu: usize,
}

pub fn ring(dir: &Path, plan: &Plan) -> Result<(), Box<dyn Error>> {
    pin::current_thread(Some(plan.cpu));
    let follower = Follower::<Stamp>::attach_when_serving(dir, SCHEMA)?;
    Recorder::new(plan).follow(follower).print("ring");
    Ok(())
}

pub fn rdma(addr: SocketAddr, plan: &Plan) -> Result<(), Box<dyn Error>> {
    pin::current_thread(Some(plan.cpu));
    let remote = connect_when_exported(addr)?;
    Recorder::new(plan).follow(remote).print("rdma");
    Ok(())
}

struct Classes {
    inline: Samples,
    clear: Samples,
    huge: Samples,
    since_huge: usize,
}

impl Classes {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            inline: Samples::with_capacity(capacity),
            clear: Samples::with_capacity(capacity),
            huge: Samples::with_capacity(capacity),
            since_huge: BEHIND_HUGE,
        }
    }

    fn record(&mut self, len: usize, latency_ns: u64) {
        match len < INLINE_LIMIT {
            true => self.record_inline(latency_ns),
            false => {
                self.huge.record(latency_ns);
                self.since_huge = 0;
            }
        }
    }

    fn record_inline(&mut self, latency_ns: u64) {
        self.inline.record(latency_ns);
        match self.since_huge < BEHIND_HUGE {
            true => self.since_huge += 1,
            false => self.clear.record(latency_ns),
        }
    }

    fn print(&mut self, label: &str) {
        self.inline.print(&format!("{label} inline"));
        self.clear.print(&format!("{label} inline-clear-of-1MB"));
        self.huge.print(&format!("{label} 1MB"));
    }
}

#[derive(Default)]
struct Losses {
    gaps: u64,
    lapped: u64,
    lapped_copies: u64,
    refused_copies: u64,
    skipped: u64,
}

struct Recorder {
    early: Classes,
    steady: Classes,
    losses: Losses,
    copied: Vec<u8>,
    steady_after_ns: u64,
    deadline_ns: u64,
    first_ns: Option<u64>,
    expected_seq: Option<u64>,
}

impl Recorder {
    fn new(plan: &Plan) -> Self {
        let capacity = (plan.seconds * MAX_RATE) as usize;
        Self {
            early: Classes::with_capacity(capacity),
            steady: Classes::with_capacity(capacity),
            losses: Losses::default(),
            copied: vec![TOUCHED; HUGE_BYTES],
            steady_after_ns: plan.steady_after * NANOS_PER_SECOND,
            deadline_ns: plan.seconds * NANOS_PER_SECOND,
            first_ns: None,
            expected_seq: None,
        }
    }

    fn follow(mut self, mut source: impl Source<Stamp>) -> Self {
        while !self.past_deadline() {
            match source.next() {
                Next::Event(event) => {
                    let (stamp, len) = (*event.meta, event.len);
                    self.take(&mut source, stamp, len);
                }
                Next::Idle => {}
                Next::Gap { .. } => self.losses.gaps += 1,
                Next::Lapped { .. } => self.losses.lapped += 1,
                Next::Ended(_) | Next::Gone => break,
            }
        }
        self
    }

    /// Counts the event once its whole payload is out of the journal or the ring. A source that lends it has copied it out already, as the reader `Remote::connect` returns does before `next` returns, so it is copied here only from one that does not.
    fn take(&mut self, source: &mut impl Source<Stamp>, stamp: Stamp, len: usize) {
        let copied = match source.lend(0..len) {
            Some(_) => Copied::Whole,
            None => source.copy_into(0..len, &mut self.copied),
        };
        match copied {
            Copied::Whole => self.record(monotonic_ns(), stamp, len),
            Copied::Lapped => self.losses.lapped_copies += 1,
            Copied::Refused => self.losses.refused_copies += 1,
        }
    }

    fn record(&mut self, now_ns: u64, stamp: Stamp, len: usize) {
        let first_ns = *self.first_ns.get_or_insert(now_ns);
        let latency_ns = now_ns.saturating_sub(stamp.published_ns);
        match now_ns - first_ns < self.steady_after_ns {
            true => self.early.record(len, latency_ns),
            false => self.steady.record(len, latency_ns),
        }
        self.count_skipped(stamp.seq);
    }

    fn count_skipped(&mut self, seq: u64) {
        if let Some(expected) = self.expected_seq {
            self.losses.skipped += seq.saturating_sub(expected);
        }
        self.expected_seq = Some(seq + 1);
    }

    fn past_deadline(&self) -> bool {
        self.first_ns
            .is_some_and(|first_ns| monotonic_ns() - first_ns >= self.deadline_ns)
    }

    fn print(mut self, transport: &str) {
        self.early.print(&format!("{transport} early"));
        self.steady.print(&format!("{transport} steady"));
        let Losses {
            gaps,
            lapped,
            lapped_copies,
            refused_copies,
            skipped,
        } = self.losses;
        println!(
            "{transport} gaps={gaps} lapped={lapped} lapped_copies={lapped_copies} refused_copies={refused_copies} skipped_seqs={skipped}"
        );
    }
}
