use {
    crate::{
        clock::{NANOS_PER_SECOND, monotonic_ns, spin_until},
        mix::{HUGE_BYTES, Mix},
        stamp::{SCHEMA, Stamp},
    },
    hydrant::{
        journal::{Ended, JournalConfig, Opened, Room, Sealed, SweepStats, Writer, open},
        pin,
    },
    std::{error::Error, path::Path, thread, time::Duration},
};

const OPEN_DRAFTS: usize = 1;
const FILL: u8 = 0xA5;
const ATTACH_GRACE: Duration = Duration::from_secs(5);
const LINGER: Duration = Duration::from_secs(3);
const NANOS_PER_MICRO: u64 = 1_000;
const BYTES_PER_MIB: usize = 1 << 20;

pub fn run(
    dir: &Path,
    rate: u64,
    seconds: u64,
    cpu: usize,
    source_mib: usize,
) -> Result<(), Box<dyn Error>> {
    pin::current_thread(Some(cpu));
    let config = JournalConfig::sized_for(HUGE_BYTES, OPEN_DRAFTS).shared_at(dir, SCHEMA)?;
    let Opened { writer, .. } = open::<Stamp>(config)?;
    thread::sleep(ATTACH_GRACE);
    let mut daemon = Daemon::new(writer, Source::of(source_mib * BYTES_PER_MIB));
    let pacing = daemon.publish(&Schedule::starting_now(rate), rate * seconds);
    daemon.close();
    pacing.print();
    thread::sleep(LINGER);
    Ok(())
}

struct Daemon {
    writer: Writer<Stamp>,
    mix: Mix,
    source: Source,
}

impl Daemon {
    fn new(writer: Writer<Stamp>, source: Source) -> Self {
        Self {
            writer,
            mix: Mix::new(),
            source,
        }
    }

    fn publish(&mut self, schedule: &Schedule, events: u64) -> Pacing {
        let mut pacing = Pacing::default();
        for seq in 0..events {
            let due = schedule.due(seq);
            pacing.note(due, spin_until(due), schedule.period_ns);
            self.publish_one(seq);
        }
        pacing
    }

    fn publish_one(&mut self, seq: u64) {
        let bytes = self.source.take(self.mix.next_len());
        let stamp = Stamp {
            published_ns: monotonic_ns(),
            seq,
        };
        let mut draft = self.writer.draft(Room {
            prefix: 0,
            data: bytes.len(),
            suffix: 0,
        });
        self.writer.write(&mut draft, bytes);
        self.writer.commit(Sealed::new(draft, stamp, seq));
        self.writer.end_sweep(SweepStats::default());
    }

    fn close(self) {
        self.writer.close(Ended::SourceExhausted);
    }
}

struct Source {
    bytes: Vec<u8>,
    at: usize,
}

impl Source {
    fn of(len: usize) -> Self {
        Self {
            bytes: vec![FILL; len.max(HUGE_BYTES)],
            at: 0,
        }
    }

    fn take(&mut self, len: usize) -> &[u8] {
        if self.at + len > self.bytes.len() {
            self.at = 0;
        }
        let start = self.at;
        self.at += len;
        &self.bytes[start..self.at]
    }
}

struct Schedule {
    start_ns: u64,
    rate: u64,
    period_ns: u64,
}

impl Schedule {
    fn starting_now(rate: u64) -> Self {
        Self {
            start_ns: monotonic_ns(),
            rate,
            period_ns: NANOS_PER_SECOND / rate,
        }
    }

    fn due(&self, seq: u64) -> u64 {
        self.start_ns + seq * NANOS_PER_SECOND / self.rate
    }
}

#[derive(Default)]
struct Pacing {
    published: u64,
    late: u64,
    worst_late_ns: u64,
}

impl Pacing {
    fn note(&mut self, due_ns: u64, started_ns: u64, period_ns: u64) {
        let late_ns = started_ns - due_ns;
        self.published += 1;
        self.late += u64::from(late_ns > period_ns);
        self.worst_late_ns = self.worst_late_ns.max(late_ns);
    }

    fn print(&self) {
        println!(
            "daemon published={} late_by_over_one_period={} worst_late={}us",
            self.published,
            self.late,
            self.worst_late_ns / NANOS_PER_MICRO
        );
    }
}
