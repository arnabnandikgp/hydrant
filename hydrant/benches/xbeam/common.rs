//! What every contender shares: the clock, the message header, the reader's tally and the histogram.

use std::{thread, time::Duration};

/// Bytes at the front of every message: the send time, the sequence and the flags.
pub const HEADER: usize = 24;
/// The message was sent after the warm-up, so its latency is recorded.
pub const MEASURE: u64 = 1;
/// The last message of a run: the reader stops at it.
pub const STOP: u64 = 2;

/// `CLOCK_MONOTONIC` in nanoseconds: one clock for every thread and every process of the machine.
pub fn now_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `ts` is a live timespec the call writes
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec as u64 * 1_000_000_000 + ts.tv_nsec as u64
}

#[derive(Clone, Copy, Debug)]
pub struct Header {
    pub sent: u64,
    pub seq: u64,
    pub flags: u64,
}

impl Header {
    pub fn write(self, buf: &mut [u8]) {
        buf[0..8].copy_from_slice(&self.sent.to_le_bytes());
        buf[8..16].copy_from_slice(&self.seq.to_le_bytes());
        buf[16..24].copy_from_slice(&self.flags.to_le_bytes());
    }

    pub fn read(buf: &[u8]) -> Self {
        let word = |at: usize| u64::from_le_bytes(buf[at..at + 8].try_into().unwrap());
        Self {
            sent: word(0),
            seq: word(8),
            flags: word(16),
        }
    }
}

/// Reads every byte of the message, as any consumer that uses it does.
pub fn checksum(bytes: &[u8]) -> u64 {
    let (words, rest) = bytes.as_chunks::<8>();
    let mut sum = 0u64;
    for word in words {
        sum = sum.wrapping_add(u64::from_le_bytes(*word));
    }
    for byte in rest {
        sum = sum.wrapping_add(u64::from(*byte));
    }
    sum
}

/// A reader that stops reading for `pause` once it reads a message sent `after` the first measured one: the slow consumer.
#[derive(Clone, Copy, Debug)]
pub struct Stall {
    pub after: Duration,
    pub pause: Duration,
}

/// What one reader saw.
pub struct Tally {
    pub lat: Hist,
    pub received: u64,
    pub missed: u64,
    pub lapped: u64,
    pub sum: u64,
    next_seq: u64,
    stall: Option<Stall>,
    first_measured: Option<u64>,
}

impl Tally {
    pub fn new(stall: Option<Stall>) -> Self {
        Self {
            lat: Hist::new(),
            received: 0,
            missed: 0,
            lapped: 0,
            sum: 0,
            next_seq: 0,
            stall,
            first_measured: None,
        }
    }

    /// Counts a message whose bytes were all read at `done`, and says whether it was the last.
    pub fn on_message(&mut self, header: Header, done: u64) -> bool {
        if header.flags & STOP != 0 {
            return true;
        }
        if header.seq > self.next_seq {
            self.missed += header.seq - self.next_seq;
        }
        self.next_seq = header.seq + 1;
        self.received += 1;
        if header.flags & MEASURE == 0 {
            return false;
        }
        self.lat.add(done.saturating_sub(header.sent));
        let first = *self.first_measured.get_or_insert(header.sent);
        if let Some(stall) = self.stall
            && header.sent >= first + stall.after.as_nanos() as u64
        {
            self.stall = None;
            thread::sleep(stall.pause);
        }
        false
    }

    /// One line a reader process prints and the parent parses.
    pub fn encode(&self) -> String {
        format!(
            "RESULT {} {} {} {} {}",
            self.received,
            self.missed,
            self.lapped,
            self.sum,
            self.lat.encode()
        )
    }

    pub fn decode(line: &str) -> Option<Self> {
        let words: Vec<&str> = line.strip_prefix("RESULT ")?.split(' ').collect();
        let number = |at: usize| words.get(at)?.parse::<u64>().ok();
        let (received, missed, lapped, sum) = (number(0)?, number(1)?, number(2)?, number(3)?);
        let lat = Hist::decode(words.get(4).copied().unwrap_or(""))?;
        Some(Self {
            lat,
            received,
            missed,
            lapped,
            sum,
            next_seq: 0,
            stall: None,
            first_measured: None,
        })
    }
}

const LINEAR: usize = 128;
const SUB_BITS: u32 = 6;
const SUB: usize = 1 << SUB_BITS;
const BUCKETS: usize = LINEAR + (64 - 7) * SUB;

/// A log-linear histogram of nanoseconds: exact below 128 ns, within 1.6 % above.
#[derive(Clone)]
pub struct Hist {
    counts: Vec<u64>,
    pub count: u64,
    pub sum: u64,
    pub max: u64,
}

impl Hist {
    pub fn new() -> Self {
        Self {
            counts: vec![0; BUCKETS],
            count: 0,
            sum: 0,
            max: 0,
        }
    }

    fn index(value: u64) -> usize {
        if value < LINEAR as u64 {
            return value as usize;
        }
        let exponent = 63 - value.leading_zeros();
        let mantissa = ((value >> (exponent - SUB_BITS)) as usize) & (SUB - 1);
        LINEAR + (exponent as usize - 7) * SUB + mantissa
    }

    fn value(index: usize) -> u64 {
        if index < LINEAR {
            return index as u64;
        }
        let exponent = ((index - LINEAR) / SUB + 7) as u32;
        let mantissa = ((index - LINEAR) % SUB) as u64;
        let low = (SUB as u64 + mantissa) << (exponent - SUB_BITS);
        low + (1 << (exponent - SUB_BITS)) / 2
    }

    pub fn add(&mut self, value: u64) {
        self.counts[Self::index(value)] += 1;
        self.count += 1;
        self.sum += value;
        self.max = self.max.max(value);
    }

    pub fn merge(&mut self, other: &Self) {
        for (mine, theirs) in self.counts.iter_mut().zip(&other.counts) {
            *mine += theirs;
        }
        self.count += other.count;
        self.sum += other.sum;
        self.max = self.max.max(other.max);
    }

    pub fn quantile(&self, q: f64) -> u64 {
        if self.count == 0 {
            return 0;
        }
        let target = ((q * self.count as f64).ceil() as u64).max(1);
        let mut seen = 0;
        for (index, count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= target {
                return Self::value(index).min(self.max);
            }
        }
        self.max
    }

    pub fn mean(&self) -> f64 {
        if self.count == 0 {
            return 0.0;
        }
        self.sum as f64 / self.count as f64
    }

    fn encode(&self) -> String {
        let buckets: Vec<String> = self
            .counts
            .iter()
            .enumerate()
            .filter(|(_, count)| **count > 0)
            .map(|(index, count)| format!("{index}:{count}"))
            .collect();
        format!(
            "{},{},{};{}",
            self.count,
            self.sum,
            self.max,
            buckets.join(",")
        )
    }

    fn decode(text: &str) -> Option<Self> {
        let (totals, buckets) = text.split_once(';')?;
        let mut totals = totals.split(',').map(|word| word.parse::<u64>().ok());
        let mut hist = Self::new();
        hist.count = totals.next()??;
        hist.sum = totals.next()??;
        hist.max = totals.next()??;
        for bucket in buckets.split(',').filter(|word| !word.is_empty()) {
            let (index, count) = bucket.split_once(':')?;
            hist.counts[index.parse::<usize>().ok()?] = count.parse().ok()?;
        }
        Some(hist)
    }

    /// `{"p50":..,"p99":..,"p999":..,"max":..,"mean":..,"n":..}`
    pub fn json(&self) -> String {
        format!(
            "{{\"p50\":{},\"p99\":{},\"p999\":{},\"max\":{},\"mean\":{:.1},\"n\":{}}}",
            self.quantile(0.5),
            self.quantile(0.99),
            self.quantile(0.999),
            self.max,
            self.mean(),
            self.count
        )
    }
}

/// How a reader waits when nothing is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum Mode {
    /// Polls without pause: lowest latency, one core per reader.
    Spin,
    /// Sleeps in the kernel until the producer wakes it.
    Block,
}

impl Mode {
    pub fn name(self) -> &'static str {
        match self {
            Self::Spin => "spin",
            Self::Block => "block",
        }
    }
}

/// The producer's side of a contender.
pub trait Sink {
    /// Publishes one message to every reader. `lossless` waits out a full queue; otherwise a reader whose queue is full misses the message. Returns how many readers missed it.
    fn publish(&mut self, msg: &[u8], lossless: bool) -> u64;
    /// How many messages each reader missed at publish time.
    fn drops(&self) -> Vec<u64>;
    /// The bytes of memory the messages cycle through: the run warms up until it has written them over once and a half, so that no measured message lands on a page touched for the first time.
    fn footprint(&self) -> usize;
    /// Sends the stop message with sequence `seq`, waits for every reader and returns what each saw.
    fn finish(self: Box<Self>, msg: &[u8]) -> Vec<Tally>;
}

/// A scratch directory for shared files: under `/dev/shm` on Linux, removed when dropped.
pub struct ShmDir(pub std::path::PathBuf);

impl ShmDir {
    pub fn new(tag: &str) -> Self {
        let base = match std::env::var_os("XBEAM_SHM") {
            Some(base) => std::path::PathBuf::from(base),
            None if cfg!(target_os = "linux") => "/dev/shm".into(),
            None => std::env::temp_dir(),
        };
        let dir = base.join(format!("xbeam-{}-{tag}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for ShmDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Lets the calling thread run on any of `cpus`, so that the threads a contender starts while it is built (bus's unparker, hydrant's ringer that wakes sleeping followers) inherit the readers' CPUs and not the producer's one, as in hydrant's daemon, which opens its journal before it pins the pump.
#[cfg(target_os = "linux")]
pub fn allow_cpus(cpus: &[usize]) {
    // SAFETY: an all-zero cpu_set_t is the empty set
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    for &cpu in cpus {
        // SAFETY: the bench's CPU indices are far below CPU_SETSIZE
        unsafe { libc::CPU_SET(cpu, &mut set) };
    }
    // SAFETY: `set` is a live cpu_set_t of the size passed, and pid 0 names the calling thread
    if unsafe { libc::sched_setaffinity(0, size_of::<libc::cpu_set_t>(), &set) } != 0 {
        eprintln!("warning: cannot set the cpus {cpus:?}");
    }
}

#[cfg(not(target_os = "linux"))]
pub fn allow_cpus(_cpus: &[usize]) {}
