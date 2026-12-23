//! Timing of the hop from a publish to the journal, for measurement builds only: the feature `hop-timing` compiles it in, and nothing of it exists without the feature.
//!
//! Each point reads the monotonic clock and records the time since the publish stamp of the update at hand, and the time since the point before it. The pump's thread holds the histograms and writes them to standard error when the pump closes; a lane writes its own when it is dropped. The points assume one publishing lane: with several, updates are matched to their stamps in the order their last cells were read, which is the order they are committed in only on one lane.

use std::{cell::RefCell, collections::VecDeque};

const SUB_BITS: u32 = 5;
const SUBS: usize = 1 << SUB_BITS;
const BUCKETS: usize = (u64::BITS - SUB_BITS + 1) as usize * SUBS;

/// A histogram of nanoseconds, with 32 buckets for each power of two.
pub struct Hist {
    counts: Vec<u64>,
    count: u64,
    sum: u64,
}

impl Default for Hist {
    fn default() -> Self {
        Self {
            counts: vec![0; BUCKETS],
            count: 0,
            sum: 0,
        }
    }
}

impl Hist {
    /// Counts one sample.
    #[inline]
    pub fn record(&mut self, ns: u64) {
        let bucket = if ns < SUBS as u64 {
            ns as usize
        } else {
            let shift = ns.ilog2() - SUB_BITS;
            (shift as usize + 1) * SUBS + ((ns >> shift) as usize & (SUBS - 1))
        };
        self.counts[bucket] += 1;
        self.count += 1;
        self.sum += ns;
    }

    fn at(&self, per_ten_thousand: u64) -> u64 {
        let rank = (self.count * per_ten_thousand).div_ceil(10_000).max(1);
        let mut seen = 0;
        for (bucket, count) in self.counts.iter().enumerate() {
            seen += count;
            if seen >= rank {
                if bucket < SUBS {
                    return bucket as u64;
                }
                let shift = bucket / SUBS - 1;
                return ((SUBS + bucket % SUBS) as u64) << shift;
            }
        }
        0
    }

    /// One line: the count, the mean and the percentiles, in nanoseconds.
    pub fn line(&self, label: &str) -> String {
        if self.count == 0 {
            return format!("hop {label}: n=0");
        }
        format!(
            "hop {label}: n={} mean={} p10={} p50={} p90={} p99={} p99.9={}",
            self.count,
            self.sum / self.count,
            self.at(1_000),
            self.at(5_000),
            self.at(9_000),
            self.at(9_900),
            self.at(9_990)
        )
    }
}

/// The monotonic clock, in nanoseconds: the clock of the publish stamp.
#[inline]
pub fn now() -> u64 {
    #[cfg(target_os = "linux")]
    {
        let mut now = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: `now` is a valid, writable timespec and the clock exists on Linux
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut now) };
        now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64
    }
    #[cfg(not(target_os = "linux"))]
    {
        0
    }
}

#[derive(Default)]
struct Pending {
    stamp: u64,
    cells: u32,
    woken: bool,
    last: u64,
}

#[derive(Default)]
struct State {
    seen_first: Hist,
    seen_last: Hist,
    seen_last_woken: Hist,
    seen_last_spinning: Hist,
    assembled: Hist,
    committed: Hist,
    published: Hist,
    d_cells: Hist,
    d_assemble: Hist,
    d_commit: Hist,
    d_publish: Hist,
    single_published: Hist,
    multi_published: Hist,
    idle_period: Hist,
    recv: u64,
    current: Pending,
    assembled_at: VecDeque<Pending>,
    unpublished: Vec<Pending>,
    woken: bool,
    parks: u64,
    head_stores: u64,
    stores_before_commit: u64,
    last_store: u64,
    last_idle: u64,
    idle_probe: Option<bool>,
}

thread_local! {
    static STATE: RefCell<State> = RefCell::new(State::default());
}

/// The pump woke from a sleep on the ring with a cell.
pub fn woke() {
    STATE.with_borrow_mut(|state| {
        state.woken = true;
        state.parks += 1;
    });
}

/// A cell was received at `at`, with this stamp, index and count.
#[inline]
pub fn received(at: u64, stamp: u64, index: u32, count: u32) {
    STATE.with_borrow_mut(|state| {
        state.recv = at;
        let since = at.saturating_sub(stamp);
        if index == 0 {
            state.seen_first.record(since);
            state.current = Pending {
                stamp,
                cells: count,
                woken: state.woken,
                last: at,
            };
        }
        state.woken = false;
        if index + 1 == count {
            state.seen_last.record(since);
            match state.current.woken {
                true => state.seen_last_woken.record(since),
                false => state.seen_last_spinning.record(since),
            }
            if count > 1 {
                state.d_cells.record(at.saturating_sub(state.current.last));
            }
            state.current.last = at;
            state.current.stamp = stamp;
        }
    });
}

/// The cell last received was accepted by the lanes; `last` says it was the last of its update.
#[inline]
pub fn accepted(last: bool) {
    if !last {
        return;
    }
    let at = now();
    STATE.with_borrow_mut(|state| {
        let mut pending = std::mem::take(&mut state.current);
        state.assembled.record(at.saturating_sub(pending.stamp));
        state.d_assemble.record(at.saturating_sub(pending.last));
        pending.last = at;
        state.assembled_at.push_back(pending);
    });
}

/// An event is about to be committed to the journal.
#[inline]
pub fn committing() {
    STATE.with_borrow_mut(|state| state.stores_before_commit = state.head_stores);
}

/// An event was committed to the journal.
#[inline]
pub fn committed() {
    let at = now();
    STATE.with_borrow_mut(|state| {
        let Some(mut pending) = state.assembled_at.pop_front() else {
            return;
        };
        // a head stored inside the commit covers the record: its time was read at the store
        let stored = (state.head_stores != state.stores_before_commit).then_some(state.last_store);
        let at = stored.unwrap_or(at);
        state.committed.record(at.saturating_sub(pending.stamp));
        state.d_commit.record(at.saturating_sub(pending.last));
        pending.last = at;
        match stored {
            Some(_) => state.publish(at, pending),
            None => state.unpublished.push(pending),
        }
    });
}

/// The head of the journal was stored.
#[inline]
pub fn head_stored() {
    STATE.with_borrow_mut(|state| {
        state.head_stores += 1;
        let at = now();
        state.last_store = at;
        for pending in std::mem::take(&mut state.unpublished) {
            state.publish(at, pending);
        }
    });
}

impl State {
    fn publish(&mut self, at: u64, pending: Pending) {
        let since = at.saturating_sub(pending.stamp);
        self.published.record(since);
        self.d_publish.record(at.saturating_sub(pending.last));
        match pending.cells {
            1 => self.single_published.record(since),
            _ => self.multi_published.record(since),
        }
    }
}

/// The pump found the ring empty. With `HOP_IDLE=1` in the environment the time between two such findings in a row is recorded, which costs a clock read in each.
#[inline]
pub fn idle_poll(spinning: bool) {
    STATE.with_borrow_mut(|state| {
        let probe = *state
            .idle_probe
            .get_or_insert_with(|| std::env::var_os("HOP_IDLE").is_some());
        if !probe {
            return;
        }
        let at = now();
        if spinning && state.last_idle != 0 {
            state.idle_period.record(at.saturating_sub(state.last_idle));
        }
        state.last_idle = if spinning { at } else { 0 };
    });
}

/// A cell was received, so the next empty poll does not follow an empty one.
#[inline]
pub fn busy() {
    STATE.with_borrow_mut(|state| state.last_idle = 0);
}

/// Writes the histograms of this thread to standard error.
pub fn dump() {
    STATE.with_borrow(|state| {
        eprintln!(
            "hop parks={} head_stores={}",
            state.parks, state.head_stores
        );
        for (label, hist) in [
            ("stamp->first cell seen", &state.seen_first),
            ("stamp->last cell seen", &state.seen_last),
            ("stamp->last cell seen, pump woken", &state.seen_last_woken),
            (
                "stamp->last cell seen, pump awake",
                &state.seen_last_spinning,
            ),
            ("stamp->assembled", &state.assembled),
            ("stamp->committed", &state.committed),
            ("stamp->head stored", &state.published),
            ("stamp->head stored, one cell", &state.single_published),
            ("stamp->head stored, several cells", &state.multi_published),
            ("delta first->last cell (several cells)", &state.d_cells),
            ("delta last cell seen->assembled", &state.d_assemble),
            ("delta assembled->committed", &state.d_commit),
            ("delta committed->head stored", &state.d_publish),
            ("idle poll period", &state.idle_period),
        ] {
            eprintln!("{}", hist.line(label));
        }
    });
}
