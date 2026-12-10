use std::sync::{
    Arc,
    atomic::{
        AtomicBool, AtomicU64,
        Ordering::{Relaxed, Release},
    },
};

#[derive(Clone, Debug, Default)]
pub struct Stop(Arc<AtomicBool>);

impl Stop {
    pub fn stop(&self) {
        self.0.store(true, Release);
    }

    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    pub(crate) fn stopped(&self) -> bool {
        self.0.load(Relaxed)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Snapshot {
    pub readers: u64,
    pub events: u64,
    pub bytes: u64,
    pub lapped: u64,
    pub dropped: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Counters(Arc<Counts>);

#[derive(Debug, Default)]
struct Counts {
    readers: AtomicU64,
    events: AtomicU64,
    bytes: AtomicU64,
    lapped: AtomicU64,
    dropped: AtomicU64,
}

impl Counters {
    pub fn snapshot(&self) -> Snapshot {
        let counts = &self.0;
        Snapshot {
            readers: counts.readers.load(Relaxed),
            events: counts.events.load(Relaxed),
            bytes: counts.bytes.load(Relaxed),
            lapped: counts.lapped.load(Relaxed),
            dropped: counts.dropped.load(Relaxed),
        }
    }

    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    pub(crate) fn publish(&self, snapshot: Snapshot) {
        let counts = &self.0;
        counts.readers.store(snapshot.readers, Relaxed);
        counts.events.store(snapshot.events, Relaxed);
        counts.bytes.store(snapshot.bytes, Relaxed);
        counts.lapped.store(snapshot.lapped, Relaxed);
        counts.dropped.store(snapshot.dropped, Relaxed);
    }
}
