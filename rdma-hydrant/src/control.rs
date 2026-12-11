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

/// What an exporter counted, as `Counters::snapshot` reads it. A later version may count more, so it is built only here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Snapshot {
    pub readers: u64,
    pub events: u64,
    pub bytes: u64,
    pub lapped: u64,
    pub dropped: u64,
    /// Seats taken by readers that started from a slot, out of those the exporter allows.
    pub seats: u64,
    /// Seated readers being replaced right now: a seek's new connection is shaking hands, or is up while the old one is not yet closed.
    pub replacing: u64,
    /// Staging buffers pinned for readers that started from a slot: one a seat, and two while its reader seeks.
    pub stagings: u64,
    /// The bytes those staging buffers pin.
    pub staging_bytes: u64,
    /// Readers refused as busy since the exporter started, because every seat was taken.
    pub busy: u64,
    /// Callers refused since the exporter started because another connection was already replacing the reader whose token they showed. Each is one token shown twice: by its reader and by someone else, in either order.
    pub contested: u64,
}

/// The part of a snapshot the door keeps: the seats of the readers that started from a slot.
#[cfg(target_os = "linux")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Seating {
    pub(crate) seats: u64,
    pub(crate) replacing: u64,
    pub(crate) stagings: u64,
    pub(crate) staging_bytes: u64,
    pub(crate) busy: u64,
    pub(crate) contested: u64,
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
    seats: AtomicU64,
    replacing: AtomicU64,
    stagings: AtomicU64,
    staging_bytes: AtomicU64,
    busy: AtomicU64,
    contested: AtomicU64,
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
            seats: counts.seats.load(Relaxed),
            replacing: counts.replacing.load(Relaxed),
            stagings: counts.stagings.load(Relaxed),
            staging_bytes: counts.staging_bytes.load(Relaxed),
            busy: counts.busy.load(Relaxed),
            contested: counts.contested.load(Relaxed),
        }
    }

    /// Publishes what the serving thread counts; the seats are the door's to publish.
    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    pub(crate) fn publish(&self, snapshot: Snapshot) {
        let counts = &self.0;
        counts.readers.store(snapshot.readers, Relaxed);
        counts.events.store(snapshot.events, Relaxed);
        counts.bytes.store(snapshot.bytes, Relaxed);
        counts.lapped.store(snapshot.lapped, Relaxed);
        counts.dropped.store(snapshot.dropped, Relaxed);
    }

    /// Publishes the seats, from the door thread.
    #[cfg(target_os = "linux")]
    pub(crate) fn seat(&self, seating: Seating) {
        let counts = &self.0;
        counts.seats.store(seating.seats, Relaxed);
        counts.replacing.store(seating.replacing, Relaxed);
        counts.stagings.store(seating.stagings, Relaxed);
        counts.staging_bytes.store(seating.staging_bytes, Relaxed);
        counts.busy.store(seating.busy, Relaxed);
        counts.contested.store(seating.contested, Relaxed);
    }
}
