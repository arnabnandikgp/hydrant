use std::sync::{
    Arc,
    atomic::{
        AtomicBool, AtomicU64,
        Ordering::{Relaxed, Release},
    },
};

/// Stops an [`Exporter`](crate::Exporter) from another thread. It is taken with [`Exporter::stopper`](crate::Exporter::stopper) before the exporter serves, and its clones share its flags.
#[derive(Clone, Debug, Default)]
pub struct Stop(Arc<Flags>);

#[derive(Debug, Default)]
struct Flags {
    stopped: AtomicBool,
    finishing: AtomicBool,
    deaf: AtomicBool,
}

impl Stop {
    /// Asks the exporter to stop, and returns at once. The exporter accepts no more readers, sends every reader the end of the stream and returns from [`Exporter::serve`](crate::Exporter::serve). A second call does nothing more.
    pub fn stop(&self) {
        self.0.stopped.store(true, Release);
    }

    /// Asks the exporter to close its listener, and returns at once. The exporter closes it within about 20 ms, after which the address is free for another exporter and a caller is refused. The readers already admitted, and the handshakes already accepted, are served on until [`stop`](Self::stop) or the end of their journal. A second call does nothing more.
    ///
    /// A process that hands its readers to a successor calls this when it is asked to stop, so the successor can bind the same address while the readers take the last events of this process's journal.
    pub fn stop_listening(&self) {
        self.0.deaf.store(true, Release);
    }

    /// Asks the exporter to stop once its readers took the end of their journal, and returns at once. The exporter closes its listener as [`stop_listening`](Self::stop_listening) does, sends every reader what its journal holds through its end, then that end, and returns from [`Exporter::serve`](crate::Exporter::serve) once every reader took it. A journal that does not end within about a second, or a reader that does not take its end by then, is stopped as [`stop`](Self::stop) stops it. A second call does nothing more.
    ///
    /// The owner of the journal calls this once it closed the journal, so its readers miss nothing it wrote.
    pub fn finish(&self) {
        self.0.deaf.store(true, Release);
        self.0.finishing.store(true, Release);
    }

    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    pub(crate) fn stopped(&self) -> bool {
        self.0.stopped.load(Relaxed)
    }

    #[cfg_attr(not(target_os = "linux"), expect(dead_code))]
    pub(crate) fn finishing(&self) -> bool {
        self.0.finishing.load(Relaxed)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn listening(&self) -> bool {
        !self.0.deaf.load(Relaxed)
    }
}

/// What an exporter counted, as `Counters::snapshot` reads it. A later version may count more, so it is built only here.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Snapshot {
    /// Readers being served right now, at the head and from a slot alike.
    pub readers: u64,
    /// Events staged for readers since the exporter started. An event counts once for all the readers at the head together, and once more for each reader that started from a slot and is sent it. The exporter follows a journal only while it serves a reader from it, so events written while it serves none are not counted.
    pub events: u64,
    /// Bytes posted to the readers' rings since the exporter started, summed over the readers. The framing around each event is counted.
    pub bytes: u64,
    /// Times a reader fell a whole ring behind and was lapped, since the exporter started.
    pub lapped: u64,
    /// Readers the exporter cut since it started: a write to them failed, they stopped acknowledging, or they reported more consumed than they were sent. A reader that closed its own connection is not counted.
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

/// Reads what an [`Exporter`](crate::Exporter) counts. It is taken with [`Exporter::counters`](crate::Exporter::counters) before the exporter serves, and its clones read the same counts.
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
    /// The counts as they stand. Each field is read on its own, so two fields can be from different moments. The serving thread publishes its counts after every turn that changed them, off the path of the events; the seat fields come from the door thread and are at most 20 ms old.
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
