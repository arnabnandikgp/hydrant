mod schema;
mod subscriber;

pub use subscriber::Subscriber;
use {
    crate::{
        journal::{
            Cause, ConfigError, Cursor, JournalConfig, KindRef, Plain, Port, Read, Schema, Watched,
            open,
        },
        pump::{Pump, PumpReport, Source},
        ring::{
            ConnectError, Envelope, Lane, PublishError, PublishedStream, RingDirs, RingPlan, live,
        },
        shutdown::{ShutdownSignal, Trigger},
    },
    agave_event_system::{
        publisher::PublishError as SendError,
        wincode::{SchemaRead, SchemaWrite, config::DefaultConfig},
    },
    std::{
        error::Error,
        fmt, io,
        path::Path,
        sync::Arc,
        task::{Context, Wake, Waker},
        thread::{self, JoinHandle, Thread},
    },
};

const NO_PORTS: usize = 0;

/// The header of one stream of events: a small `Copy` value published with a payload of bytes.
///
/// The header crosses processes as its wincode encoding, which must have a fixed size that leaves room for data in a `CELL_BYTES` cell.
pub trait Event:
    Copy
    + PartialEq
    + Send
    + Sync
    + 'static
    + SchemaWrite<DefaultConfig, Src = Self>
    + for<'de> SchemaRead<'de, DefaultConfig, Dst = Self>
{
    /// The name of the stream in the events directory. The publisher creates the stream under it and the reader attaches to it and to no other. A name the event system does not accept does not compile.
    const STREAM: &'static str;
    /// The longest payload, in bytes, that one event is published with. A longer one, counted in whole cells, is refused by [`Publisher::publish`], and the journal a [`Receiver`] or a [`Pumped`] opens is sized for it.
    const MAX_PAYLOAD: usize;
    /// The ring is sized from this plan when the publisher creates it; override it for more publishing threads or a higher rate.
    const RING: RingPlan = RingPlan::DEFAULT;
    /// A follower attaches only to a journal shared under the same tag; change it with the header's layout.
    const SCHEMA: u64 = schema::of(Self::STREAM);

    /// The place of the event in replay order, which a reader names to resume after a gap: a slot or a sequence number, for example. It need neither be unique nor increase from one event to the next.
    ///
    /// Events are replayed in the order of the running maximum of their positions.
    fn position(&self) -> u64;
}

impl<E: Event + Plain> Schema for E {
    const SCHEMA: u64 = <E as Event>::SCHEMA;
}

/// Why a [`Publisher`], a [`Receiver`] or a [`Pumped`] could not start.
///
/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum StartError {
    /// The events directory could not be opened or the stream could not be created in it.
    Stream(PublishError),
    /// The stream gave out no lane: it has one for each publishing thread of its [`RingPlan`] and all are taken.
    NoFreeLane,
    /// The journal could not be opened or shared, or it has no place for the largest update of the event.
    Journal(ConfigError),
    /// The reader could not attach to the ring: another reader of the stream is running, the stream has another schema, or the reader lock could not be taken. A stream that is not published yet is not an error.
    Ring(ConnectError),
    /// The pump thread could not be spawned.
    Pump(io::Error),
}

impl fmt::Display for StartError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stream(error) => error.fmt(out),
            Self::NoFreeLane => out.write_str("every lane of the plan is taken"),
            Self::Journal(error) => error.fmt(out),
            Self::Ring(error) => error.fmt(out),
            Self::Pump(error) => write!(out, "cannot start the pump: {error}"),
        }
    }
}

impl Error for StartError {}

/// A pump source that reads the ring of `E` under the events directory `events`: what [`Receiver`] and [`Pumped`] pump, for a caller that builds its own [`Pump`].
///
/// The stream need not be published yet. The source waits for it, and attaches again when the publisher restarts and creates the stream anew.
///
/// # Errors
///
/// [`StartError::Ring`] when the stream is published and cannot be attached to. One reader at a time holds a stream, across processes.
pub fn source<E: Event>(events: &Path) -> Result<impl Source<Meta = E>, StartError> {
    live::<Envelope<E>>(RingDirs::from(events)).map_err(StartError::Ring)
}

/// One publishing thread's end of a stream: a lane of the ring that only this value writes.
///
/// It is `Send` and not `Clone`. A second thread publishes through a lane of its own, from [`lane`](Self::lane).
pub struct Publisher<E: Event> {
    lane: Lane<Envelope<E>>,
    stream: Arc<PublishedStream<Envelope<E>>>,
}

impl<E: Event> Publisher<E> {
    /// Creates the stream of `E` under the events directory `events`, sizes its ring from [`Event::RING`] and takes its first lane.
    ///
    /// Off Linux there is no ring, and this still returns `Ok`: the publisher it returns discards every publish, and no reader finds the stream. [`ring::SUPPORTED`](crate::ring::SUPPORTED) says which it is.
    ///
    /// # Errors
    ///
    /// [`StartError::Stream`] when the directory cannot be opened or the stream cannot be created, and [`StartError::NoFreeLane`] when the stream gives out no lane.
    pub fn create(events: &Path) -> Result<Self, StartError> {
        Self::planned(events, E::RING)
    }

    fn planned(events: &Path, plan: RingPlan) -> Result<Self, StartError> {
        let stream = PublishedStream::create(events, plan).map_err(StartError::Stream)?;
        Self::on(Arc::new(stream)).ok_or(StartError::NoFreeLane)
    }

    /// Another lane of the same stream, for another thread, or `None` once the stream has given out one lane for each of the plan's `publishing_threads`. The reader merges the lanes by the time each event was published.
    ///
    /// Off Linux, where every lane discards, it is never `None`.
    pub fn lane(&self) -> Option<Self> {
        Self::on(Arc::clone(&self.stream))
    }

    /// Copies the header and the payload into the ring and returns. It never waits for a reader.
    ///
    /// A payload longer than one cell is cut into several, sent as one batch.
    ///
    /// Off Linux the event is discarded and the answer is `Ok`, unless the payload is too long: see [`ring::SUPPORTED`](crate::ring::SUPPORTED).
    ///
    /// # Errors
    ///
    /// `FailedToSend` when the ring has no room, because the reader is further behind than the plan allowed for, and `Serialization` when the payload is longer than [`Event::MAX_PAYLOAD`] counted in whole cells. The event is dropped either way, and the reader reports the loss in a [`Received::Gap`] ahead of the lane's next event.
    pub fn publish(&mut self, header: &E, payload: &[u8]) -> Result<(), SendError> {
        self.lane.publish(header, payload)
    }

    fn on(stream: Arc<PublishedStream<Envelope<E>>>) -> Option<Self> {
        Some(Self {
            lane: stream.try_lane()?,
            stream,
        })
    }
}

/// What [`Receiver::next`] and [`Subscriber::next`] return.
#[derive(Debug)]
pub enum Received<'r, E> {
    /// One event, in the order the pump wrote it.
    Event {
        /// The header as it was published.
        header: E,
        /// The payload as it was published, borrowed from the journal or from the reader's buffer until the next call.
        payload: &'r [u8],
    },
    /// Events were lost before they reached the journal, or, with the cause `Abandoned`, inside it or between it and this reader: a [`Subscriber`] answers so for an event whose payload it could not copy. `cause` says how and, when the publisher counted them, how many.
    Gap {
        /// Why the events were lost.
        cause: Cause,
        /// The position a replay goes on from: one past the highest position the journal had seen at the gap, or one past the bound the publisher gave for the loss when that is higher. A new generation of the publisher starts there.
        resume: u64,
    },
    /// The reader fell behind what the journal retains: records it had not read were evicted, and it goes on at the oldest record kept.
    Lapped {
        /// The lowest position from which the journal still held every event when the reader was lapped, `None` before it holds any, and [`NO_COMPLETE_REPLAY`](crate::journal::NO_COMPLETE_REPLAY) when no replay is complete.
        resume: Option<u64>,
    },
    /// Nothing is ready. Call again to poll, or `park` to give the core up.
    Idle,
    /// The stream is over: the pump stopped, or for a [`Subscriber`] the process that served the journal closed it or exited. Every later call returns it again.
    Ended,
}

/// A pump thread that reads the ring of an event into a journal, stopped when the value drops.
pub struct Pumped {
    stop: Trigger,
    pump: Option<JoinHandle<PumpReport>>,
}

impl Pumped {
    /// Opens a journal private to this process with `ports` reading ports and starts a pump, on a thread named `hydrant-pump` that is not pinned, which reads the ring of `E` under `events` into it.
    ///
    /// The journal has the default budget of 1 GiB and is sized for [`Event::MAX_PAYLOAD`]. Each port reads every record, from the first.
    ///
    /// # Errors
    ///
    /// [`StartError::Journal`] for a journal that cannot be opened with that many ports, [`StartError::Ring`] when the stream is published and cannot be attached to, and [`StartError::Pump`] when the thread cannot be spawned.
    pub fn open<E: Event>(events: &Path, ports: usize) -> Result<(Self, Vec<Port<E>>), StartError> {
        let config = JournalConfig {
            ports,
            largest_update: E::MAX_PAYLOAD,
            ..JournalConfig::default()
        };
        Self::start(events, config)
    }

    /// As [`open`](Self::open), with a journal shared in the directory `share` under [`Event::SCHEMA`] and no port: its readers are the [`Subscriber`]s other processes attach to that directory.
    ///
    /// # Errors
    ///
    /// As `open`. Off Linux a journal cannot be shared and the error is [`StartError::Journal`] holding `ConfigError::Share`.
    pub fn shared<E: Event>(events: &Path, share: &Path) -> Result<Self, StartError> {
        let config = JournalConfig {
            ports: NO_PORTS,
            ..E::RING.journal_config::<Envelope<E>>()
        };
        let shared = config
            .shared_at(share, E::SCHEMA)
            .map_err(StartError::Journal)?;
        Self::start::<E>(events, shared).map(|(pumped, _)| pumped)
    }

    fn start<E: Event>(
        events: &Path,
        config: JournalConfig,
    ) -> Result<(Self, Vec<Port<E>>), StartError> {
        let journal = open::<E>(config).map_err(StartError::Journal)?;
        let source = source::<E>(events)?;
        let (shutdown, stop) = ShutdownSignal::manual();
        let pump = Pump::new(source, journal.writer, shutdown)
            .map_err(StartError::Journal)?
            .spawn(None)
            .map_err(StartError::Pump)?;
        let pumped = Self {
            stop,
            pump: Some(pump),
        };
        Ok((pumped, journal.ports))
    }

    /// Stops the pump when `signal` is requested, or at once if it already was.
    pub fn stop_on(&self, signal: &ShutdownSignal) {
        let stop = self.stop.clone();
        signal.on_request(move || stop.request());
    }

    /// Stops the pump, waits for its thread and returns what it pumped, or `None` if the thread panicked. The pump writes what it holds and closes the journal before it returns, so every port reads on to `Ended`.
    pub fn stop(mut self) -> Option<PumpReport> {
        self.halt()
    }

    fn halt(&mut self) -> Option<PumpReport> {
        self.stop.request();
        self.pump.take()?.join().ok()
    }
}

impl Drop for Pumped {
    fn drop(&mut self) {
        self.halt();
    }
}

/// Receives the events of a stream in one process: a pump, a private journal and its one port.
///
/// It holds the stream's reader lock, so one receiver, or one [`Pumped`], reads a stream at a time, whatever the process. The events it does not read in time stay in its journal up to the budget, and past that it is lapped.
pub struct Receiver<E: Event> {
    _pumped: Pumped,
    port: Port<E>,
    cursor: Cursor,
}

impl<E: Event> Receiver<E> {
    /// Starts the pump and reads from the first event the pump writes. A stream that is not published yet is waited for, and off Linux, where none ever is, the receiver stays idle.
    ///
    /// # Errors
    ///
    /// As [`Pumped::open`].
    pub fn open(events: &Path) -> Result<Self, StartError> {
        let (pumped, mut ports) = Pumped::open(events, 1)?;
        let port = ports.remove(0);
        Ok(Self {
            _pumped: pumped,
            cursor: port.start(),
            port,
        })
    }

    /// The next event, gap or other answer. It never blocks.
    #[expect(clippy::should_implement_trait, reason = "next borrows the receiver")]
    pub fn next(&mut self) -> Received<'_, E> {
        match self.port.read(&mut self.cursor) {
            Read::Record(record) => match record.kind() {
                KindRef::Event(event) => Received::Event {
                    header: *event.meta,
                    payload: event.payload.bytes(),
                },
                KindRef::Gap { cause, resume } => Received::Gap { cause, resume },
            },
            Read::Lapped { resume } => Received::Lapped { resume },
            Read::Idle => Received::Idle,
            Read::Ended(_) => Received::Ended,
        }
    }

    /// Blocks the calling thread until the pump writes a record past the one read last or closes the journal, and returns at once when one is already there. It may also return with nothing to read, so call `next` again and park again on `Idle`.
    pub fn park(&mut self) {
        let waker = Waker::from(Arc::new(Unparker(thread::current())));
        if self.port.watch(&Context::from_waker(&waker), self.cursor) == Watched::Parked {
            thread::park();
        }
    }
}

struct Unparker(Thread);

impl Wake for Unparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::ring::toy::{Note, ScratchDir},
        std::time::Duration,
    };

    const PLAN: RingPlan = RingPlan {
        publishing_threads: 2,
        peak_cells_per_second: 1_000,
        worst_reader_stall: Duration::from_millis(100),
    };

    #[test]
    fn a_lane_of_a_publisher_moves_between_threads() {
        fn assert_send<T: Send>(_: &T) {}
        let scratch = ScratchDir::new("event-send");
        let publisher = Publisher::<Note>::planned(&scratch.path, PLAN).unwrap();
        assert_send(&publisher.lane().unwrap());
    }

    #[test]
    fn a_receiver_of_an_unpublished_stream_is_idle_until_its_pump_stops_and_then_ended() {
        let scratch = ScratchDir::new("event-unpublished");
        let mut receiver = Receiver::<Note>::open(&scratch.path).unwrap();
        assert!(matches!(receiver.next(), Received::Idle));
        receiver._pumped.stop.request();
        while matches!(receiver.next(), Received::Idle) {
            thread::yield_now();
        }
        assert!(matches!(receiver.next(), Received::Ended));
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn where_the_ring_is_not_supported_every_lane_is_given_and_every_publish_is_ok_and_discarded() {
        const { assert!(!crate::ring::SUPPORTED) };
        let scratch = ScratchDir::new("event-unsupported");
        let mut publisher = Publisher::<Note>::planned(&scratch.path, PLAN).unwrap();
        let mut receiver = Receiver::<Note>::open(&scratch.path).unwrap();
        let mut lanes: Vec<_> = (0..2 * PLAN.publishing_threads)
            .map(|_| publisher.lane().expect("a lane past the plan"))
            .collect();

        publisher.publish(&Note { id: 0, lane: 0 }, b"x").unwrap();
        for lane in &mut lanes {
            lane.publish(&Note { id: 1, lane: 1 }, b"x").unwrap();
        }

        for _ in 0..100 {
            assert!(matches!(receiver.next(), Received::Idle));
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[cfg(target_os = "linux")]
    mod linux {
        use {super::*, crate::ring::toy::without_forks, std::time::Instant};

        const DEADLINE: Duration = Duration::from_secs(10);
        const EVENTS: u64 = 20;
        const ATTEMPTS: u64 = 1 << 20;
        const NARROW: RingPlan = RingPlan {
            publishing_threads: 1,
            peak_cells_per_second: 0,
            worst_reader_stall: Duration::ZERO,
        };

        enum Seen {
            Event(Note, Vec<u8>),
            Gap,
            Lapped,
        }

        fn receive_through(receiver: &mut Receiver<Note>, last: u64) -> Vec<Seen> {
            let started = Instant::now();
            let mut seen = Vec::new();
            while started.elapsed() < DEADLINE {
                match receiver.next() {
                    Received::Event { header, payload } => {
                        seen.push(Seen::Event(header, payload.to_vec()));
                        if header.id == last {
                            return seen;
                        }
                    }
                    Received::Gap { .. } => seen.push(Seen::Gap),
                    Received::Lapped { .. } => seen.push(Seen::Lapped),
                    Received::Idle => thread::yield_now(),
                    Received::Ended => break,
                }
            }
            panic!("event {last} was not received");
        }

        fn payload(id: u64) -> Vec<u8> {
            format!("note {id}").into_bytes()
        }

        #[test]
        fn events_published_on_two_lanes_are_received_in_order_with_header_and_payload_intact() {
            let scratch = ScratchDir::new("event-two-lanes");
            without_forks(|| {
                let mut first = Publisher::<Note>::planned(&scratch.path, PLAN).unwrap();
                let mut second = first.lane().unwrap();
                let mut receiver = Receiver::<Note>::open(&scratch.path).unwrap();
                let notes: Vec<_> = (0..EVENTS)
                    .map(|id| Note {
                        id,
                        lane: (id % 2) as u8,
                    })
                    .collect();
                for note in &notes {
                    let lane = match note.lane {
                        0 => &mut first,
                        _ => &mut second,
                    };
                    lane.publish(note, &payload(note.id)).unwrap();
                }

                let received: Vec<_> = receive_through(&mut receiver, EVENTS - 1)
                    .into_iter()
                    .map(|seen| match seen {
                        Seen::Event(note, data) => (note, data),
                        Seen::Gap | Seen::Lapped => panic!("unexpected gap"),
                    })
                    .collect();
                let expected: Vec<_> = notes.iter().map(|note| (*note, payload(note.id))).collect();
                assert_eq!(received, expected);
            });
        }

        #[test]
        fn publishes_the_ring_rejected_are_received_as_a_gap() {
            let scratch = ScratchDir::new("event-gap");
            without_forks(|| {
                let mut publisher = Publisher::<Note>::planned(&scratch.path, NARROW).unwrap();
                let mut receiver = Receiver::<Note>::open(&scratch.path).unwrap();
                let rejected = (0..ATTEMPTS)
                    .map(|id| publisher.publish(&Note { id, lane: 0 }, b"x"))
                    .position(|sent| sent.is_err());
                assert!(rejected.is_some(), "the ring never filled up");
                let last = Note {
                    id: ATTEMPTS,
                    lane: 0,
                };
                while publisher.publish(&last, b"x").is_err() {
                    thread::yield_now();
                }

                let seen = receive_through(&mut receiver, last.id);
                assert!(seen.iter().any(|seen| matches!(seen, Seen::Gap)));
            });
        }

        #[test]
        fn a_publisher_hands_out_one_lane_per_publishing_thread_and_no_more() {
            const { assert!(crate::ring::SUPPORTED) };
            let scratch = ScratchDir::new("event-lanes");
            let first = Publisher::<Note>::planned(&scratch.path, PLAN).unwrap();
            let second = first.lane().unwrap();
            assert!(second.lane().is_none());
        }

        #[test]
        fn a_dropped_receiver_stops_its_pump_and_leaves_the_stream_to_the_next_receiver() {
            let scratch = ScratchDir::new("event-successor");
            without_forks(|| {
                let mut publisher = Publisher::<Note>::planned(&scratch.path, PLAN).unwrap();
                drop(Receiver::<Note>::open(&scratch.path).unwrap());
                let mut successor = Receiver::<Note>::open(&scratch.path).unwrap();
                let note = Note { id: 1, lane: 0 };
                publisher.publish(&note, &payload(note.id)).unwrap();

                let seen = receive_through(&mut successor, note.id);
                assert!(matches!(&seen[..], [Seen::Event(received, _)] if *received == note));
            });
        }

        #[test]
        fn a_parked_receiver_wakes_when_an_event_is_published() {
            let scratch = ScratchDir::new("event-park");
            without_forks(|| {
                let mut publisher = Publisher::<Note>::planned(&scratch.path, PLAN).unwrap();
                let mut receiver = Receiver::<Note>::open(&scratch.path).unwrap();
                let note = Note { id: 3, lane: 0 };
                let publishing = thread::spawn(move || {
                    thread::sleep(DEADLINE / 100);
                    publisher.publish(&note, b"x").unwrap();
                    publisher
                });
                while matches!(receiver.next(), Received::Idle) {
                    receiver.park();
                }
                drop(publishing.join().unwrap());
            });
        }
    }
}
