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
    const STREAM: &'static str;
    const MAX_PAYLOAD: usize;
    /// The ring is sized from this plan when the publisher creates it; override it for more publishing threads or a higher rate.
    const RING: RingPlan = RingPlan::DEFAULT;
    /// A follower attaches only to a journal shared under the same tag; change it with the header's layout.
    const SCHEMA: u64 = schema::of(Self::STREAM);

    /// Events are replayed in the order of the running maximum of their positions.
    fn position(&self) -> u64;
}

impl<E: Event + Plain> Schema for E {
    const SCHEMA: u64 = <E as Event>::SCHEMA;
}

/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum StartError {
    Stream(PublishError),
    NoFreeLane,
    Journal(ConfigError),
    Ring(ConnectError),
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

pub fn source<E: Event>(events: &Path) -> Result<impl Source<Meta = E>, StartError> {
    live::<Envelope<E>>(RingDirs::from(events)).map_err(StartError::Ring)
}

pub struct Publisher<E: Event> {
    lane: Lane<Envelope<E>>,
    stream: Arc<PublishedStream<Envelope<E>>>,
}

impl<E: Event> Publisher<E> {
    pub fn create(events: &Path) -> Result<Self, StartError> {
        Self::planned(events, E::RING)
    }

    fn planned(events: &Path, plan: RingPlan) -> Result<Self, StartError> {
        let stream = PublishedStream::create(events, plan).map_err(StartError::Stream)?;
        Self::on(Arc::new(stream)).ok_or(StartError::NoFreeLane)
    }

    pub fn lane(&self) -> Option<Self> {
        Self::on(Arc::clone(&self.stream))
    }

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

#[derive(Debug)]
pub enum Received<'r, E> {
    Event { header: E, payload: &'r [u8] },
    Gap { cause: Cause, resume: u64 },
    Lapped { resume: u64 },
    Idle,
    Ended,
}

pub struct Pumped {
    stop: Trigger,
    pump: Option<JoinHandle<PumpReport>>,
}

impl Pumped {
    pub fn open<E: Event>(events: &Path, ports: usize) -> Result<(Self, Vec<Port<E>>), StartError> {
        let config = JournalConfig {
            ports,
            largest_update: E::MAX_PAYLOAD,
            ..JournalConfig::default()
        };
        Self::start(events, config)
    }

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

    pub fn stop_on(&self, signal: &ShutdownSignal) {
        let stop = self.stop.clone();
        signal.on_request(move || stop.request());
    }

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

pub struct Receiver<E: Event> {
    _pumped: Pumped,
    port: Port<E>,
    cursor: Cursor,
}

impl<E: Event> Receiver<E> {
    pub fn open(events: &Path) -> Result<Self, StartError> {
        let (pumped, mut ports) = Pumped::open(events, 1)?;
        let port = ports.remove(0);
        Ok(Self {
            _pumped: pumped,
            cursor: port.start(),
            port,
        })
    }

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
