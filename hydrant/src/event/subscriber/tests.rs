use {
    super::*,
    crate::journal::{
        Cause, Ended, Followed, INLINE_RESERVATION_MAX, Incomplete, Lost, Memory, Observer, Op,
        Opened, Parked, SweepStats, Writer, open_tiny, record_bytes,
    },
    agave_event_system::wincode::{SchemaRead, SchemaWrite},
    std::{cell::RefCell, ops::Range, rc::Rc},
};

const SEGMENT: usize = 4096;
const POOL: usize = 8;
const PORTS: usize = 0;
const FLOOD: usize = 2 * POOL * SEGMENT / record_bytes::<Tick>();
const PAYLOAD: usize = 20;
const EVENTS: u64 = 3;
const PRIVATE_SCHEMA: u64 = 0;
// a private journal keeps a payload above the inline reservation on the heap, outside the journal a follower reads
const ON_THE_HEAP: usize = INLINE_RESERVATION_MAX + 1;
// a segment that holds the record of a payload on the heap without being evicted for it
const ROOMY_SEGMENT: usize = 1 << 20;
const HORIZON: u64 = 9;

type MemorySubscriber = Subscriber<Tick, Follower<Tick, Memory<Tick>>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
#[repr(C)]
struct Tick {
    id: u64,
}

impl Event for Tick {
    const STREAM: &str = "test.ticks";
    const MAX_PAYLOAD: usize = SEGMENT;
    const SCHEMA: u64 = PRIVATE_SCHEMA;

    fn position(&self) -> u64 {
        self.id
    }
}

// SAFETY: a repr(C) struct of one integer holds no pointer and is valid for every bit pattern
unsafe impl Plain for Tick {}

#[derive(Clone)]
struct Rig {
    writer: Rc<RefCell<Writer<Tick>>>,
    observer: Rc<Observer<Tick>>,
}

impl Rig {
    fn new() -> Self {
        Self::of_segments(SEGMENT)
    }

    fn of_segments(bytes: usize) -> Self {
        let Opened {
            writer, observer, ..
        } = open_tiny::<Tick>(bytes, POOL, PORTS);
        Self {
            writer: Rc::new(RefCell::new(writer)),
            observer: Rc::new(observer),
        }
    }

    fn subscriber(&self) -> MemorySubscriber {
        self.subscriber_over(Memory::of(&self.observer))
    }

    fn subscriber_flooding_on_payload_copy(&self) -> MemorySubscriber {
        let memory = Memory::of(&self.observer);
        let rig = self.clone();
        let mut flooded = false;
        memory.after_each(move |op| {
            if matches!(op, Op::Copy { len: PAYLOAD, .. }) && !flooded {
                flooded = true;
                rig.flood();
            }
        });
        self.subscriber_over(memory)
    }

    fn subscriber_over(&self, memory: Memory<Tick>) -> MemorySubscriber {
        Subscriber::over(Follower::over(memory, PRIVATE_SCHEMA).expect("an attachable journal"))
    }

    fn put(&self, id: u64, payload: &[u8]) {
        let mut writer = self.writer.borrow_mut();
        writer.put(payload, Tick { id }, id);
        writer.end_sweep(SweepStats::default());
    }

    fn gap(&self) {
        let mut writer = self.writer.borrow_mut();
        writer.gap(Cause::Reconnected, Lost::Unknown);
        writer.end_sweep(SweepStats::default());
    }

    fn flood(&self) {
        (0..FLOOD as u64).for_each(|id| self.put(id, &[]));
    }
}

fn bytes_of(id: u64) -> Vec<u8> {
    vec![id as u8 + 1; PAYLOAD]
}

#[test]
fn events_and_their_payloads_arrive_in_order() {
    let rig = Rig::new();
    let mut subscriber = rig.subscriber();
    (0..EVENTS).for_each(|id| rig.put(id, &bytes_of(id)));

    for id in 0..EVENTS {
        match subscriber.next() {
            Received::Event { header, payload } => {
                assert_eq!((header, payload), (Tick { id }, &bytes_of(id)[..]));
            }
            other => panic!("event {id} expected, got {other:?}"),
        }
    }
    assert!(matches!(subscriber.next(), Received::Idle));
}

#[test]
fn a_gap_in_the_journal_is_received_as_a_gap() {
    let rig = Rig::new();
    let mut subscriber = rig.subscriber();
    rig.gap();

    assert!(matches!(
        subscriber.next(),
        Received::Gap {
            cause: Cause::Reconnected,
            ..
        }
    ));
}

#[test]
fn a_closed_journal_is_received_as_ended() {
    let rig = Rig::new();
    let mut subscriber = rig.subscriber();
    let writer = Rc::into_inner(rig.writer).expect("the only writer");
    writer.into_inner().close(Ended::Shutdown);

    assert!(matches!(subscriber.next(), Received::Ended));
}

#[test]
fn a_subscriber_the_journal_outran_is_lapped() {
    let rig = Rig::new();
    let mut subscriber = rig.subscriber();
    rig.flood();

    assert!(matches!(subscriber.next(), Received::Lapped { .. }));
}

#[test]
fn a_payload_overwritten_while_it_is_copied_is_received_as_lapped() {
    let rig = Rig::new();
    let mut subscriber = rig.subscriber_flooding_on_payload_copy();
    rig.put(0, &bytes_of(0));

    assert!(matches!(subscriber.next(), Received::Lapped { .. }));
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Hands {
    Lent,
    Copied,
}

struct Handing {
    events: Vec<(Tick, Vec<u8>)>,
    held: Option<(Tick, Vec<u8>)>,
    hands: Hands,
    cannot_grow_for: Option<u64>,
}

impl Handing {
    fn of(hands: Hands) -> Self {
        Self {
            events: (0..EVENTS)
                .rev()
                .map(|id| (Tick { id }, bytes_of(id)))
                .collect(),
            held: None,
            hands,
            cannot_grow_for: None,
        }
    }

    fn whose_vector_cannot_grow_for(id: u64) -> Self {
        Self {
            cannot_grow_for: Some(id),
            ..Self::of(Hands::Copied)
        }
    }

    fn held(&self, range: Range<usize>, wanted: Hands) -> Option<&[u8]> {
        let (_, payload) = self.held.as_ref().filter(|_| self.hands == wanted)?;
        payload.get(range)
    }
}

impl Source<Tick> for Handing {
    fn next(&mut self) -> Next<'_, Tick> {
        self.held = self.events.pop();
        match &self.held {
            Some((tick, payload)) => Next::Event(Followed {
                seq: tick.id,
                horizon: tick.id,
                position: tick.id,
                meta: tick,
                len: payload.len(),
            }),
            None => Next::Idle,
        }
    }

    fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied {
        match self.held(range, Hands::Copied) {
            Some(bytes) => {
                out.copy_from_slice(bytes);
                Copied::Whole
            }
            None => Copied::Refused,
        }
    }

    fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
        if self.held.as_ref().map(|(tick, _)| tick.id) == self.cannot_grow_for {
            return Copied::Refused;
        }
        out.resize(range.len(), 0);
        self.copy(range, out)
    }

    fn lend(&self, range: Range<usize>) -> Option<&[u8]> {
        self.held(range, Hands::Lent)
    }

    fn park(&mut self) -> Parked {
        Parked::TimedOut
    }

    fn seek(&mut self, _slot: u64) -> Result<(), Incomplete> {
        Err(Incomplete {
            complete_from: None,
        })
    }
}

#[test]
fn a_subscriber_receives_the_same_events_whether_its_source_lends_or_copies_the_payload() {
    let received = |hands| {
        let mut subscriber = Subscriber::over(Handing::of(hands));
        let mut got = Vec::new();
        while let Received::Event { header, payload } = subscriber.next() {
            got.push((header, payload.to_vec()));
        }
        got
    };

    let expected: Vec<_> = (0..EVENTS).map(|id| (Tick { id }, bytes_of(id))).collect();
    assert_eq!(received(Hands::Lent), expected);
    assert_eq!(received(Hands::Copied), expected);
}

#[test]
fn an_event_whose_payload_the_buffer_cannot_grow_for_is_received_as_a_gap_past_its_horizon() {
    const REFUSED: u64 = 1;
    let mut subscriber = Subscriber::over(Handing::whose_vector_cannot_grow_for(REFUSED));
    let mut got = Vec::new();
    loop {
        match subscriber.next() {
            Received::Event { header, .. } => got.push(Ok(header.id)),
            Received::Gap { cause, resume } => got.push(Err((cause, resume))),
            Received::Idle => break,
            other => panic!("an event or a gap expected, got {other:?}"),
        }
    }

    assert_eq!(got, [Ok(0), Err((Cause::Abandoned, REFUSED + 1)), Ok(2)]);
}

#[test]
fn an_event_whose_payload_lies_outside_the_journal_is_received_as_a_gap_past_its_horizon() {
    let rig = Rig::of_segments(ROOMY_SEGMENT);
    let mut subscriber = rig.subscriber();
    rig.put(HORIZON, &[7; ON_THE_HEAP]);
    rig.put(1, &bytes_of(1));

    let unreadable = subscriber.next();
    assert!(
        matches!(
            unreadable,
            Received::Gap {
                cause: Cause::Abandoned,
                resume
            } if resume == HORIZON + 1
        ),
        "{unreadable:?}"
    );
    assert!(matches!(
        subscriber.next(),
        Received::Event { header: Tick { id: 1 }, payload } if payload == &bytes_of(1)[..]
    ));
}

#[cfg(not(target_os = "linux"))]
#[test]
fn a_shared_pump_is_refused_where_there_is_no_memfd() {
    use crate::{Pumped, StartError, journal::ConfigError, ring::toy::ScratchDir};
    let scratch = ScratchDir::new("subscriber-unshared");

    assert!(matches!(
        Pumped::shared::<Tick>(&scratch.path, &scratch.path.join("share")),
        Err(StartError::Journal(ConfigError::Share(_)))
    ));
}

#[cfg(all(target_os = "linux", not(miri)))]
mod linux {
    use {
        super::*,
        crate::{
            Publisher, Pumped,
            ring::toy::{ScratchDir, without_forks},
        },
        std::{
            thread,
            time::{Duration, Instant},
        },
    };

    const DEADLINE: Duration = Duration::from_secs(10);

    #[test]
    fn a_subscriber_of_a_shared_pump_receives_what_is_published() {
        let events = ScratchDir::new("subscriber-events");
        let share = ScratchDir::new("subscriber-share");
        without_forks(|| {
            let mut publisher = Publisher::<Tick>::create(&events.path).unwrap();
            let _pumped = Pumped::shared::<Tick>(&events.path, &share.path).unwrap();
            let mut subscriber = Subscriber::<Tick>::attach(&share.path).unwrap();
            publisher.publish(&Tick { id: 1 }, &bytes_of(1)).unwrap();

            let started = Instant::now();
            while started.elapsed() < DEADLINE {
                match subscriber.next() {
                    Received::Event { header, payload } => {
                        assert_eq!((header, payload), (Tick { id: 1 }, &bytes_of(1)[..]));
                        return;
                    }
                    Received::Idle => thread::yield_now(),
                    other => panic!("an event expected, got {other:?}"),
                }
            }
            panic!("the event was not received");
        });
    }
}
