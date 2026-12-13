use {
    crate::{
        frames::{Framing, Head},
        metrics::{Series, Vocabulary},
        protocol::{self, Asked, Protocol, Selects},
        service::Unary,
    },
    bytes::BufMut,
    hydrant::{
        Event,
        journal::EventRef,
        shard::{Broadcast, Match, Opener, Router, SessionKey},
        wincode::{
            self, SchemaWrite, TypeMeta, config::DefaultConfig, io::std_write::WriteAdapter,
        },
    },
    prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint, key_len},
    std::marker::PhantomData,
    tonic::Status,
};

pub(crate) const SUBSCRIBE: &str = "/hydrant.Events/Subscribe";
pub(crate) const RESUME_HEADER: &str = "x-hydrant-resume";
const HEADER_FIELD: u32 = 1;
const PAYLOAD_FIELD: u32 = 2;
const PING: &[u8] = &[];

/// The default wire format: every subscriber receives every event of `E` as an `Update` message whose `header` is the wincode encoding of the event header and whose `payload` is the event payload.
///
/// The service is `hydrant.Events`, a request names an optional `from` position, an empty `Update` is a keepalive ping, and the resume trailer is `x-hydrant-resume`. The header of `E` must have a fixed wincode size, which is checked when the protocol is compiled. Its metrics are `hydrant_lost_events_total`, `hydrant_oldest_position`, `hydrant_retained_positions` and `hydrant_discarded_events_total` beside the ones every protocol shares.
pub struct Events<E>(PhantomData<fn() -> E>);

#[derive(Clone, PartialEq, prost::Message)]
pub struct Subscribe {
    #[prost(uint64, optional, tag = "1")]
    pub from: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Wanted {
    #[default]
    Nothing,
    /// Every event at or above `since`, the position the stream first asked to replay from, 0 when it named none: with several lanes an event below it can be journaled after one above it.
    Everything { since: u64 },
}

pub struct Everyone<E>(Broadcast<E>);

impl<E: Event> Protocol for Events<E> {
    type Router = Everyone<E>;
    type Request = Subscribe;
    type Limits = ();

    const SERVICE: &'static str = "hydrant.Events";
    const SUBSCRIBE: &'static str = SUBSCRIBE;
    const REQUEST: &'static str = "Subscribe";
    const FROM: &'static str = "from";
    const RESUME_HEADER: &'static str = RESUME_HEADER;
    const EVENTS: &'static str = "events";
    const PUBLISHER_GONE: &'static str =
        "the publisher stopped publishing, events after its last one may be lost";
    const OVERRUN: &'static str = "lagged to receive events";
    const VOCABULARY: &'static Vocabulary = &Vocabulary {
        events: "Events appended to the journal",
        event_bytes: "Event bytes appended to the journal",
        lost: Series {
            name: "hydrant_lost_events_total",
            help: "Events reported lost by the gap causes that count them",
        },
        oldest: Series {
            name: "hydrant_oldest_position",
            help: "Oldest position from which a replay is complete, 0 before the first event",
        },
        window: Series {
            name: "hydrant_retained_positions",
            help: "Newest position seen minus the oldest complete position, plus one",
        },
        discarded: Series {
            name: "hydrant_discarded_events_total",
            help: "Events dropped before the journal",
        },
        version: version_labels,
    };

    fn nothing() -> Wanted {
        Wanted::Nothing
    }

    fn parse(request: Subscribe, _: &()) -> Result<Asked<Self>, Status> {
        Ok(Asked::Subscribe(protocol::Subscribe {
            subscription: Wanted::Everything {
                since: request.from.unwrap_or_default(),
            },
            from: request.from,
        }))
    }

    #[inline]
    fn record<F: Framing>(frames: &mut F, _: &Wanted, event: EventRef<'_, E>, _: u64) {
        let fields = Fields {
            header: event.meta,
            payload_len: event.payload.len(),
        };
        frames.push(fields, event.payload);
    }

    fn ping<F: Framing>(frames: &mut F) {
        frames.push_message(PING);
    }

    fn unary(_: &str, _: &Opener<Everyone<E>>) -> Option<Unary> {
        None
    }
}

struct Fields<'e, E> {
    header: &'e E,
    payload_len: usize,
}

impl<E: Event> Fields<'_, E> {
    const HEADER_LEN: usize = header_len::<E>();

    #[inline]
    fn payload_prefix_len(&self) -> usize {
        match self.payload_len {
            0 => 0,
            len => prefix_len(PAYLOAD_FIELD, len),
        }
    }

    #[inline]
    fn put_payload_prefix(&self, out: &mut impl BufMut) {
        if self.payload_len > 0 {
            put_prefix(PAYLOAD_FIELD, self.payload_len, out);
        }
    }
}

impl<E: Event> Head for Fields<'_, E> {
    #[inline]
    fn len(&self) -> usize {
        prefix_len(HEADER_FIELD, Self::HEADER_LEN) + Self::HEADER_LEN + self.payload_prefix_len()
    }

    #[inline]
    fn put(&self, out: &mut impl BufMut) {
        put_prefix(HEADER_FIELD, Self::HEADER_LEN, out);
        wincode::serialize_into(WriteAdapter::new((&mut *out).writer()), self.header)
            .expect("a fixed-size header encodes into a growable buffer");
        self.put_payload_prefix(out);
    }
}

const fn header_len<E: Event>() -> usize {
    match <E as SchemaWrite<DefaultConfig>>::TYPE_META {
        TypeMeta::Static { size, .. } => size,
        TypeMeta::Dynamic => panic!("an event header must have a fixed wincode size"),
    }
}

#[inline]
fn prefix_len(field: u32, len: usize) -> usize {
    key_len(field) + encoded_len_varint(len as u64)
}

#[inline]
fn put_prefix(field: u32, len: usize, out: &mut impl BufMut) {
    encode_key(field, WireType::LengthDelimited, out);
    encode_varint(len as u64, out);
}

fn version_labels() -> Vec<(&'static str, &'static str)> {
    vec![
        ("package", env!("CARGO_PKG_NAME")),
        ("version", env!("CARGO_PKG_VERSION")),
    ]
}

impl Selects for Wanted {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Nothing)
    }

    fn since(self, since: u64) -> Self {
        match self {
            Self::Nothing => Self::Nothing,
            Self::Everything { .. } => Self::Everything { since },
        }
    }
}

impl<E> Default for Everyone<E> {
    fn default() -> Self {
        Self(Broadcast::default())
    }
}

impl<E: Event> Router for Everyone<E> {
    type Meta = E;
    type Subscription = Wanted;

    fn insert(&mut self, key: SessionKey, wanted: &Wanted) {
        if let Wanted::Everything { .. } = wanted {
            self.0.insert(key, &());
        }
    }

    fn remove(&mut self, key: SessionKey, wanted: &Wanted) {
        if let Wanted::Everything { .. } = wanted {
            self.0.remove(key, &());
        }
    }

    fn route(&mut self, event: EventRef<'_, E>, matches: &mut Vec<Match>) {
        self.0.route(event, matches);
    }

    fn select(wanted: &Wanted, event: EventRef<'_, E>) -> u64 {
        match wanted {
            Wanted::Everything { since } if event.position >= *since => {
                Broadcast::<E>::select(&(), event)
            }
            _ => 0,
        }
    }

    fn admits(wanted: &Wanted, event: EventRef<'_, E>) -> bool {
        match wanted {
            Wanted::Nothing => false,
            Wanted::Everything { since } => event.position >= *since,
        }
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            client::{Update, Wire},
            frames::{Frames, HTTP2_FRAME_SIZE},
            service::SubscribeBody,
            testing::{self, deliver, event_payload, framed, plain_messages, poll_body},
        },
        bytes::Bytes,
        hydrant::wincode::{SchemaRead, SchemaWrite},
        prost::Message,
        std::{ops::RangeInclusive, pin::Pin, sync::atomic::Ordering::Relaxed},
    };

    const SMALL: usize = 64;
    const LARGE: usize = 4 * HTTP2_FRAME_SIZE;
    const LANE: u32 = 7;
    const LAST: u64 = 5;
    const REPLAYED_FROM: u64 = 3;
    const FIRST: u64 = 1;
    const BELOW: u64 = 2;
    const EMPTY_FRAME: [u8; 5] = [0; 5];

    #[derive(Clone, Copy, Debug, PartialEq, SchemaRead, SchemaWrite)]
    #[wincode(crate = "hydrant::wincode")]
    struct Toy {
        id: u64,
        lane: u32,
    }

    impl Event for Toy {
        const STREAM: &str = "events.tests";
        const MAX_PAYLOAD: usize = LARGE;

        fn position(&self) -> u64 {
            self.id
        }
    }

    type Fixture = testing::Fixture<Events<Toy>>;
    type Session = testing::Session<Events<Toy>>;
    type Body = Pin<Box<SubscribeBody<Events<Toy>>>>;

    fn toy(id: u64) -> Toy {
        Toy { id, lane: LANE }
    }

    fn subscribing(from: Option<u64>) -> Vec<Bytes> {
        vec![framed([Subscribe { from }])]
    }

    fn opened(from: Option<u64>) -> Fixture {
        let mut fixture = Fixture::open(subscribing(from));
        let _ = poll_body(&mut fixture.body);
        fixture
    }

    fn publish(fixture: &mut Fixture, ids: RangeInclusive<u64>, len: usize) -> Vec<Bytes> {
        let payloads: Vec<Bytes> = ids.clone().map(|id| event_payload(id, len)).collect();
        fixture.publish(
            ids.zip(&payloads)
                .map(|(id, payload)| (toy(id), id, &payload[..])),
        );
        payloads
    }

    fn publish_at(fixture: &mut Fixture, ids: &[u64]) {
        let payloads: Vec<Bytes> = ids.iter().map(|&id| event_payload(id, SMALL)).collect();
        fixture.publish(
            ids.iter()
                .zip(&payloads)
                .map(|(&id, payload)| (toy(id), id, &payload[..])),
        );
    }

    fn messages(body: &mut Body, count: usize) -> Vec<Bytes> {
        plain_messages(deliver(body, count).sent.freeze())
    }

    fn update(message: &Bytes) -> Update<Toy> {
        Wire::decode(&message[..])
            .unwrap()
            .into_update()
            .unwrap()
            .expect("an event is not a ping")
    }

    fn ids(messages: &[Bytes]) -> Vec<u64> {
        messages
            .iter()
            .map(|message| update(message).header.id)
            .collect()
    }

    fn encoded(id: u64, payload: &Bytes) -> Vec<u8> {
        Wire {
            header: wincode::serialize(&toy(id)).unwrap(),
            payload: payload.clone(),
        }
        .encode_to_vec()
    }

    fn arrives_intact(len: usize) {
        let mut fixture = opened(None);
        let payloads = publish(&mut fixture, 1..=1, len);

        let messages = messages(&mut fixture.body, 1);

        let update = update(&messages[0]);
        assert_eq!(update.header, toy(1));
        assert_eq!(update.payload, payloads[0]);
        assert_eq!(messages[0], encoded(1, &payloads[0]));
    }

    #[test]
    fn an_event_is_an_update_whose_header_and_payload_the_client_decodes() {
        arrives_intact(SMALL);
    }

    #[test]
    fn a_payload_larger_than_an_http2_frame_arrives_intact() {
        arrives_intact(LARGE);
    }

    #[test]
    fn an_event_without_payload_is_an_update_without_the_payload_field() {
        let mut fixture = opened(None);
        fixture.publish([(toy(1), 1, &[][..])]);

        let messages = messages(&mut fixture.body, 1);

        assert_eq!(messages[0], encoded(1, &Bytes::new()));
        assert!(update(&messages[0]).payload.is_empty());
    }

    #[test]
    fn a_ping_is_an_empty_message_the_client_skips() {
        let mut frames = Frames::default();
        Events::<Toy>::ping(&mut frames);

        assert_eq!(frames.take().unwrap(), &EMPTY_FRAME[..]);
        let ping = Wire::decode(&[][..]).unwrap();
        assert!(ping.into_update::<Toy>().unwrap().is_none());
    }

    #[test]
    fn a_subscribe_from_a_position_replays_from_it() {
        let mut fixture = Fixture::open(subscribing(Some(REPLAYED_FROM)));
        fixture.released.store(0, Relaxed);
        let _ = poll_body(&mut fixture.body);
        publish(&mut fixture, 1..=LAST, SMALL);

        fixture.released.store(1, Relaxed);
        let messages = messages(&mut fixture.body, (REPLAYED_FROM..=LAST).count());

        assert_eq!(ids(&messages), (REPLAYED_FROM..=LAST).collect::<Vec<_>>());
    }

    #[test]
    fn a_subscribe_without_a_position_receives_only_what_follows_it() {
        let mut fixture = Fixture::open(subscribing(None));
        fixture.released.store(0, Relaxed);
        let _ = poll_body(&mut fixture.body);
        publish(&mut fixture, 1..=LAST - 1, SMALL);

        fixture.released.store(1, Relaxed);
        let _ = poll_body(&mut fixture.body);
        publish(&mut fixture, LAST..=LAST, SMALL);

        assert_eq!(ids(&messages(&mut fixture.body, 1)), [LAST]);
    }

    #[test]
    fn every_subscriber_receives_every_event() {
        let mut fixture = opened(None);
        let mut second = Session::open(&fixture.opener, subscribing(None));
        let _ = poll_body(&mut second.body);
        publish(&mut fixture, 1..=LAST, SMALL);

        let every: Vec<u64> = (1..=LAST).collect();
        let count = every.len();
        assert_eq!(ids(&messages(&mut fixture.body, count)), every);
        assert_eq!(ids(&messages(&mut second.body, count)), every);
    }

    #[test]
    fn a_replay_from_a_position_skips_an_event_below_it_that_another_lane_journaled_later() {
        let mut fixture = Fixture::open(subscribing(Some(REPLAYED_FROM)));
        fixture.released.store(0, Relaxed);
        let _ = poll_body(&mut fixture.body);
        publish_at(&mut fixture, &[FIRST, REPLAYED_FROM, BELOW, LAST]);

        fixture.released.store(1, Relaxed);
        let messages = messages(&mut fixture.body, 2);

        assert_eq!(ids(&messages), [REPLAYED_FROM, LAST]);
    }

    #[test]
    fn a_stream_from_a_position_skips_a_live_event_below_it_that_another_lane_journaled_later() {
        let mut fixture = Fixture::open(subscribing(Some(REPLAYED_FROM)));
        fixture.released.store(0, Relaxed);
        let _ = poll_body(&mut fixture.body);
        publish_at(&mut fixture, &[FIRST, REPLAYED_FROM]);
        fixture.released.store(1, Relaxed);
        assert_eq!(ids(&messages(&mut fixture.body, 1)), [REPLAYED_FROM]);
        let _ = poll_body(&mut fixture.body);

        publish_at(&mut fixture, &[BELOW, LAST]);

        assert_eq!(ids(&messages(&mut fixture.body, 1)), [LAST]);
    }
}
