use {
    super::status,
    crate::{
        frames::{Frames, Framing},
        log,
        metrics::{Subscribers, traffic::Meter},
        protocol::{Asked, Meta, Protocol, Selects, Subscribe, Subscription},
        quota::Permit,
        streams::Stalled,
    },
    bytes::Bytes,
    futures_core::Stream,
    http::HeaderMap,
    http_body::{Body, Frame},
    hydrant::{
        journal::EventRef,
        shard::{Close, Opener, Pulled, Reason, SessionHandle, Sink},
    },
    std::{
        convert::Infallible,
        marker::PhantomData,
        mem,
        net::SocketAddr,
        pin::Pin,
        task::{Context, Poll},
    },
    tonic::{Status, Streaming},
};

enum BodyState<P: Protocol> {
    Waiting(SessionHandle<P::Router>),
    Exhausted(Close),
    Streaming {
        handle: SessionHandle<P::Router>,
        from: Option<u64>,
    },
    Trailing(Status),
    Done,
}

struct Drained<P: Protocol> {
    latest: Option<Subscribe<Subscription<P>>>,
    refusal: Option<Status>,
}

const UNKNOWN_PEER: &str = "unknown";
const CLIENT_LEFT: &str = "client";
const STALLED_RESET: &str = "stalled";

pub struct SubscribeBody<P: Protocol, F = Frames> {
    requests: Option<Streaming<P::Request>>,
    state: BodyState<P>,
    frames: F,
    opener: Opener<P::Router>,
    subscribers: Subscribers,
    limits: P::Limits,
    peer: Option<SocketAddr>,
    stalled: Stalled,
    meter: Meter,
}

impl<P: Protocol, F: Unpin> Unpin for SubscribeBody<P, F> {}

impl<P: Protocol, F: Framing + Default> SubscribeBody<P, F> {
    pub fn new(
        requests: Streaming<P::Request>,
        opener: Opener<P::Router>,
        subscribers: Subscribers,
        limits: P::Limits,
        peer: Option<SocketAddr>,
        stalled: Stalled,
        subscription: Option<Permit<String>>,
    ) -> Self {
        let traffic = subscribers.traffic().clone();
        let mut body = Self {
            requests: Some(requests),
            state: BodyState::Done,
            frames: F::default(),
            opener: opener.evicting(stalled.evictor()),
            subscribers,
            limits,
            peer,
            stalled,
            meter: Meter::new(traffic, subscription),
        };
        body.wait();
        body
    }
}

impl<P: Protocol, F> SubscribeBody<P, F> {
    fn announce_close(&self, reason: &str) {
        let peer = self
            .peer
            .map_or_else(|| UNKNOWN_PEER.to_owned(), |peer| peer.to_string());
        log::out(format!("session closed peer {peer} reason {reason}"));
    }

    fn leave(&self) {
        match self.stalled.is_set() {
            true => {
                self.subscribers.stalled();
                self.announce_close(STALLED_RESET);
            }
            false => {
                self.subscribers.left();
                self.announce_close(CLIENT_LEFT);
            }
        }
    }
}

impl<P: Protocol, F: Framing> SubscribeBody<P, F> {
    fn wait(&mut self) {
        match self.opener.open(P::nothing(), None) {
            Ok(handle) => self.state = BodyState::Waiting(handle),
            Err(close) => self.trail(close, None),
        }
    }

    fn trail(&mut self, close: Close, from: Option<u64>) {
        self.subscribers.closed(close.reason);
        self.announce_close(Reason::NAMES[close.reason.index()]);
        self.state = BodyState::Trailing(status::closed::<P>(close, from));
    }

    fn drain_requests(&mut self, cx: &mut Context<'_>) -> Drained<P> {
        let mut drained = Drained {
            latest: None,
            refusal: None,
        };
        while let Some(requests) = &mut self.requests {
            match Pin::new(requests).poll_next(cx) {
                Poll::Pending => break,
                Poll::Ready(None) => {
                    self.requests = None;
                }
                Poll::Ready(Some(Err(status))) => {
                    self.requests = None;
                    drained.refusal = Some(status::request_read::<P>(status));
                }
                Poll::Ready(Some(Ok(request))) => match P::parse(request, &self.limits) {
                    Err(status) => {
                        self.requests = None;
                        drained.refusal = Some(status);
                    }
                    Ok(Asked::Subscribe(subscribe)) => {
                        drained.latest = Some(subscribe.superseding(drained.latest.take()));
                    }
                    Ok(Asked::Reply(reply)) => {
                        self.frames.push_message(&reply);
                        self.meter.message();
                        cx.waker().wake_by_ref();
                        break;
                    }
                },
            }
            if drained.refusal.is_some() {
                break;
            }
        }
        drained
    }

    fn apply(&mut self, drained: Drained<P>) {
        if let Some(refusal) = drained.refusal {
            self.state = BodyState::Trailing(refusal);
            return;
        }
        if let Some(subscribe) = drained.latest {
            self.transition(subscribe);
        }
    }

    fn transition(&mut self, subscribe: Subscribe<Subscription<P>>) {
        let asks_for_nothing = subscribe.asks_for_nothing();
        if matches!(self.state, BodyState::Exhausted(_)) && !asks_for_nothing {
            return self.join_after_the_end(subscribe);
        }
        let Subscribe { subscription, from } = subscribe;
        match &mut self.state {
            BodyState::Waiting(_) if asks_for_nothing => {}
            BodyState::Waiting(handle) => match handle.replace(subscription, from) {
                Ok(()) => self.subscribe(from),
                Err(close) => self.trail(close, from),
            },
            BodyState::Streaming { handle, from } => {
                let since = from.unwrap_or_default();
                if let Err(close) = handle.replace(subscription.since(since), None) {
                    let from = *from;
                    self.trail(close, from);
                }
            }
            BodyState::Exhausted(_) | BodyState::Trailing(_) | BodyState::Done => {}
        }
    }

    fn join_after_the_end(&mut self, subscribe: Subscribe<Subscription<P>>) {
        let from = subscribe.from;
        match self.opener.open(subscribe.subscription, from) {
            Ok(handle) => {
                self.subscribers.joined();
                self.state = BodyState::Streaming { handle, from };
            }
            Err(close) => self.trail(close, from),
        }
    }
    fn subscribe(&mut self, from: Option<u64>) {
        if let BodyState::Waiting(handle) = mem::replace(&mut self.state, BodyState::Done) {
            self.subscribers.joined();
            self.state = BodyState::Streaming { handle, from };
        }
    }

    fn pull(&mut self, cx: &mut Context<'_>) -> FramePoll {
        let (handle, from) = match &mut self.state {
            BodyState::Waiting(handle) => (handle, None),
            BodyState::Streaming { handle, from } => (handle, *from),
            BodyState::Exhausted(_) | BodyState::Trailing(_) | BodyState::Done => {
                return Poll::Pending;
            }
        };
        match handle.pull(
            cx,
            &mut Deliver::<P, F>::new(&mut self.frames, &mut self.meter),
        ) {
            Pulled::Full | Pulled::Idle | Pulled::Yielded => self.flush_or_wait(cx),
            Pulled::Closed(close) if self.may_still_ask(close) => {
                self.state = BodyState::Exhausted(close);
                self.flush_or_wait(cx)
            }
            Pulled::Closed(close) => {
                self.trail(close, from);
                self.flush_or_trail(cx)
            }
        }
    }

    fn may_still_ask(&self, close: Close) -> bool {
        matches!(self.state, BodyState::Waiting(_))
            && close.reason == Reason::SourceExhausted
            && self.requests.is_some()
    }

    fn wait_or_end(&mut self, close: Close, cx: &Context<'_>) -> FramePoll {
        match self.requests {
            Some(_) => self.flush_or_wait(cx),
            None => {
                self.trail(close, None);
                self.flush_or_trail(cx)
            }
        }
    }

    fn take_chunk(&mut self, cx: &Context<'_>) -> Poll<Option<Bytes>> {
        let taken = self.frames.poll_take(cx);
        if let Poll::Ready(Some(chunk)) = &taken {
            self.meter.sent(chunk.len());
        }
        taken
    }

    fn flush_or_wait(&mut self, cx: &Context<'_>) -> FramePoll {
        match self.take_chunk(cx) {
            Poll::Ready(Some(chunk)) => data(chunk),
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    }

    fn flush_or_trail(&mut self, cx: &Context<'_>) -> FramePoll {
        match self.take_chunk(cx) {
            Poll::Ready(Some(chunk)) => data(chunk),
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => match mem::replace(&mut self.state, BodyState::Done) {
                BodyState::Trailing(status) => trailers(&status),
                _ => Poll::Ready(None),
            },
        }
    }
}

impl<P: Protocol, F> Drop for SubscribeBody<P, F> {
    fn drop(&mut self) {
        if matches!(self.state, BodyState::Streaming { .. }) {
            self.leave();
        }
    }
}

type FramePoll = Poll<Option<Result<Frame<Bytes>, Infallible>>>;

fn data(chunk: Bytes) -> FramePoll {
    Poll::Ready(Some(Ok(Frame::data(chunk))))
}

fn trailers(status: &Status) -> FramePoll {
    let mut headers = HeaderMap::new();
    let _ = status.add_header(&mut headers);
    Poll::Ready(Some(Ok(Frame::trailers(headers))))
}

impl<P: Protocol, F: Framing + Unpin> Body for SubscribeBody<P, F> {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> FramePoll {
        let this = self.get_mut();
        let drained = this.drain_requests(cx);
        this.apply(drained);
        match this.state {
            BodyState::Waiting(_) | BodyState::Streaming { .. } => this.pull(cx),
            BodyState::Exhausted(close) => this.wait_or_end(close, cx),
            BodyState::Trailing(_) => this.flush_or_trail(cx),
            BodyState::Done => Poll::Ready(None),
        }
    }
}

pub struct Deliver<'f, P, F> {
    frames: &'f mut F,
    meter: &'f mut Meter,
    protocol: PhantomData<P>,
}

impl<'f, P: Protocol, F: Framing> Deliver<'f, P, F> {
    pub fn new(frames: &'f mut F, meter: &'f mut Meter) -> Self {
        Self {
            frames,
            meter,
            protocol: PhantomData,
        }
    }
}

impl<P: Protocol, F: Framing> Sink<P::Router> for Deliver<'_, P, F> {
    fn is_full(&self) -> bool {
        self.frames.is_ready()
    }

    fn record(&mut self, subscription: &Subscription<P>, event: EventRef<'_, Meta<P>>, mask: u64) {
        P::record(self.frames, subscription, event, mask);
        self.meter.message();
    }

    fn ping(&mut self) {
        P::ping(self.frames);
        self.meter.message();
        self.meter.fold();
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            compress::{Compressed, Encoder, Gzip},
            frames::FRAME_HEADER_LEN,
            testing::{
                self, Delivered, Echo, Labelled, deliver, event_payload, framed, pinging,
                plain_messages, poll_body, replaying_from, run, watching,
            },
        },
        hydrant::journal::{Ended, JournalConfig, Opened, open},
        std::sync::atomic::Ordering::Relaxed,
    };

    const PINGS: i32 = 3;
    const REPLACES: usize = 1_000;
    const TEN_MIB: usize = 10 << 20;
    const LARGE: usize = 1 << 20;
    const SMALL: usize = 300;
    const FOLLOWING: u64 = 3;
    const UNAVAILABLE: &[u8] = b"14";
    const OK: &[u8] = b"0";
    const LAST_POSITION: u64 = 5;
    const REPLAYED_FROM: u64 = 3;
    const EXHAUSTED_CLOSES: [u64; 8] = [0, 0, 0, 0, 0, 1, 0, 0];
    const STALLED_CLOSES: [u64; 8] = [0, 0, 0, 0, 0, 0, 0, 1];

    type Echoing<F = Frames> = SubscribeBody<Echo, F>;

    fn pong_id(chunk: &Bytes) -> i32 {
        i32::from_be_bytes(chunk[FRAME_HEADER_LEN..].try_into().unwrap())
    }

    struct Event {
        position: u64,
        payload: Bytes,
    }

    impl Event {
        fn at(position: u64, data_len: usize) -> Self {
            Self {
                position,
                payload: event_payload(position, data_len),
            }
        }

        fn data(&self) -> &[u8] {
            &self.payload[size_of::<u64>()..]
        }

        fn entry(&self) -> ((), u64, &[u8]) {
            ((), self.position, &self.payload)
        }
    }

    type Fixture<F = Frames> = testing::Fixture<Echo, F>;
    type Session<F> = testing::Session<Echo, F>;

    fn session<F: Framing + Default>(opener: &Opener<Labelled>, chunks: Vec<Bytes>) -> Session<F> {
        Session::open(opener, chunks)
    }

    fn fixture_for<F: Framing + Default>(chunks: Vec<Bytes>) -> Fixture<F> {
        Fixture::open(chunks)
    }

    fn fixture(chunks: Vec<Bytes>) -> Fixture {
        fixture_for(chunks)
    }

    fn poll<F: Framing + Unpin>(fixture: &mut Fixture<F>) -> FramePoll {
        poll_body(&mut fixture.body)
    }

    #[test]
    fn a_streaming_body_dropped_is_counted_as_a_client_that_left_or_a_stalled_reset() {
        for (stalled, expected) in [
            (false, [0, 0, 0, 0, 0, 0, 1, 0]),
            (true, [0, 0, 0, 0, 0, 0, 0, 1]),
        ] {
            let mut fixture = fixture(vec![framed([watching("first")])]);
            let _ = poll(&mut fixture);
            if stalled {
                fixture.stalled.evictor().evict();
            }

            drop(fixture.body);

            assert_eq!(fixture.subscribers.closes(), expected);
        }
    }

    #[test]
    fn a_burst_of_pings_is_answered_one_pong_per_poll() {
        let mut fixture = fixture(vec![framed((0..PINGS).map(pinging))]);

        for id in 0..PINGS {
            let Poll::Ready(Some(Ok(frame))) = poll(&mut fixture) else {
                panic!("expected one pong");
            };
            assert_eq!(pong_id(&frame.into_data().unwrap()), id);
        }
    }

    #[test]
    fn every_pong_is_counted_as_a_message_and_its_framed_bytes_once_the_body_is_dropped() {
        let mut fixture = fixture(vec![framed((0..PINGS).map(pinging))]);
        let mut sent = 0;

        for _ in 0..PINGS {
            let Poll::Ready(Some(Ok(frame))) = poll(&mut fixture) else {
                panic!("expected one pong");
            };
            sent += frame.into_data().unwrap().len() as u64;
        }
        drop(fixture.body);

        let closed = fixture.subscribers.traffic().read().closed;
        assert_eq!((closed.messages, closed.bytes), (PINGS as u64, sent));
    }

    #[test]
    fn replaces_are_coalesced_to_the_latest() {
        let first = framed([watching("first")]);
        let burst = framed((0..REPLACES).map(|index| watching(&format!("filter-{index}"))));
        let mut fixture = fixture(vec![first, burst]);
        let _ = poll(&mut fixture);
        assert_eq!(fixture.opener.report().replaced, 1);

        fixture.released.store(1, Relaxed);
        let _ = poll(&mut fixture);

        assert!(fixture.opener.report().replaced <= 3);
        let BodyState::Streaming { handle, .. } = &fixture.body.state else {
            panic!("the body should be streaming");
        };
        assert_eq!(
            handle.subscription().name(),
            format!("filter-{}", REPLACES - 1).as_bytes()
        );
    }

    fn event_of(message: &Bytes) -> (u64, Vec<u8>) {
        let delivered = Delivered::of(message);
        (delivered.position, delivered.label)
    }

    fn compressing(
        mut fixture: Fixture<Compressed<Gzip>>,
        events: &[Event],
    ) -> Fixture<Compressed<Gzip>> {
        let _ = poll(&mut fixture);
        fixture.publish(events.iter().map(Event::entry));
        assert!(poll(&mut fixture).is_pending());
        fixture
    }

    #[test]
    fn an_identity_stream_delivers_what_follows_a_ten_mib_event_while_a_gzip_stream_on_its_shard_compresses_it()
     {
        let mut gzip = fixture_for::<Compressed<Gzip>>(vec![framed([watching("all")])]);
        let mut identity = session::<Frames>(&gzip.opener, vec![framed([watching("all")])]);
        let _ = (poll(&mut gzip), poll_body(&mut identity.body));
        let events: Vec<Event> = std::iter::once(Event::at(1, TEN_MIB))
            .chain((2..2 + FOLLOWING).map(|position| Event::at(position, SMALL)))
            .collect();
        gzip.publish(events.iter().map(Event::entry));

        assert!(poll(&mut gzip).is_pending());
        let plain = deliver(&mut identity.body, events.len());
        assert!(poll(&mut gzip).is_pending());
        let compressed = deliver(&mut gzip.body, events.len());

        let expected = plain_messages(plain.sent.freeze());
        assert_eq!(expected.len(), events.len());
        assert_eq!(plain_messages(compressed.sent.freeze()), expected);
        assert!(compressed.pending >= TEN_MIB / <Gzip as Encoder>::SLICE - 2);
    }

    fn finished_then_unavailable(
        mut body: Pin<Box<Echoing<Compressed<Gzip>>>>,
        subscribers: &Subscribers,
        event: &Event,
    ) {
        let received = deliver(&mut body, 2);
        drop(body);

        let sent = received.sent.len() as u64;
        let messages = plain_messages(received.sent.freeze());
        assert_eq!(messages.len(), 1);
        assert_eq!(Delivered::of(&messages[0]).data, event.data());
        let trailers = received.trailers.expect("the shutdown status follows");
        assert_eq!(trailers.get("grpc-status").unwrap().as_bytes(), UNAVAILABLE);
        let closed = subscribers.traffic().read().closed;
        assert_eq!((closed.messages, closed.bytes), (1, sent));
    }

    fn exhausted_while_waiting(request: Vec<Bytes>) -> Fixture {
        let mut fixture = fixture(request);
        fixture.released.store(0, Relaxed);
        let journaled: Vec<Event> = (1..=LAST_POSITION)
            .map(|position| Event::at(position, SMALL))
            .collect();
        fixture.publish(journaled.iter().map(Event::entry));
        assert!(poll(&mut fixture).is_pending());
        let Opened { writer: spare, .. } = open::<()>(JournalConfig::default()).unwrap();
        mem::replace(&mut fixture.writer, spare).close(Ended::SourceExhausted);
        run(&mut fixture.shard);
        fixture
    }

    #[test]
    fn a_stream_whose_request_arrives_after_the_source_ended_replays_from_its_position_then_ends_ok()
     {
        let mut fixture =
            exhausted_while_waiting(vec![framed([replaying_from(REPLAYED_FROM, "all")])]);
        assert!(poll(&mut fixture).is_pending());

        fixture.released.store(1, Relaxed);
        let received = deliver(&mut fixture.body, usize::MAX);

        let positions: Vec<u64> = plain_messages(received.sent.freeze())
            .iter()
            .map(|message| event_of(message).0)
            .collect();
        assert_eq!(
            positions,
            (REPLAYED_FROM..=LAST_POSITION).collect::<Vec<_>>()
        );
        let trailers = received.trailers.expect("the end status follows");
        assert_eq!(trailers.get("grpc-status").unwrap().as_bytes(), OK);
    }

    #[test]
    fn a_stream_that_asks_for_live_updates_after_the_source_ended_ends_ok_with_none() {
        let mut fixture = exhausted_while_waiting(vec![framed([watching("all")])]);
        assert!(poll(&mut fixture).is_pending());

        fixture.released.store(1, Relaxed);
        let received = deliver(&mut fixture.body, usize::MAX);

        assert!(received.sent.is_empty());
        let trailers = received.trailers.expect("the end status follows");
        assert_eq!(trailers.get("grpc-status").unwrap().as_bytes(), OK);
    }

    #[test]
    fn a_stream_that_never_asked_ends_ok_once_its_requests_end_after_the_source() {
        let mut fixture = exhausted_while_waiting(Vec::new());
        assert!(poll(&mut fixture).is_pending());

        fixture.body.requests = None;
        let received = deliver(&mut fixture.body, usize::MAX);

        assert!(received.sent.is_empty());
        let trailers = received.trailers.expect("the end status follows");
        assert_eq!(trailers.get("grpc-status").unwrap().as_bytes(), OK);
        assert_eq!(fixture.subscribers.closes(), EXHAUSTED_CLOSES);
    }

    #[test]
    fn a_half_compressed_event_is_finished_before_the_shutdown_status() {
        let event = Event::at(1, LARGE);
        let mut fixture = compressing(
            fixture_for(vec![framed([watching("all")])]),
            std::slice::from_ref(&event),
        );

        fixture.writer.close(Ended::Shutdown);
        run(&mut fixture.shard);

        finished_then_unavailable(fixture.body, &fixture.subscribers, &event);
    }

    #[test]
    fn a_half_compressed_event_is_finished_before_the_drain_status() {
        let event = Event::at(1, LARGE);
        let mut fixture = fixture_for::<Compressed<Gzip>>(Vec::new());
        let session = session(&fixture.opener, vec![framed([watching("all")])]);
        let draining = fixture.opener.evicting(session.stalled.evictor());
        fixture.body = session.body;
        let fixture = compressing(fixture, std::slice::from_ref(&event));

        draining.drain();

        finished_then_unavailable(fixture.body, &session.subscribers, &event);
    }

    #[test]
    fn a_replace_while_an_event_is_half_compressed_applies_from_the_next_event() {
        let chunks = vec![framed([watching("first")]), framed([watching("second")])];
        let mut fixture = compressing(fixture_for(chunks), &[Event::at(1, LARGE)]);

        fixture.released.store(1, Relaxed);
        assert!(poll(&mut fixture).is_pending());
        fixture.publish([Event::at(2, SMALL)].iter().map(Event::entry));

        let received = deliver(&mut fixture.body, 2);
        let events: Vec<_> = plain_messages(received.sent.freeze())
            .iter()
            .map(event_of)
            .collect();
        assert_eq!(events, [(1, b"first".to_vec()), (2, b"second".to_vec())]);
    }

    fn sent_until_pending(fixture: &mut Fixture, sent: &mut Vec<u8>, at_most: usize) {
        for _ in 0..at_most {
            let Poll::Ready(Some(Ok(frame))) = poll(fixture) else {
                return;
            };
            sent.extend_from_slice(&frame.into_data().unwrap());
        }
    }

    #[test]
    fn a_replace_during_a_replay_leaves_what_came_before_it_to_the_first_filters_and_keeps_the_first_from_once_live_too()
     {
        let chunks = vec![
            framed([replaying_from(REPLAYED_FROM, "first")]),
            framed([watching("second")]),
        ];
        let mut fixture = fixture(chunks);
        fixture.released.store(0, Relaxed);
        let journaled = [1, REPLAYED_FROM, REPLAYED_FROM + 1].map(|at| Event::at(at, LARGE));
        fixture.publish(journaled.iter().map(Event::entry));
        let mut sent = Vec::new();
        fixture.released.store(1, Relaxed);
        sent_until_pending(&mut fixture, &mut sent, 1);

        fixture.released.store(1, Relaxed);
        sent_until_pending(&mut fixture, &mut sent, 1);
        let late = [REPLAYED_FROM - 1, REPLAYED_FROM + 2].map(|at| Event::at(at, SMALL));
        fixture.publish(late.iter().map(Event::entry));
        sent_until_pending(&mut fixture, &mut sent, usize::MAX);
        let live = [REPLAYED_FROM - 1, REPLAYED_FROM + 3].map(|at| Event::at(at, SMALL));
        fixture.publish(live.iter().map(Event::entry));
        sent_until_pending(&mut fixture, &mut sent, usize::MAX);

        let events: Vec<_> = plain_messages(sent.into()).iter().map(event_of).collect();
        assert_eq!(
            events,
            [
                (REPLAYED_FROM, b"first".to_vec()),
                (REPLAYED_FROM + 1, b"first".to_vec()),
                (REPLAYED_FROM + 2, b"second".to_vec()),
                (REPLAYED_FROM + 3, b"second".to_vec())
            ]
        );
    }

    #[test]
    fn a_later_request_on_a_live_stream_replaces_the_filters_and_replays_nothing_whatever_position_it_names()
     {
        let chunks = vec![
            framed([watching("first")]),
            framed([replaying_from(REPLAYED_FROM, "second")]),
        ];
        let mut fixture = fixture(chunks);
        let journaled = [1, REPLAYED_FROM, REPLAYED_FROM + 1].map(|at| Event::at(at, SMALL));
        fixture.publish(journaled.iter().map(Event::entry));
        let mut sent = Vec::new();
        sent_until_pending(&mut fixture, &mut sent, usize::MAX);
        fixture.publish(
            [Event::at(REPLAYED_FROM + 2, SMALL)]
                .iter()
                .map(Event::entry),
        );
        sent_until_pending(&mut fixture, &mut sent, usize::MAX);

        fixture.released.store(1, Relaxed);
        sent_until_pending(&mut fixture, &mut sent, usize::MAX);
        let live = [REPLAYED_FROM - 1, REPLAYED_FROM + 3].map(|at| Event::at(at, SMALL));
        fixture.publish(live.iter().map(Event::entry));
        sent_until_pending(&mut fixture, &mut sent, usize::MAX);

        let events: Vec<_> = plain_messages(sent.into()).iter().map(event_of).collect();
        assert_eq!(
            events,
            [
                (REPLAYED_FROM + 2, b"first".to_vec()),
                (REPLAYED_FROM - 1, b"second".to_vec()),
                (REPLAYED_FROM + 3, b"second".to_vec())
            ]
        );
    }

    #[test]
    fn a_stream_evicted_with_an_event_half_compressed_is_counted_as_a_stalled_reset() {
        let fixture = compressing(
            fixture_for(vec![framed([watching("all")])]),
            &[Event::at(1, LARGE)],
        );

        fixture.stalled.evictor().evict();
        drop(fixture.body);

        assert_eq!(fixture.subscribers.closes(), STALLED_CLOSES);
    }
}
