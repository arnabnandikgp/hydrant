mod rig;

use {
    super::{
        Forwarded, Key, Shape,
        forwarder::CHUNK,
        frame::{BODY_AT, BODY_BITS, Header, Kind, LINE, WORD, event_body, frame_bytes},
        reader::EMPTY_POLLS_PER_LIVENESS_CHECK,
    },
    hydrant::{
        Event, Received, Subscriber,
        journal::{Cause, Copied, Ended, Next, Parked, Source},
        wincode::{SchemaRead, SchemaWrite},
    },
    rig::{Got, Item, Landing, Rig, pattern},
};

const SIZES: [usize; 6] = [0, 1, 200, 4096, 65_536, 3 << 20];
const LARGEST: usize = 3 << 20;
const SMALL_PAYLOAD: usize = 200;
const SMALL_RING: usize = 1024;
const TINY: usize = 8;
const BURST: u64 = 10;
const MEGABYTE: usize = 1 << 20;
const CHUNKS: usize = 4;
const LAPS: usize = 6;
const FLOOD: u64 = 100;
const STALE_SEQ: u64 = 0;
const ABSURD_BODY: usize = u32::MAX as usize;
const BAD_KIND: u32 = 9;

fn small() -> Shape {
    let largest_frame = frame_bytes(event_body::<u64>(SMALL_PAYLOAD));
    Shape::new(SMALL_RING, largest_frame).unwrap()
}

#[test]
fn every_single_event_size_arrives_whole_with_its_fields_and_only_once() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole);
    for (meta, len) in SIZES.into_iter().enumerate() {
        rig.push(Item::event(meta as u64, len));
        assert_eq!(rig.forward(), Forwarded::Moved);

        let Next::Event(event) = rig.reader.next() else {
            panic!("an event of {len} bytes");
        };
        assert_eq!(
            (
                event.seq,
                event.horizon,
                event.position,
                *event.meta,
                event.len
            ),
            (
                meta as u64,
                meta as u64 + 1,
                meta as u64 + 2,
                meta as u64,
                len
            )
        );
        let mut out = Vec::new();
        assert_eq!(rig.reader.copy_into(0..len, &mut out), Copied::Whole);
        assert_eq!(out, pattern(meta as u64, len));
        assert_eq!(rig.reader.lend(0..len), Some(&out[..]));
        assert_eq!(rig.reader.lend(0..len + 1), None);
        let mut part = vec![0; len / 2];
        assert_eq!(
            rig.reader.copy(len / 2..len / 2 * 2, &mut part),
            Copied::Whole
        );
        assert_eq!(part, pattern(meta as u64, len)[len / 2..len / 2 * 2]);
        assert_eq!(rig.reader.copy_into(0..len + 1, &mut out), Copied::Refused);
        assert!(matches!(rig.reader.next(), Next::Idle));
    }
}

#[test]
fn each_event_of_a_burst_is_written_as_soon_as_it_is_staged() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole);
    for meta in 0..BURST {
        rig.push(Item::event(meta, meta as usize * 100));
    }

    assert_eq!(rig.forward(), Forwarded::Moved);

    let frames: Vec<_> = (0..BURST)
        .map(|meta| frame_bytes(event_body::<u64>(meta as usize * 100)))
        .collect();
    assert_eq!(rig.write_lens(), frames);
    let expected: Vec<_> = (0..BURST)
        .map(|meta| Got::event(meta, meta as usize * 100))
        .collect();
    assert_eq!(rig.drain(), expected);
}

#[test]
fn a_burst_written_frame_by_frame_is_delivered_as_each_frame_lands_whole() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Halves);
    let lens = [TINY, 100, 3000];
    for (meta, len) in lens.into_iter().enumerate() {
        rig.push(Item::event(meta as u64, len));
    }

    rig.forward();

    let frames = lens.map(|len| frame_bytes(event_body::<u64>(len)));
    assert_eq!(rig.write_lens(), frames);
    let expected: Vec<_> = lens
        .into_iter()
        .enumerate()
        .map(|(meta, len)| Got::event(meta as u64, len))
        .collect();
    assert_eq!(rig.drain(), []);
    rig.land_next();
    assert_eq!(rig.drain(), expected[..1]);
    rig.land_half_of_next();
    assert_eq!(rig.drain(), []);
    rig.land_rest();
    assert_eq!(rig.drain(), expected[1..]);
}

#[test]
fn a_frame_that_does_not_fit_before_the_ring_end_follows_a_wrap_at_every_fill_level() {
    for fill in 0..SMALL_RING / LINE {
        let mut rig = Rig::new(small(), Landing::Whole);
        for meta in 0..fill as u64 {
            rig.push(Item::event(meta, TINY));
        }
        assert_eq!(rig.pass().len(), fill);
        for meta in 0..LAPS as u64 * 4 {
            let len = [SMALL_PAYLOAD, TINY, SMALL_PAYLOAD / 2, 0][meta as usize % 4];
            rig.push(Item::event(meta, len));
            rig.forward();
            assert_eq!(rig.drain(), vec![Got::event(meta, len)], "fill {fill}");
        }
        assert!(rig.wraps() > 0, "fill {fill}");
    }
}

#[test]
fn a_burst_that_reaches_the_ring_end_continues_at_its_start_and_arrives_whole() {
    let mut rig = Rig::new(small(), Landing::Halves);
    for meta in 0..12 {
        rig.push(Item::event(meta, TINY));
    }
    rig.forward();
    rig.land_rest();
    rig.drain();
    let (before, end) = (rig.writes(), rig.last_write_at());
    for meta in 0..6 {
        rig.push(Item::event(meta, TINY));
    }

    rig.forward();

    assert_eq!(rig.writes() - before, 6);
    assert!(rig.last_write_at() < end);
    rig.land_rest();
    assert_eq!(
        rig.drain(),
        (0..6)
            .map(|meta| Got::event(meta, TINY))
            .collect::<Vec<_>>()
    );
}

#[test]
fn a_slow_reader_holds_the_writer_back_and_loses_nothing() {
    let mut rig = Rig::new(small(), Landing::Whole);
    for meta in 0..FLOOD {
        rig.push(Item::event(meta, meta as usize % SMALL_PAYLOAD));
    }
    let (mut delivered, mut withheld) = (Vec::new(), 0);

    loop {
        while rig.forward() == Forwarded::Moved {}
        let queued = rig.queued();
        if rig.forward() == Forwarded::Withheld {
            withheld += 1;
            assert_eq!(rig.queued(), queued);
        }
        let got = rig.drain();
        if got.is_empty() {
            break;
        }
        delivered.extend(got);
    }

    let expected: Vec<_> = (0..FLOOD)
        .map(|meta| Got::event(meta, meta as usize % SMALL_PAYLOAD))
        .collect();
    assert!(withheld > 1);
    assert_eq!(delivered, expected);
}

#[test]
fn gaps_laps_and_the_end_are_forwarded_and_nothing_is_pulled_after_the_end() {
    let mut rig = Rig::new(small(), Landing::Whole);
    let dropped = Cause::Dropped { lane: 3, events: 9 };
    rig.push(Item::Gap(dropped, 77));
    rig.push(Item::Gap(Cause::Torn { lane: 2 }, 78));
    rig.push(Item::Lapped(88));
    rig.push(Item::Ended(Ended::Shutdown));
    rig.push(Item::event(1, TINY));

    assert_eq!(rig.forward(), Forwarded::Ended);
    assert_eq!(rig.forward(), Forwarded::Ended);

    assert_eq!(rig.queued(), 1);
    assert_eq!(
        rig.drain(),
        vec![
            Got::Gap(dropped, 77),
            Got::Gap(Cause::Torn { lane: 2 }, 78),
            Got::Lapped(88),
            Got::Ended(Ended::Shutdown)
        ]
    );
    assert!(matches!(rig.reader.next(), Next::Ended(Ended::Shutdown)));
}

#[test]
fn a_gone_source_ends_the_reader_as_gone() {
    let mut rig = Rig::new(small(), Landing::Whole);
    rig.push(Item::event(1, TINY));
    rig.push(Item::Gone);

    assert_eq!(rig.forward(), Forwarded::Ended);

    assert_eq!(rig.drain(), vec![Got::event(1, TINY), Got::Gone]);
}

#[test]
fn an_event_the_journal_lapped_during_the_copy_is_skipped() {
    let mut rig = Rig::new(small(), Landing::Whole);
    rig.push(Item::event(1, TINY));
    rig.push(Item::Event {
        meta: 2,
        len: SMALL_PAYLOAD,
        copied: Copied::Lapped,
    });
    rig.push(Item::event(3, TINY));

    rig.forward();

    assert_eq!(rig.drain(), vec![Got::event(1, TINY), Got::event(3, TINY)]);
}

#[test]
fn a_large_event_goes_out_one_write_per_chunk_with_the_tail_seal_in_the_last() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole);
    let len = CHUNKS * CHUNK + 1;
    rig.push(Item::event(1, len));

    rig.forward();

    let head = BODY_AT + event_body::<u64>(0);
    let frame = frame_bytes(event_body::<u64>(len));
    let mut lens = vec![head + CHUNK];
    lens.extend([CHUNK; CHUNKS - 1]);
    lens.push(frame - head - CHUNKS * CHUNK);
    assert_eq!(rig.write_lens(), lens);
    assert!(lens[CHUNKS] > WORD);
    assert_eq!(rig.drain(), vec![Got::event(1, len)]);
}

#[test]
fn a_large_event_torn_after_its_first_chunks_were_written_is_stepped_over_whole() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Halves);
    rig.push(Item::event(0, TINY));
    rig.push(Item::Torn {
        meta: 1,
        len: CHUNKS * CHUNK,
        whole_until: 2 * CHUNK,
    });
    rig.push(Item::event(2, TINY));

    assert_eq!(rig.forward(), Forwarded::Moved);
    assert_eq!(rig.writes(), 3);
    rig.land_rest();
    assert_eq!(rig.drain(), vec![Got::event(0, TINY)]);

    assert_eq!(rig.forward(), Forwarded::Moved);
    let tiny = frame_bytes(event_body::<u64>(TINY));
    assert_eq!(rig.write_lens()[3..], [LINE, tiny]);
    assert_eq!(rig.drain(), []);
    rig.land_rest();
    rig.push(Item::event(3, TINY));
    rig.forward();
    rig.land_rest();
    assert_eq!(rig.drain(), vec![Got::event(2, TINY), Got::event(3, TINY)]);
}

#[test]
fn the_consumed_count_moves_only_when_the_next_frame_is_asked_for() {
    let mut rig = Rig::new(small(), Landing::Whole);
    rig.push(Item::event(1, TINY));
    rig.push(Item::event(2, SMALL_PAYLOAD));
    rig.forward();
    let first = frame_bytes(event_body::<u64>(TINY)) as u64;
    let second = frame_bytes(event_body::<u64>(SMALL_PAYLOAD)) as u64;

    assert!(matches!(rig.reader.next(), Next::Event(_)));
    assert_eq!(rig.consumed(), 0);
    assert!(matches!(rig.reader.next(), Next::Event(_)));
    assert_eq!(rig.consumed(), first);
    assert!(matches!(rig.reader.next(), Next::Idle));
    assert_eq!(rig.consumed(), first + second);
}

#[test]
fn a_frame_half_landed_is_not_delivered_and_its_staging_is_kept_until_it_completes() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Halves);
    rig.push(Item::event(1, MEGABYTE));

    assert_eq!(rig.forward(), Forwarded::Moved);
    assert!(matches!(rig.reader.next(), Next::Idle));
    rig.push(Item::event(2, MEGABYTE));
    assert_eq!(rig.forward(), Forwarded::Moved);
    rig.push(Item::event(3, MEGABYTE));
    assert_eq!(rig.forward(), Forwarded::Withheld);
    assert!(matches!(rig.reader.next(), Next::Idle));

    rig.land_rest();
    assert_eq!(
        rig.drain(),
        vec![Got::event(1, MEGABYTE), Got::event(2, MEGABYTE)]
    );
    assert_eq!(rig.forward(), Forwarded::Moved);
    rig.land_rest();
    assert_eq!(rig.drain(), vec![Got::event(3, MEGABYTE)]);
}

#[test]
fn a_head_under_another_key_an_absurd_length_or_an_unkeyed_seal_is_never_delivered() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole);
    let other = Key::from_bits(rig.key.bits() ^ 1).unwrap();
    let frame = frame_bytes(event_body::<u64>(TINY));

    rig.plant(
        0,
        other.seal(0),
        Header::word(Kind::Event, event_body::<u64>(TINY)),
        frame,
    );
    assert!(matches!(rig.reader.next(), Next::Idle));
    rig.plant(
        0,
        STALE_SEQ,
        Header::word(Kind::Event, event_body::<u64>(TINY)),
        frame,
    );
    assert!(matches!(rig.reader.next(), Next::Idle));
    rig.plant_head(0, rig.key.seal(0), Header::word(Kind::Event, ABSURD_BODY));
    assert!(matches!(rig.reader.next(), Next::Idle));
    assert!(matches!(rig.reader.next(), Next::Idle));
}

#[test]
fn a_sealed_frame_of_an_unknown_kind_or_a_bad_body_ends_the_stream() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole);
    let header = (u64::from(BAD_KIND) << BODY_BITS) | TINY as u64;
    rig.plant(0, rig.key.seal(0), header, frame_bytes(TINY));
    assert!(matches!(rig.reader.next(), Next::Gone));
    assert!(matches!(rig.reader.next(), Next::Gone));

    let mut rig: Rig = Rig::new(small(), Landing::Whole);
    rig.plant(
        0,
        rig.key.seal(0),
        Header::word(Kind::Gap, TINY),
        frame_bytes(TINY),
    );
    assert!(matches!(rig.reader.next(), Next::Gone));
}

#[test]
fn a_frame_left_from_an_earlier_lap_is_not_taken_for_the_next_one() {
    let mut rig = Rig::new(small(), Landing::Whole);
    let frame = frame_bytes(event_body::<u64>(TINY));
    rig.push(Item::event(0, TINY));
    rig.forward();
    let old = rig.snapshot(0, frame);
    rig.drain();
    for meta in 1..(SMALL_RING / frame) as u64 {
        rig.push(Item::event(meta, TINY));
    }
    assert_eq!(rig.pass().len(), SMALL_RING / frame - 1);

    rig.restore(0, &old);

    assert!(matches!(rig.reader.next(), Next::Idle));
    rig.push(Item::event(99, TINY));
    rig.forward();
    assert_eq!(rig.drain(), vec![Got::event(99, TINY)]);
}

#[test]
fn park_wakes_on_a_landed_frame_and_otherwise_reports_the_liveness() {
    let mut rig = Rig::new(small(), Landing::Whole);
    assert_eq!(rig.reader.park(), Parked::TimedOut);
    rig.push(Item::event(1, TINY));
    rig.forward();
    assert_eq!(rig.reader.park(), Parked::Woken);

    let mut gone: Rig = Rig::new_gone(small());
    assert_eq!(gone.reader.park(), Parked::Gone);
    assert!(matches!(gone.reader.next(), Next::Gone));
    assert_eq!(gone.reader.park(), Parked::Gone);
}

#[test]
fn an_idle_reader_asks_the_liveness_only_once_per_run_of_empty_polls() {
    let mut gone: Rig = Rig::new_gone(small());
    let polls = (0..EMPTY_POLLS_PER_LIVENESS_CHECK)
        .take_while(|_| matches!(gone.reader.next(), Next::Idle))
        .count();

    assert_eq!(polls as u32, EMPTY_POLLS_PER_LIVENESS_CHECK - 1);
    assert!(matches!(gone.reader.next(), Next::Gone));
}

#[test]
fn the_consumed_count_is_stored_only_when_it_moved() {
    let mut rig = Rig::new(small(), Landing::Whole);
    rig.push(Item::event(1, TINY));
    rig.forward();
    assert!(matches!(rig.reader.next(), Next::Event(_)));
    assert!(matches!(rig.reader.next(), Next::Idle));
    let consumed = rig.consumed();

    rig.scribble_consumed(STALE_SEQ);
    assert!(matches!(rig.reader.next(), Next::Idle));

    assert!(consumed > 0);
    assert_eq!(rig.consumed(), STALE_SEQ);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, SchemaRead, SchemaWrite)]
#[wincode(crate = "hydrant::wincode")]
#[repr(C)]
struct Tick {
    id: u64,
}

impl Event for Tick {
    const STREAM: &str = "test.landing";
    const MAX_PAYLOAD: usize = SMALL_PAYLOAD;

    fn position(&self) -> u64 {
        self.id
    }
}

// SAFETY: a repr(C) struct of one integer holds no pointer and is valid for every bit pattern
unsafe impl hydrant::journal::Plain for Tick {}

#[test]
fn a_subscriber_over_a_landing_reader_receives_what_was_forwarded() {
    let mut rig = Rig::<Tick>::new(small(), Landing::Whole);
    rig.push(Item::Event {
        meta: Tick { id: 5 },
        len: TINY,
        copied: Copied::Whole,
    });
    rig.push(Item::Gap(Cause::Reconnected, 6));
    rig.push(Item::Ended(Ended::SourceExhausted));
    rig.forward();
    let mut subscriber = Subscriber::<Tick, _>::over(rig.reader);

    let Received::Event { header, payload } = subscriber.next() else {
        panic!("an event");
    };
    assert_eq!((header, payload), (Tick { id: 5 }, &pattern(5, TINY)[..]));
    assert!(matches!(
        subscriber.next(),
        Received::Gap {
            cause: Cause::Reconnected,
            resume: 6
        }
    ));
    assert!(matches!(subscriber.next(), Received::Ended));
}
