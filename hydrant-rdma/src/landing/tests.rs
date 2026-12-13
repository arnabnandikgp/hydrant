mod passes;
mod rig;
mod traced;

use {
    super::{
        Key, LINE, LandingReader, Liveness, Parting, Shape, Turned,
        fanout::CHUNK,
        frame::{
            ADVANCE_AT, BODY_AT, BODY_BITS, Header, Kind, NEXT_SEQ_AT, TRAILER, WORD, event_body,
            frame_bytes, line,
        },
        reader::{
            EMPTY_POLLS_PER_LIVENESS_CHECK, RECHECK_AT_LEAST, RECHECK_PER_LINE, STEPS_PER_NEXT,
            UNSETTLED_FOR,
        },
        stream::Stream,
        sum::Seed,
    },
    hydrant::{
        Event, Received, Subscriber,
        journal::{Cause, Copied, Ended, Next, Parked, Plain, Source},
        wincode::{SchemaRead, SchemaWrite},
    },
    rig::{Got, Item, Landing, Rig, Sent, horizon_of, pattern, position_of},
    std::{
        cell::{Cell, RefCell},
        ops::Range,
        thread,
        time::{Duration, Instant},
    },
};

const SIZES: [usize; 6] = [0, 1, 200, 4096, CHUNK, LARGEST];
const LARGEST: usize = if cfg!(miri) { 32 << 10 } else { 3 << 20 };
const SMALL_PAYLOAD: usize = 200;
const SMALL_RING: usize = 2048;
const TINY: usize = 8;
const BURST: u64 = 10;
const BIG: usize = if cfg!(miri) { 8 << 10 } else { 1 << 20 };
const CHUNKS: usize = 4;
const LAPS: usize = 8;
const FLOOD: u64 = 100;
const STALE_SEQ: u64 = 0;
const ABSURD_BODY: usize = u32::MAX as usize;
const BAD_KIND: u32 = 9;
const READER_COUNTS: [usize; 4] = [1, 2, 5, if cfg!(miri) { 9 } else { 300 }];
const SCRIPTED: u64 = 24;
const JOIN_ORDERS: [[u64; 3]; 5] = [[0, 0, 0], [0, 3, 7], [7, 3, 0], [2, 2, 9], [11, 0, 5]];
const LAND_ALL_EVERY: u64 = 3;
const FUZZ_ROUNDS: u64 = if cfg!(miri) { 40 } else { 3000 };
const FUZZ_NEXTS: usize = 8;
const FUZZ_KINDS: u64 = 8;
const FUZZ_SEED: u64 = 0x9E37_79B9_7F4A_7C15;
const BEHIND_SEQ: u64 = 2;
const AHEAD_SEQ: u64 = 5;
const COALESCED: u64 = 6;
const A_MINUTE: Duration = Duration::from_secs(60);
const DEAD: usize = 1;
const SHORT_GRACE: Duration = Duration::from_millis(if cfg!(miri) { 1000 } else { 20 });
const MANY_GONE: usize = if cfg!(miri) { 9 } else { 300 };
const DIES_AT: [u64; 3] = [0, 4, 8];
const PENDING: usize = 0;
const CHOKED: usize = 2;
const TAKING: [usize; 3] = [PENDING, 1, CHOKED];
const NEVER_CONSUMES: usize = 3;
const QUIET_READERS: [usize; 2] = [1, if cfg!(miri) { 12 } else { 1000 }];
/// Miri tries every eighth fill level, which keeps two at which a stop meets a jump.
const FILL_STEP: usize = if cfg!(miri) { 8 } else { 1 };
const DUE_TOGETHER: usize = 2;
const LONE_BURST: u64 = 2;
const LONGEST_WRITE: usize = 7 * LINE;
const STAGED: [usize; 5] = [0, 1, 200, 4096, 20_000];
const PIECES: [usize; 6] = [1, 63, 64, 500, 4096, 10_001];
const CHOKED_LANE: usize = 0;
const FILLING: u64 = 5;
const LAPPING: u64 = 8;
const SLOW_LINES: usize = 1024;
const A_MOMENT: Duration = Duration::from_nanos(1);
const SETTLED_TURNS: usize = 8;

fn small() -> Shape {
    let largest_frame = frame_bytes(event_body::<u64>(SMALL_PAYLOAD));
    Shape::new(SMALL_RING, largest_frame).unwrap()
}

fn tiny_frame() -> usize {
    frame_bytes(event_body::<u64>(TINY))
}

fn small_len(meta: u64) -> usize {
    [SMALL_PAYLOAD, TINY, SMALL_PAYLOAD / 2, 0][meta as usize % 4]
}

fn events(metas: impl IntoIterator<Item = u64>, len: impl Fn(u64) -> usize) -> Vec<Got<u64>> {
    metas
        .into_iter()
        .map(|meta| Got::event(meta, len(meta)))
        .collect()
}

#[test]
fn every_single_event_size_arrives_whole_with_its_fields_and_only_once() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole, 1);
    for (meta, len) in SIZES.into_iter().enumerate() {
        rig.push(Item::event(meta as u64, len));
        rig.settle(&[]);

        let reader = rig.reader(0);
        let Next::Event(event) = reader.next() else {
            panic!("an event of {len} bytes");
        };
        let meta = meta as u64;
        assert_eq!(
            (
                event.seq,
                event.horizon,
                event.position,
                *event.meta,
                event.len
            ),
            (meta, meta + 1, meta + 2, meta, len)
        );
        let mut out = Vec::new();
        assert_eq!(reader.copy_into(0..len, &mut out), Copied::Whole);
        assert_eq!(out, pattern(meta, len));
        assert_eq!(reader.lend(0..len), Some(&pattern(meta, len)[..]));
        assert_eq!(reader.lend(0..len + 1), None);
        let mut part = vec![0; len / 2];
        assert_eq!(reader.copy(len / 2..len / 2 * 2, &mut part), Copied::Whole);
        assert_eq!(part, pattern(meta, len)[len / 2..len / 2 * 2]);
        assert_eq!(reader.copy_into(0..len + 1, &mut out), Copied::Refused);
        assert!(matches!(reader.next(), Next::Idle));
    }
}

#[test]
fn a_reader_first_receives_a_jump_and_then_a_burst_in_one_write() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole, DUE_TOGETHER);
    for meta in 0..BURST {
        rig.push(Item::event(meta, meta as usize * 100));
    }

    assert_eq!(rig.turn(), Turned::Moved);

    let frames: usize = (0..BURST)
        .map(|meta| frame_bytes(event_body::<u64>(meta as usize * 100)))
        .sum();
    let posts = rig.posts(0);
    assert_eq!(posts[0].sent, Sent::Line(Some(Kind::Jump)));
    assert_eq!((posts[0].at, posts[1].at), (0, LINE as u64));
    assert_eq!(rig.data_lens(0), [frames]);
    assert_eq!(rig.drain(0), events(0..BURST, |meta| meta as usize * 100));
}

#[test]
fn a_burst_longer_than_one_write_may_carry_goes_out_in_whole_lines_of_at_most_that() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole, 0);
    rig.carry_at_most(LONGEST_WRITE + WORD);
    for _ in 0..DUE_TOGETHER {
        rig.join();
    }
    for meta in 0..BURST {
        rig.push(Item::event(meta, meta as usize * 100));
    }

    let got = rig.settle(&[0, 1]);

    let frames: usize = (0..BURST)
        .map(|meta| frame_bytes(event_body::<u64>(meta as usize * 100)))
        .sum();
    let ragged = frames % LONGEST_WRITE;
    assert!(
        ragged > 0,
        "the burst ends in a write shorter than the most"
    );
    let mut lens = vec![LONGEST_WRITE; frames / LONGEST_WRITE];
    lens.push(ragged);
    for (lane, got) in got.iter().enumerate() {
        assert_eq!(rig.data_lens(lane), lens);
        assert_eq!(*got, events(0..BURST, |meta| meta as usize * 100));
    }
}

#[test]
fn an_event_of_several_chunks_goes_out_in_order_in_whole_lines_of_at_most_one_write() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole, 0);
    rig.carry_at_most(LONGEST_WRITE + WORD);
    rig.join();
    let len = CHUNKS * CHUNK;
    rig.push(Item::event(1, len));

    let got = rig.settle(&[0]);

    let data: Vec<_> = rig
        .posts(0)
        .into_iter()
        .filter(|post| post.sent == Sent::Data)
        .collect();
    let frame = frame_bytes(event_body::<u64>(len));
    assert!(
        data.iter()
            .all(|post| post.len <= LONGEST_WRITE && post.len.is_multiple_of(LINE))
    );
    assert!(
        data.windows(2)
            .all(|pair| pair[1].at == pair[0].at + pair[0].len as u64)
    );
    assert_eq!(data.iter().map(|post| post.len).sum::<usize>(), frame);
    assert_eq!(got, [vec![Got::event(1, len)]]);
}

#[test]
fn a_lone_due_reader_gets_one_write_per_staged_item_and_readers_due_together_one_per_burst() {
    for (readers, writes) in [
        (1, vec![tiny_frame(); LONE_BURST as usize]),
        (DUE_TOGETHER, vec![LONE_BURST as usize * tiny_frame()]),
    ] {
        let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole, readers);
        for meta in 0..LONE_BURST {
            rig.push(Item::event(meta, TINY));
        }

        assert_eq!(rig.turn(), Turned::Moved);

        for lane in 0..readers {
            assert_eq!(rig.data_lens(lane), writes, "{readers} readers");
            assert_eq!(rig.drain(lane), events(0..LONE_BURST, |_| TINY));
        }
    }
}

#[test]
fn a_half_landed_batch_delivers_only_the_frames_that_landed_whole() {
    let mut rig = Rig::new(
        Shape::offered::<u64>(LARGEST),
        Landing::Halves,
        DUE_TOGETHER,
    );
    let lens = [TINY, 100, 3000];
    for (meta, len) in lens.into_iter().enumerate() {
        rig.push(Item::event(meta as u64, len));
    }

    rig.turn();

    let expected = events(0..lens.len() as u64, |meta| lens[meta as usize]);
    assert_eq!(rig.drain(0), expected[..2]);
    rig.land_half_of_next();
    assert_eq!(rig.drain(0), []);
    rig.land_rest();
    assert_eq!(rig.drain(0), expected[2..]);
}

#[test]
fn a_frame_that_does_not_fit_before_the_ring_end_follows_a_jump_at_every_fill_level() {
    for fill in (0..SMALL_RING / LINE).step_by(FILL_STEP) {
        let mut rig = Rig::new(small(), Landing::Whole, 1);
        for meta in 0..fill as u64 {
            rig.push(Item::event(meta, TINY));
        }
        assert_eq!(rig.settle(&[0])[0].len(), fill);
        for meta in 0..LAPS as u64 * 4 {
            rig.push(Item::event(meta, small_len(meta)));
            assert_eq!(
                rig.settle(&[0]),
                [vec![Got::event(meta, small_len(meta))]],
                "fill {fill}"
            );
        }
        assert!(rig.jumps(0) > 1, "fill {fill}");
    }
}

#[test]
fn a_reader_that_never_consumes_delays_no_other_reader_and_is_told_lapped_when_it_resumes() {
    let mut rig = Rig::new(small(), Landing::Whole, 2);
    let mut fast = Vec::new();
    for meta in 0..FLOOD {
        rig.push(Item::event(meta, TINY));
        assert_eq!(rig.turn(), Turned::Moved);
        assert_eq!(rig.queued(), 0, "the source is never withheld");
        fast.extend(rig.drain(0));
    }
    assert_eq!(fast, events(0..FLOOD, |_| TINY));

    let stalled = rig.drain(1);
    let kept = stalled.len();
    assert!(kept > 0 && kept < (SMALL_RING / tiny_frame()));
    assert_eq!(stalled, events(0..kept as u64, |_| TINY));
    rig.settle(&[0]);
    assert_eq!(
        rig.drain(1),
        [
            Got::Lapped(Some(position_of(FLOOD - 1))),
            Got::event(FLOOD - 1, TINY)
        ]
    );
    rig.push(Item::event(FLOOD, TINY));
    let got = rig.settle(&[0, 1]);
    assert_eq!(got, [events([FLOOD], |_| TINY), events([FLOOD], |_| TINY)]);
    assert!(rig.tally().lapped >= 1);
    assert_eq!(rig.tally().dropped, 0);
}

#[test]
fn a_lapped_reader_restarts_at_an_event_whose_position_its_lap_carries() {
    let mut rig = Rig::new(small(), Landing::Whole, 2);
    for meta in 0..FLOOD {
        rig.push(Item::event(meta, TINY));
        rig.turn();
        rig.drain(0);
    }
    let kept = rig.drain(1).len();
    rig.settle(&[0]);
    for meta in FLOOD..2 * FLOOD {
        rig.push(Item::event(meta, TINY));
        rig.turn();
        rig.drain(0);
    }
    rig.settle(&[0]);

    let got = rig.drain(1);
    let Got::Lapped(resume) = got[0] else {
        panic!("a lap first, after {kept} events: {got:?}");
    };
    let Got::Event { position, .. } = got[1] else {
        panic!("an event after the lap: {got:?}");
    };
    assert_eq!(resume, Some(position));
}

#[test]
fn a_write_still_in_flight_holds_back_the_source_until_it_lands_and_drops_no_reader() {
    let mut rig = Rig::new(small(), Landing::Whole, 2);
    rig.set_landing(1, Landing::Halves);
    rig.set_grace(1, A_MINUTE);
    let mut fast = Vec::new();
    for meta in 0..FLOOD {
        rig.push(Item::event(meta, TINY));
    }

    for _ in 0..FLOOD {
        rig.turn();
        fast.extend(rig.drain(0));
    }
    let held = rig.queued();
    rig.set_landing(1, Landing::Whole);
    rig.land_rest();
    fast.extend(rig.settle(&[0]).remove(0));

    assert!(
        held > 0,
        "the source waits while staging is still being sent"
    );
    assert_eq!(fast, events(0..FLOOD, |_| TINY));
    assert!(!rig.closed(1));
    assert_eq!(rig.served(), 2);
    assert_eq!(rig.tally().dropped, 0);
}

#[test]
fn a_reader_whose_write_never_lands_holds_back_the_source_only_for_its_grace() {
    let mut rig = Rig::new(small(), Landing::Whole, 3);
    rig.set_landing(DEAD, Landing::Halves);
    rig.set_grace(DEAD, A_MINUTE);
    let mut alive = [Vec::new(), Vec::new()];
    for meta in 0..FLOOD {
        rig.push(Item::event(meta, TINY));
    }

    for _ in 0..FLOOD {
        rig.turn();
        alive[0].extend(rig.drain(0));
        alive[1].extend(rig.drain(2));
    }
    let pulls = rig.pulls();
    rig.turn();

    assert!(rig.queued() > 0, "the source waits within the grace");
    assert_eq!(rig.pulls(), pulls);
    assert!(!rig.closed(DEAD));
    assert_eq!((rig.served(), rig.tally().dropped), (3, 0));

    rig.set_grace(DEAD, Duration::ZERO);
    rig.turn();
    let late = rig.join();
    let mut got = rig.settle(&[0, 2, late]).into_iter();
    alive[0].extend(got.next().unwrap());
    alive[1].extend(got.next().unwrap());

    assert_eq!(rig.parting(DEAD), Some(Parting::Cut));
    assert!(!rig.closed(late));
    assert_eq!(rig.queued(), 0);
    assert_eq!((rig.served(), rig.tally().dropped), (3, 1));
    for got in alive {
        assert_eq!(got, events(0..FLOOD, |_| TINY));
    }
}

fn flood_with_dead(rig: &mut Rig, dead: &[usize], dies_at: &[u64]) -> Vec<Got<u64>> {
    let mut survivor = Vec::new();
    for meta in 0..FLOOD {
        for (lane, _) in dead.iter().zip(dies_at).filter(|(_, at)| **at == meta) {
            rig.set_landing(*lane, Landing::Halves);
        }
        rig.push(Item::event(meta, TINY));
        rig.turn();
        survivor.extend(rig.drain(0));
    }
    survivor
}

#[test]
fn readers_reported_gone_together_free_the_source_on_the_next_turn_without_waiting_a_grace() {
    let mut rig = Rig::new(small(), Landing::Whole, MANY_GONE + 1);
    let gone: Vec<usize> = (1..=MANY_GONE).collect();
    for lane in &gone {
        rig.set_grace(*lane, A_MINUTE);
    }
    let mut survivor = flood_with_dead(&mut rig, &gone, &[0; MANY_GONE]);
    let pulls = rig.pulls();
    assert!(
        rig.queued() > 0,
        "the source waits for the readers that stopped"
    );

    for lane in &gone {
        rig.leave(*lane);
    }
    rig.turn();
    let resumed = rig.pulls();
    survivor.extend(rig.settle(&[0]).remove(0));

    assert!(resumed > pulls);
    assert_eq!(survivor, events(0..FLOOD, |_| TINY));
    assert!(
        gone.iter()
            .all(|lane| rig.parting(*lane) == Some(Parting::Parted))
    );
    assert_eq!((rig.served(), rig.tally().dropped), (1, 0));
}

#[test]
fn a_closed_reader_keeps_the_staging_its_writes_read_until_the_wire_releases_it() {
    let mut rig = Rig::new(small(), Landing::Whole, 2);
    rig.set_grace(DEAD, A_MINUTE);
    let mut survivor = flood_with_dead(&mut rig, &[DEAD], &[0]);
    rig.hold_releases();

    rig.leave(DEAD);
    let pulls = rig.pulls();
    survivor.extend(rig.settle(&[0]).remove(0));
    let held = rig.pulls() == pulls;
    rig.release_closed();
    survivor.extend(rig.settle(&[0]).remove(0));

    assert!(held, "the source waits until the closed reader is released");
    assert_eq!(survivor, events(0..FLOOD, |_| TINY));
    assert_eq!(rig.served(), 1);
}

#[test]
fn a_fan_out_whose_only_reader_left_is_not_vacant_until_the_wire_releases_it() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    rig.hold_releases();

    rig.leave(0);
    rig.turn();
    let held = (rig.served(), rig.fenced(), rig.vacant());
    rig.release_closed();
    rig.turn();

    assert_eq!(held, (0, true, false));
    assert_eq!((rig.fenced(), rig.vacant()), (false, true));
}

#[test]
fn parting_closes_every_reader_uncounted_and_leaves_the_fan_out_vacant_once_all_are_released() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, DIES_AT.len());
    rig.hold_releases();

    rig.part();
    rig.turn();
    let held = (rig.served(), rig.fenced(), rig.vacant());
    rig.release_closed();
    rig.turn();

    assert!((0..DIES_AT.len()).all(|lane| rig.parting(lane) == Some(Parting::Parted)));
    assert_eq!(held, (0, true, false));
    assert_eq!((rig.vacant(), rig.tally().dropped), (true, 0));
}

#[test]
fn a_dropped_fan_out_drops_its_readers_before_the_wire_and_the_wire_before_the_staging() {
    let log = traced::Log::default();
    let mut fanout = traced::fanout(&log, small());
    for _ in 0..DUE_TOGETHER {
        fanout.adopt(traced::Noted::new("reader", &log)).unwrap();
    }

    drop(fanout);

    assert_eq!(*log.borrow(), ["reader", "reader", "wire", "staging"]);
}

#[test]
fn readers_that_stop_acknowledging_at_different_points_are_cut_on_one_clock() {
    let mut rig = Rig::new(small(), Landing::Whole, DIES_AT.len() + 1);
    let dead: Vec<usize> = (1..=DIES_AT.len()).collect();
    for lane in &dead {
        rig.set_grace(*lane, SHORT_GRACE);
    }
    let mut survivor = flood_with_dead(&mut rig, &dead, &DIES_AT);
    assert!(rig.queued() > 0, "the source waits within the grace");

    thread::sleep(SHORT_GRACE);
    let cutting = Instant::now();
    survivor.extend(rig.settle(&[0]).remove(0));
    let cut_within = cutting.elapsed();

    assert_eq!(survivor, events(0..FLOOD, |_| TINY));
    assert!(dead.iter().all(|lane| rig.closed(*lane)));
    assert_eq!(rig.tally().dropped, DIES_AT.len() as u64);
    // Under Miri the settling alone runs longer than a grace, so its clock says nothing about how many graces were waited.
    assert!(cfg!(miri) || cut_within < SHORT_GRACE, "{cut_within:?}");
}

#[test]
fn a_fan_out_is_in_flight_while_the_wire_owes_a_reader_a_write_or_the_read_of_what_it_consumed() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    rig.hold_completions();
    rig.push(Item::event(0, TINY));
    rig.turn();
    let writing = rig.in_flight();
    rig.release_completions();
    let mut got = rig.settle(&[0]).remove(0);
    let heard = rig.in_flight();
    let overfill = (SMALL_RING / tiny_frame()) as u64 + 2;
    for meta in 1..=overfill {
        rig.push(Item::event(meta, TINY));
    }
    for _ in 0..SETTLED_TURNS {
        rig.turn();
    }
    let asking = rig.in_flight();
    got.extend(rig.settle(&[0]).remove(0));
    let consumed = rig.in_flight();

    assert!(writing && !heard, "{writing} {heard}");
    assert!(asking && !consumed, "{asking} {consumed}");
    assert_eq!(got, events(0..=overfill, |_| TINY));
}

#[test]
fn a_full_send_queue_coalesces_into_one_write_next_turn() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    rig.hold_completions();
    let mut meta = 0;
    while rig.data_lens(0).len() < 3 {
        rig.push(Item::event(meta, TINY));
        rig.turn();
        meta += 1;
    }
    let written = rig.data_lens(0).len();
    for _ in 0..COALESCED {
        rig.push(Item::event(meta, TINY));
        rig.turn();
        meta += 1;
    }
    assert_eq!(rig.data_lens(0).len(), written);

    rig.release_completions();
    rig.turn();

    assert_eq!(
        rig.data_lens(0)[written..],
        [COALESCED as usize * tiny_frame()]
    );
    let mut got = rig.settle(&[0]).remove(0);
    let written = rig.data_lens(0).len();
    rig.choke(0);
    for _ in 0..COALESCED {
        rig.push(Item::event(meta, TINY));
        rig.turn();
        meta += 1;
    }
    rig.unchoke(0);
    rig.turn();
    assert_eq!(
        rig.data_lens(0)[written..],
        [COALESCED as usize * tiny_frame()]
    );
    got.extend(rig.settle(&[0]).remove(0));
    assert_eq!(got, events(0..meta, |_| TINY));
}

#[test]
fn every_reader_delivers_the_scripted_events_from_its_join_point_once_and_in_order() {
    for order in JOIN_ORDERS {
        let mut rig = Rig::new(small(), Landing::Halves, 0);
        let mut got: Vec<Vec<Got<u64>>> = Vec::new();
        for step in 0..SCRIPTED {
            for _ in order.iter().filter(|joins| **joins == step) {
                rig.join();
                got.push(Vec::new());
            }
            rig.push(Item::event(step, small_len(step)));
            rig.turn();
            if rig.pending() > 0 {
                rig.land_half_of_next();
            }
            if step % LAND_ALL_EVERY == 0 {
                rig.land_rest();
            }
            for (lane, into) in got.iter_mut().enumerate() {
                into.extend(rig.drain(lane));
            }
        }
        let lanes: Vec<_> = (0..got.len()).collect();
        for lane in &lanes {
            rig.set_landing(*lane, Landing::Whole);
        }
        rig.land_rest();
        for (into, rest) in got.iter_mut().zip(rig.settle(&lanes)) {
            into.extend(rest);
        }

        let mut joins = order;
        joins.sort();
        for (lane, from) in joins.into_iter().enumerate() {
            assert_eq!(got[lane], events(from..SCRIPTED, small_len), "{order:?}");
        }
    }
}

#[test]
fn one_read_of_the_source_serves_every_reader() {
    for readers in READER_COUNTS {
        let mut rig = Rig::new(small(), Landing::Whole, readers);
        for meta in 0..SCRIPTED {
            rig.push(Item::event(meta, small_len(meta)));
        }

        let lanes: Vec<_> = (0..readers).collect();
        let got = rig.settle(&lanes);

        assert!(got.iter().all(|got| *got == events(0..SCRIPTED, small_len)));
        assert_eq!(rig.pulls(), SCRIPTED as usize);
        assert_eq!(rig.copies(), SCRIPTED as usize);
    }
}

#[test]
fn a_turn_after_every_reader_caught_up_visits_no_reader_and_new_work_visits_only_readers_with_work()
{
    for readers in QUIET_READERS {
        let mut rig = Rig::new(small(), Landing::Whole, readers);
        for meta in 0..SCRIPTED {
            rig.push(Item::event(meta, small_len(meta)));
        }
        let lanes: Vec<_> = (0..readers).collect();
        rig.settle(&lanes);
        let posted: usize = lanes.iter().map(|lane| rig.posts(*lane).len()).sum();

        assert_eq!(rig.due(), 0, "{readers}");
        assert_eq!(rig.turn(), Turned::Idle);
        assert_eq!(rig.due(), 0, "{readers}");
        let still: usize = lanes.iter().map(|lane| rig.posts(*lane).len()).sum();
        assert_eq!(still, posted);

        rig.choke(CHOKED_LANE);
        rig.push(Item::event(SCRIPTED, TINY));
        rig.turn();
        assert_eq!(rig.due(), 1, "{readers}");
        rig.turn();
        assert_eq!(rig.due(), 1, "{readers}");
        rig.unchoke(CHOKED_LANE);
        let got = rig.settle(&lanes);
        assert!(got.iter().all(|got| *got == events([SCRIPTED], |_| TINY)));
        assert_eq!(rig.due(), 0, "{readers}");
    }
}

#[test]
fn gaps_laps_with_and_without_a_floor_and_the_end_are_forwarded_and_nothing_is_pulled_after_the_end()
 {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    let dropped = Cause::Dropped { lane: 3, events: 9 };
    rig.push(Item::Gap(dropped, 77));
    rig.push(Item::Gap(Cause::Torn { lane: 2 }, 78));
    rig.push(Item::Lapped(Some(88)));
    rig.push(Item::Lapped(None));
    rig.push(Item::event(1, TINY));
    rig.push(Item::Ended(Ended::Shutdown));
    rig.push(Item::event(2, TINY));

    rig.settle(&[]);
    assert_eq!(rig.turn(), Turned::Ended);
    assert_eq!(rig.turn(), Turned::Ended);

    assert_eq!(rig.queued(), 1);
    assert_eq!(
        rig.drain(0),
        vec![
            Got::Gap(dropped, 77),
            Got::Gap(Cause::Torn { lane: 2 }, 78),
            Got::Lapped(Some(88)),
            Got::Lapped(None),
            Got::event(1, TINY),
            Got::Ended(Ended::Shutdown)
        ]
    );
    assert!(matches!(rig.reader(0).next(), Next::Ended(Ended::Shutdown)));
}

#[test]
fn the_end_reaches_every_reader_whether_following_lapped_or_joining_late() {
    let mut rig = Rig::new(small(), Landing::Whole, 2);
    for meta in 0..FLOOD {
        rig.push(Item::event(meta, TINY));
        rig.turn();
        rig.drain(0);
    }
    rig.push(Item::Gone);
    rig.settle(&[0]);
    let late = rig.join();

    let got = rig.settle(&[1, late]);
    let kept = got[0].len() - 2;
    assert_eq!(got[0][..kept], events(0..kept as u64, |_| TINY));
    assert_eq!(
        got[0][kept..],
        [Got::Lapped(Some(horizon_of(FLOOD - 1))), Got::Gone]
    );
    assert_eq!(got[1], [Got::Gone]);
    assert_eq!(rig.turn(), Turned::Ended);
}

#[test]
fn a_shut_fan_out_ends_every_reader_with_a_shutdown_after_what_was_staged() {
    let mut rig = Rig::new(small(), Landing::Whole, 2);
    for meta in 0..BURST {
        rig.push(Item::event(meta, small_len(meta)));
    }
    rig.turn();
    rig.shut();

    let got = rig.settle(&[0, 1]);

    for got in got {
        let (last, delivered) = got.split_last().unwrap();
        assert_eq!(*last, Got::Ended(Ended::Shutdown));
        assert_eq!(delivered, events(0..delivered.len() as u64, small_len));
    }
    assert_eq!(rig.turn(), Turned::Ended);
}

#[test]
fn a_stop_delivers_what_was_staged_then_the_end_and_cuts_a_reader_that_never_consumes() {
    let mut jumped_at_the_stop = 0;
    for fill in (0..SMALL_RING / LINE).step_by(FILL_STEP) {
        let mut rig = Rig::new(small(), Landing::Whole, TAKING.len() + 1);
        rig.set_grace(NEVER_CONSUMES, SHORT_GRACE);
        let filled = FLOOD + fill as u64;
        for meta in 0..filled {
            rig.push(Item::event(meta, TINY));
        }
        let mut got = rig.settle(&TAKING);
        let (pulls, jumps) = (rig.pulls(), rig.jumps(PENDING));
        rig.set_landing(PENDING, Landing::Halves);
        rig.choke(CHOKED);
        for meta in filled..filled + BURST {
            rig.push(Item::event(meta, small_len(meta)));
        }

        rig.turn();
        let stopped = Instant::now();
        rig.shut();
        rig.turn();
        rig.unchoke(CHOKED);
        while rig.turn() != Turned::Ended {
            rig.land_rest();
            for (lane, into) in TAKING.into_iter().zip(&mut got) {
                into.extend(rig.drain(lane));
            }
            assert!(stopped.elapsed() < A_MINUTE, "fill {fill}");
        }
        let ended_after = stopped.elapsed();

        let read = filled + (rig.pulls() - pulls) as u64;
        let mut expected = events(0..filled, |_| TINY);
        expected.extend(events(filled..read, small_len));
        expected.push(Got::Ended(Ended::Shutdown));
        for (lane, got) in TAKING.into_iter().zip(got) {
            assert_eq!(got, expected, "fill {fill} lane {lane}");
        }
        assert!(rig.closed(NEVER_CONSUMES));
        assert!(TAKING.iter().all(|lane| !rig.closed(*lane)));
        assert_eq!(rig.tally().dropped, 1);
        assert!(ended_after >= SHORT_GRACE, "{ended_after:?}");
        jumped_at_the_stop += usize::from(rig.jumps(PENDING) > jumps);
    }
    assert!(jumped_at_the_stop > 0);
}

thread_local! {
    static ON_LIVENESS: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

fn lands_then_gone() -> bool {
    if let Some(land) = ON_LIVENESS.with_borrow_mut(Option::take) {
        land();
    }
    true
}

#[test]
fn a_reader_that_finds_the_exporter_gone_first_delivers_what_landed_before_it_left() {
    let mut rig = Rig::watched(small(), Landing::Halves, DUE_TOGETHER, lands_then_gone);
    for meta in 0..BURST {
        rig.push(Item::event(meta, TINY));
    }
    rig.turn();
    rig.shut();
    rig.turn();
    let read = rig.pulls() as u64;
    ON_LIVENESS.set(Some(Box::new(rig.lander())));

    let mut got = Vec::new();
    for _ in 0..=EMPTY_POLLS_PER_LIVENESS_CHECK {
        got.extend(rig.drain(0));
    }

    let mut expected = events(0..read, |_| TINY);
    expected.push(Got::Ended(Ended::Shutdown));
    assert_eq!(got, expected);
}

#[test]
fn the_tally_counts_each_event_once_and_every_byte_posted_to_each_reader() {
    let mut rig = Rig::new(small(), Landing::Whole, 3);
    for meta in 0..SCRIPTED {
        rig.push(Item::event(meta, small_len(meta)));
    }

    rig.settle(&[0, 1, 2]);

    let posted: usize = (0..3)
        .flat_map(|lane| rig.posts(lane))
        .map(|post| post.len)
        .sum();
    let tally = rig.tally();
    assert_eq!(tally.events, SCRIPTED);
    assert_eq!(tally.bytes, posted as u64);
    assert_eq!((tally.lapped, tally.dropped), (0, 0));
}

#[test]
fn an_event_the_journal_lapped_during_its_only_copy_is_never_sent() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    rig.push(Item::event(1, TINY));
    rig.push(Item::Event {
        meta: 2,
        len: SMALL_PAYLOAD,
        copied: Copied::Lapped,
    });
    rig.push(Item::event(3, TINY));

    let got = rig.settle(&[0]);

    assert_eq!(rig.data_lens(0).iter().sum::<usize>(), 2 * tiny_frame());
    assert_eq!(got, [vec![Got::event(1, TINY), Got::event(3, TINY)]]);
}

#[test]
fn a_large_event_goes_out_one_write_per_chunk_with_the_tail_seal_in_the_last() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole, 1);
    let len = CHUNKS * CHUNK + 1;
    rig.push(Item::event(1, len));

    rig.settle(&[]);

    let frame = frame_bytes(event_body::<u64>(len));
    let mut lens = vec![CHUNK; CHUNKS];
    lens.push(frame - CHUNKS * CHUNK);
    assert_eq!(rig.data_lens(0), lens);
    assert!(lens.iter().all(|len| len.is_multiple_of(LINE)));
    assert!(lens[CHUNKS] > WORD);
    assert_eq!(rig.drain(0), vec![Got::event(1, len)]);
}

#[test]
fn a_large_event_torn_at_any_chunk_is_stepped_over_by_readers_before_inside_and_after_it() {
    for torn_at in 0..CHUNKS {
        let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Whole, 3);
        rig.push(Item::event(0, TINY));
        rig.push(Item::Torn {
            meta: 1,
            len: CHUNKS * CHUNK,
            whole_until: torn_at * CHUNK,
        });
        rig.push(Item::event(2, TINY));
        rig.choke(1);
        for _ in 0..torn_at {
            rig.turn();
        }
        rig.choke(2);
        rig.turn();
        let after = rig.join();
        rig.unchoke(1);
        rig.unchoke(2);

        let got = rig.settle(&[0, 1, 2, after]);

        let whole = events([0, 2], |_| TINY);
        assert_eq!(got[..3], [whole.clone(), whole.clone(), whole], "{torn_at}");
        assert_eq!(got[3], events([2], |_| TINY), "{torn_at}");
        let resent = rig
            .posts(0)
            .iter()
            .any(|post| post.sent == Sent::Line(Some(Kind::Skip)));
        assert_eq!(resent, torn_at > 0, "{torn_at}");
    }
}

#[test]
fn an_event_larger_than_the_shape_was_offered_for_reaches_the_readers_as_a_gap_past_its_horizon() {
    let mut rig = Rig::new(small(), Landing::Whole, 2);
    rig.push(Item::event(1, TINY));
    rig.push(Item::event(2, SMALL_PAYLOAD + LINE));
    rig.push(Item::event(3, TINY));

    let got = rig.settle(&[0, 1]);

    let told = vec![
        Got::event(1, TINY),
        Got::Gap(Cause::Abandoned, horizon_of(2) + 1),
        Got::event(3, TINY),
    ];
    assert_eq!(got, [told.clone(), told]);
    assert_eq!(rig.copies(), 2);
}

fn written_to(rig: &Rig, lane: usize) -> u64 {
    rig.posts(lane).iter().map(|post| post.len as u64).sum()
}

#[test]
fn a_reader_that_claims_a_frame_without_a_tail_consumed_is_cut_when_the_frame_is_taken_back() {
    let whole = CHUNKS * CHUNK;
    let frame = frame_bytes(event_body::<u64>(whole));
    let shape = Shape::new(4 * frame.next_power_of_two(), frame).unwrap();
    let mut rig: Rig = Rig::new(shape, Landing::Whole, 1);
    for meta in 0..FILLING {
        rig.push(Item::event(meta, whole));
    }
    rig.push(Item::Torn {
        meta: FILLING,
        len: whole,
        whole_until: 2 * CHUNK,
    });
    while rig.pulls() <= FILLING as usize {
        rig.turn();
    }
    let claimed = written_to(&rig, 0);
    assert!(claimed > FILLING * frame as u64 + LINE as u64);
    assert!(claimed > shape.capacity() as u64 / 2);

    rig.scribble_consumed(0, claimed);
    rig.turn();
    rig.choke(0);
    rig.turn();
    rig.turn();

    assert!(rig.closed(0));
    assert_eq!(rig.tally().dropped, 1);
}

#[test]
fn a_reader_that_claims_a_frame_without_a_tail_consumed_is_cut_when_a_lap_takes_the_frame_back() {
    let whole = CHUNKS * CHUNK;
    let frame = frame_bytes(event_body::<u64>(whole));
    let shape = Shape::new(4 * frame.next_power_of_two(), frame).unwrap();
    for claims in [false, true] {
        let mut rig: Rig = Rig::new(shape, Landing::Whole, 1);
        for meta in 0..=FILLING {
            rig.push(Item::event(meta, whole));
        }
        while rig.pulls() <= FILLING as usize {
            rig.turn();
        }
        let sent = written_to(&rig, 0);
        assert!(sent > FILLING * frame as u64 + LINE as u64);
        assert!(sent < (FILLING + 1) * frame as u64);

        if claims {
            rig.scribble_consumed(0, sent);
        }
        rig.turn();
        rig.choke(0);
        for meta in 0..LAPPING {
            rig.push(Item::event(FILLING + 1 + meta, whole));
        }
        while rig.queued() > 0 {
            rig.turn();
        }

        let tally = rig.tally();
        assert_eq!(rig.closed(0), claims);
        assert_eq!(
            (tally.lapped, tally.dropped),
            (u64::from(!claims), u64::from(claims))
        );
    }
}

#[test]
fn the_consumed_count_moves_once_the_reader_finds_nothing_new() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    rig.push(Item::event(1, TINY));
    rig.push(Item::event(2, SMALL_PAYLOAD));
    rig.turn();
    let first = (LINE + tiny_frame()) as u64;
    let second = frame_bytes(event_body::<u64>(SMALL_PAYLOAD)) as u64;

    assert!(matches!(rig.reader(0).next(), Next::Event(_)));
    assert_eq!(rig.consumed(0), 0);
    assert!(matches!(rig.reader(0).next(), Next::Event(_)));
    assert_eq!(rig.consumed(0), 0);
    assert!(matches!(rig.reader(0).next(), Next::Idle));
    assert_eq!(rig.consumed(0), first + second);
}

#[test]
fn a_reader_that_never_idles_frees_its_ring_once_a_quarter_is_uncleared() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    for meta in 1..=3 {
        rig.push(Item::event(meta, SMALL_PAYLOAD));
        rig.turn();
    }
    let frame = frame_bytes(event_body::<u64>(SMALL_PAYLOAD)) as u64;
    let (first, second) = (LINE as u64 + frame, LINE as u64 + 2 * frame);
    assert!(first <= (SMALL_RING / 4) as u64 && second > (SMALL_RING / 4) as u64);

    assert!(matches!(rig.reader(0).next(), Next::Event(_)));
    assert!(matches!(rig.reader(0).next(), Next::Event(_)));
    assert_eq!(rig.consumed(0), 0);
    assert!(matches!(rig.reader(0).next(), Next::Event(_)));
    assert_eq!(rig.consumed(0), second);
}

#[test]
fn the_first_and_last_word_of_every_line_the_reader_consumed_are_zero_before_the_consumed_count_moves()
 {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    for meta in 0..LAPS as u64 * 4 {
        rig.push(Item::event(meta, small_len(meta)));
        rig.settle(&[0]);
        let ring = rig.snapshot(0);

        assert!(
            ring.chunks(LINE)
                .flat_map(|line| line[..WORD].iter().chain(&line[LINE - WORD..]))
                .all(|byte| *byte == 0),
            "after event {meta}"
        );
    }
}

#[test]
fn a_tail_seal_an_earlier_lap_left_is_cleared_before_a_frame_can_end_on_it() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    let key = rig.key;
    let (skipped, frame) = (3 * LINE, 2 * LINE);
    let tail_at = (frame - WORD) as u64;
    let to_end = (SMALL_RING - skipped) as u64;
    let skip = Header::word(Kind::Skip, skipped - BODY_AT - TRAILER);
    rig.put(0, tail_at, &key.seal(AHEAD_SEQ).to_le_bytes());
    rig.plant(0, key.seal(0), skip, skipped);
    let jump = line(key, 1, Kind::Jump, [to_end, AHEAD_SEQ]);
    rig.put(0, skipped as u64, &jump);

    assert!(matches!(rig.reader(0).next(), Next::Idle));
    assert_eq!(rig.consumed(0), SMALL_RING as u64);
    assert_eq!(rig.snapshot(0)[tail_at as usize..][..WORD], [0; WORD]);

    let header = Header::word(Kind::Event, frame - BODY_AT - TRAILER);
    rig.plant_head(0, key.seal(AHEAD_SEQ), header);
    assert!(matches!(rig.reader(0).next(), Next::Idle));
    rig.plant(0, key.seal(AHEAD_SEQ), header, frame);
    let Next::Event(event) = rig.reader(0).next() else {
        panic!("the frame landed whole");
    };
    assert_eq!(event.len, frame - BODY_AT - TRAILER - event_body::<u64>(0));
}

#[test]
fn a_frame_whose_first_and_last_lines_landed_before_a_middle_one_waits_for_it() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    rig.push(Item::event(1, SMALL_PAYLOAD));
    rig.turn();
    let whole = rig.snapshot(0);
    let frame = LINE..LINE + frame_bytes(event_body::<u64>(SMALL_PAYLOAD));
    let middles = (frame.start + LINE..frame.end - LINE).step_by(LINE);
    assert!(middles.len() > 1);

    for (missing, stale) in middles.zip([0, u8::MAX].into_iter().cycle()) {
        let mut half_landed = whole.clone();
        half_landed[missing..][..LINE].fill(stale);
        rig.restore(0, &half_landed);
        assert_eq!(rig.drain(0), [], "line {missing}");
        assert_eq!(rig.drain(0), [], "line {missing}");
    }

    rig.restore(0, &whole);
    thread::sleep(RECHECK_AT_LEAST);
    assert_eq!(rig.drain(0), [Got::event(1, SMALL_PAYLOAD)]);
}

#[test]
fn a_frame_staged_in_pieces_carries_the_sum_of_the_frame_it_ends_up_as() {
    let shape = Shape::offered::<u64>(STAGED[STAGED.len() - 1]);
    let key = Key::random();
    let slab = vec![0; shape.capacity()].into_boxed_slice();
    let mut stream = Stream::new(slab, shape, key);
    let mut at = 0;

    for (tag, len) in STAGED.into_iter().enumerate() {
        let body = event_body::<u64>(len);
        stream.open(Kind::Event, body, 0);
        for piece in PIECES
            .into_iter()
            .take_while(|piece| BODY_AT + piece + LINE < frame_bytes(body))
        {
            stream.body(body)[..piece].copy_from_slice(&pattern(tag as u64, piece));
            stream.publish(BODY_AT + piece);
        }
        stream
            .body(body)
            .copy_from_slice(&pattern(tag as u64, body));
        stream.commit();

        let frame = &stream.slab()[at..][..frame_bytes(body)];
        let stored = frame[frame.len() - TRAILER..][..WORD].try_into().unwrap();
        assert_eq!(
            u64::from_le_bytes(stored),
            Seed::of(key).sum_of(frame),
            "{len}"
        );
        at += frame.len();
    }
}

#[test]
fn a_middle_line_changed_after_the_reader_summed_the_frame_is_not_in_what_it_delivers() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    rig.push(Item::event(1, SMALL_PAYLOAD));
    rig.turn();
    let whole = rig.snapshot(0);
    let frame = LINE..LINE + frame_bytes(event_body::<u64>(SMALL_PAYLOAD));
    let Next::Event(event) = rig.reader(0).next() else {
        panic!("the event that landed whole");
    };
    let fields = (event.seq, event.horizon, event.position, *event.meta);

    for changed in frame.clone().step_by(LINE) {
        let mut ring = whole.clone();
        ring[changed..][..LINE].fill(u8::MAX);
        rig.restore(0, &ring);
        let (mut all, mut part) = (Vec::new(), [0; TINY]);
        let last = SMALL_PAYLOAD - TINY..SMALL_PAYLOAD;

        assert_eq!(
            rig.reader(0).copy_into(0..SMALL_PAYLOAD, &mut all),
            Copied::Whole
        );
        assert_eq!(rig.reader(0).copy(last.clone(), &mut part), Copied::Whole);
        assert_eq!(all, pattern(1, SMALL_PAYLOAD), "line {changed}");
        assert_eq!(part, pattern(1, SMALL_PAYLOAD)[last], "line {changed}");
        let lent = rig.reader(0).lend(0..SMALL_PAYLOAD);
        assert_eq!(lent, Some(&all[..]), "line {changed}");
    }
    assert_eq!(fields, (1, horizon_of(1), position_of(1), 1));
}

#[test]
fn a_sealed_frame_whose_sum_never_matches_ends_the_stream_once_it_had_time_to_settle() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    rig.push(Item::event(1, SMALL_PAYLOAD));
    rig.turn();
    let payload_at = (LINE + BODY_AT + event_body::<u64>(0)) as u64;
    rig.put(0, payload_at, &[!pattern(1, 1)[0]]);

    assert!(matches!(rig.reader(0).next(), Next::Idle));
    assert!(matches!(rig.reader(0).next(), Next::Idle));
    thread::sleep(UNSETTLED_FOR);
    assert!(matches!(rig.reader(0).next(), Next::Gone));
}

thread_local! {
    static STARTED: Instant = Instant::now();
    static PASSED: Cell<Duration> = const { Cell::new(Duration::ZERO) };
}

/// A clock that moves only when a test says so.
fn told() -> Instant {
    STARTED.with(|started| *started) + PASSED.get()
}

fn pass(time: Duration) {
    PASSED.set(PASSED.get() + time);
}

/// A reader timed by the told clock, the ring as it is with a frame of `payload` bytes landed whole after the join, and the same ring with one middle line of the frame missing.
fn missing_a_line(payload: usize) -> (Rig, Vec<u8>, Vec<u8>) {
    let mut rig = Rig::new(Shape::offered::<u64>(payload), Landing::Whole, 1);
    rig.reader(0).time_by(told);
    rig.push(Item::event(1, payload));
    while rig.turn() == Turned::Moved {}
    let whole = rig.snapshot(0);
    let mut short = whole.clone();
    short[2 * LINE..][..LINE].fill(u8::MAX);
    rig.restore(0, &short);
    (rig, whole, short)
}

#[test]
fn a_frame_that_failed_its_sum_is_not_read_again_before_its_back_off_and_is_delivered_after() {
    let slow = SLOW_LINES * LINE;
    let slow_frame = frame_bytes(event_body::<u64>(slow)) / LINE;
    let waits = [
        (SMALL_PAYLOAD, RECHECK_AT_LEAST),
        (slow, RECHECK_PER_LINE * slow_frame as u32),
    ];
    assert!(waits[1].1 > RECHECK_AT_LEAST);
    for (payload, back_off) in waits {
        let (mut rig, whole, short) = missing_a_line(payload);

        let failed = rig.drain(0);
        rig.restore(0, &whole);
        let at_once = rig.drain(0);
        pass(back_off - A_MOMENT);
        let too_soon = rig.drain(0);
        rig.restore(0, &short);
        pass(A_MOMENT);
        let still_short = rig.drain(0);
        rig.restore(0, &whole);
        pass(back_off - A_MOMENT);
        let backed_off_again = rig.drain(0);
        pass(A_MOMENT);
        let landed = rig.drain(0);

        assert_eq!((failed, at_once, too_soon), (vec![], vec![], vec![]));
        assert_eq!((still_short, backed_off_again), (vec![], vec![]));
        assert_eq!(landed, [Got::event(1, payload)], "{payload}");
    }
}

#[test]
fn a_frame_whose_sum_never_matches_ends_the_stream_at_the_first_look_past_the_time_to_settle() {
    let (mut rig, ..) = missing_a_line(SMALL_PAYLOAD);

    let failed = rig.drain(0);
    pass(UNSETTLED_FOR - A_MOMENT);
    let within = rig.drain(0);
    pass(A_MOMENT);
    let backing_off = rig.drain(0);
    pass(RECHECK_AT_LEAST);
    let past = rig.drain(0);

    assert_eq!((failed, within, backing_off), (vec![], vec![], vec![]));
    assert_eq!(past, [Got::Gone]);
}

#[test]
fn a_torn_frame_is_stepped_over_whatever_its_unfinished_body_and_sum_hold() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    let key = rig.key;
    let skipped = 3 * LINE;
    let skip = Header::word(Kind::Skip, skipped - BODY_AT - TRAILER);
    rig.plant(0, key.seal(0), skip, skipped);
    rig.put(0, BODY_AT as u64, &[u8::MAX; LINE]);
    rig.put(
        0,
        skipped as u64,
        &line(key, 1, Kind::Jump, [LINE as u64, 1]),
    );

    assert!(matches!(rig.reader(0).next(), Next::Idle));
    assert_eq!(rig.consumed(0), (skipped + LINE) as u64);
}

#[test]
fn a_frame_half_landed_is_not_delivered_and_its_staging_is_kept_until_it_completes() {
    let mut rig = Rig::new(Shape::offered::<u64>(LARGEST), Landing::Halves, 1);
    rig.push(Item::event(1, BIG));
    rig.push(Item::event(2, BIG));

    rig.settle(&[]);
    assert!(matches!(rig.reader(0).next(), Next::Idle));
    rig.set_landing(0, Landing::Whole);
    rig.land_rest();

    assert_eq!(
        rig.settle(&[0]),
        [vec![Got::event(1, BIG), Got::event(2, BIG)]]
    );
}

#[test]
fn an_earlier_lap_restored_at_any_ring_offset_delivers_nothing() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    let lapful = (SMALL_RING / tiny_frame()) as u64;
    for meta in 0..lapful / 2 {
        rig.push(Item::event(meta, TINY));
    }
    rig.turn();
    let earlier = rig.snapshot(0);
    for meta in lapful / 2..2 * lapful {
        rig.push(Item::event(meta, TINY));
    }
    rig.settle(&[0]);
    let current = rig.snapshot(0);

    for offset in (0..SMALL_RING).step_by(LINE) {
        let mut rotated = earlier.clone();
        rotated.rotate_right(offset);
        rig.restore(0, &rotated);
        assert_eq!(rig.drain(0), [], "offset {offset}");
    }

    rig.restore(0, &current);
    rig.push(Item::event(99, TINY));
    assert_eq!(rig.settle(&[0]), [events([99], |_| TINY)]);
}

#[test]
fn a_head_under_another_key_an_absurd_length_or_an_unkeyed_seal_is_never_delivered() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    let other = Key::from_bits(rig.key.bits() ^ 1).unwrap();
    let header = Header::word(Kind::Event, event_body::<u64>(TINY));

    rig.plant(0, other.seal(0), header, tiny_frame());
    assert!(matches!(rig.reader(0).next(), Next::Idle));
    rig.plant(0, STALE_SEQ, header, tiny_frame());
    assert!(matches!(rig.reader(0).next(), Next::Idle));
    let seal = rig.key.seal(0);
    rig.plant_head(0, seal, Header::word(Kind::Event, ABSURD_BODY));
    assert!(matches!(rig.reader(0).next(), Next::Idle));
    assert!(matches!(rig.reader(0).next(), Next::Idle));
}

#[test]
fn a_sealed_frame_of_an_unknown_kind_or_a_bad_body_ends_the_stream() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    let header = (u64::from(BAD_KIND) << BODY_BITS) | TINY as u64;
    rig.plant(0, rig.key.seal(0), header, frame_bytes(TINY));
    assert!(matches!(rig.reader(0).next(), Next::Gone));
    assert!(matches!(rig.reader(0).next(), Next::Gone));

    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    let seal = rig.key.seal(0);
    rig.plant(0, seal, Header::word(Kind::Gap, TINY), frame_bytes(TINY));
    assert!(matches!(rig.reader(0).next(), Next::Gone));
}

#[test]
fn a_jump_or_lap_that_moves_the_sequence_back_ends_the_stream() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    let key = rig.key;
    rig.put(0, 0, &line(key, 0, Kind::Jump, [LINE as u64, AHEAD_SEQ]));
    let back = line(key, AHEAD_SEQ, Kind::Lapped, [0, BEHIND_SEQ]);
    rig.put(0, LINE as u64, &back);

    assert!(matches!(rig.reader(0).next(), Next::Gone));
}

#[test]
fn a_ring_of_jumps_returns_idle_after_a_bounded_number_of_steps() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    let key = rig.key;
    for at in (0..SMALL_RING).step_by(LINE) {
        rig.put(0, at as u64, &line(key, 0, Kind::Jump, [LINE as u64, 0]));
    }

    assert!(matches!(rig.reader(0).next(), Next::Idle));
    assert_eq!(
        rig.consumed(0),
        (STEPS_PER_NEXT * LINE) as u64,
        "the first call stepped over a bounded number of jumps"
    );
}

#[test]
fn fuzzed_ring_bytes_never_panic_the_reader() {
    let mut random = Random(FUZZ_SEED);
    let shape = small();
    for _ in 0..FUZZ_ROUNDS {
        let mut rig: Rig = Rig::new(shape, Landing::Whole, 1);
        let noise: Vec<u8> = (0..SMALL_RING).map(|_| random.next() as u8).collect();
        rig.restore(0, &noise);
        let body = random.below(shape.largest_frame() as u64 + LINE as u64) as usize;
        let kind = random.below(FUZZ_KINDS) as u32;
        let header = (u64::from(kind) << BODY_BITS) | body as u64;
        let frame = frame_bytes(body);
        let seal = rig.key.seal(0);
        rig.put(0, ADVANCE_AT as u64, &random.word_for_line().to_le_bytes());
        rig.put(
            0,
            NEXT_SEQ_AT as u64,
            &random.below(LINE as u64).to_le_bytes(),
        );
        match frame <= SMALL_RING {
            true => rig.plant(0, seal, header, frame),
            false => rig.plant_head(0, seal, header),
        }
        let reader = rig.reader(0);
        for _ in 0..FUZZ_NEXTS {
            let len = match reader.next() {
                Next::Event(event) => event.len,
                _ => 0,
            };
            let mut out = Vec::new();
            let end = random.below(len as u64 + 2) as usize;
            reader.copy_into(0..end, &mut out);
        }
    }
}

#[test]
fn a_gone_source_ends_the_reader_as_gone() {
    let mut rig = Rig::new(small(), Landing::Whole, 1);
    rig.push(Item::event(1, TINY));
    rig.push(Item::Gone);

    assert_eq!(rig.turn(), Turned::Moved);

    assert_eq!(rig.drain(0), vec![Got::event(1, TINY), Got::Gone]);
}

#[test]
fn park_wakes_on_a_landed_frame_and_otherwise_reports_the_liveness() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    rig.drain(0);
    assert_eq!(rig.reader(0).park(), Parked::TimedOut);
    rig.turn();
    assert_eq!(rig.reader(0).park(), Parked::Woken);

    let mut gone: Rig = Rig::new_gone(small());
    assert_eq!(gone.reader(0).park(), Parked::Gone);
    assert!(matches!(gone.reader(0).next(), Next::Gone));
    assert_eq!(gone.reader(0).park(), Parked::Gone);
}

#[test]
fn an_idle_reader_asks_the_liveness_only_once_per_run_of_empty_polls() {
    let mut gone: Rig = Rig::new_gone(small());
    let polls = (0..EMPTY_POLLS_PER_LIVENESS_CHECK)
        .take_while(|_| matches!(gone.reader(0).next(), Next::Idle))
        .count();

    assert_eq!(polls as u32, EMPTY_POLLS_PER_LIVENESS_CHECK - 1);
    assert!(matches!(gone.reader(0).next(), Next::Gone));
}

#[test]
fn the_consumed_count_is_stored_only_when_it_moved() {
    let mut rig: Rig = Rig::new(small(), Landing::Whole, 1);
    rig.push(Item::event(1, TINY));
    rig.turn();
    assert!(matches!(rig.reader(0).next(), Next::Event(_)));
    assert!(matches!(rig.reader(0).next(), Next::Idle));
    let consumed = rig.consumed(0);

    rig.scribble_consumed(0, STALE_SEQ);
    assert!(matches!(rig.reader(0).next(), Next::Idle));

    assert!(consumed > 0);
    assert_eq!(rig.consumed(0), STALE_SEQ);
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
unsafe impl Plain for Tick {}

#[test]
fn a_subscriber_over_a_copying_reader_receives_what_was_forwarded_from_its_own_buffer() {
    let lent = receives_what_was_forwarded(Rig::new(small(), Landing::Whole, 1));

    assert!(!lent);
}

#[test]
fn a_subscriber_over_a_lending_reader_receives_what_was_forwarded_straight_from_the_ring() {
    let lent = receives_what_was_forwarded(Rig::lending(small(), Landing::Whole, 1));

    assert!(lent);
}

fn receives_what_was_forwarded(mut rig: Rig<Tick>) -> bool {
    rig.push(Item::Event {
        meta: Tick { id: 5 },
        len: TINY,
        copied: Copied::Whole,
    });
    rig.push(Item::Gap(Cause::Reconnected, 6));
    rig.push(Item::Ended(Ended::SourceExhausted));
    rig.turn();
    let ring = ring_of(rig.reader(0));
    let mut subscriber = Subscriber::<Tick, _>::over(rig.into_reader(0));

    let Received::Event { header, payload } = subscriber.next() else {
        panic!("an event");
    };
    assert_eq!((header, payload), (Tick { id: 5 }, &pattern(5, TINY)[..]));
    let lent = ring.contains(&(payload.as_ptr() as usize));
    assert!(matches!(
        subscriber.next(),
        Received::Gap {
            cause: Cause::Reconnected,
            resume: 6
        }
    ));
    assert!(matches!(subscriber.next(), Received::Ended));
    lent
}

#[test]
fn a_lending_reader_lends_the_frame_in_its_ring_unchanged_until_the_next_event() {
    let mut rig = Rig::lending(small(), Landing::Whole, 1);
    rig.push(Item::event(0, SMALL_PAYLOAD));
    rig.turn();
    let reader = rig.reader(0);
    let ring = ring_of(reader);
    assert!(matches!(reader.next(), Next::Event(_)));
    let lent = reader.lend(0..SMALL_PAYLOAD).unwrap();
    let at = lent.as_ptr() as usize;
    assert_eq!(lent, pattern(0, SMALL_PAYLOAD));
    assert!(ring.contains(&at));
    assert_eq!(reader.lend(0..SMALL_PAYLOAD + 1), None);

    for meta in 1..FLOOD {
        rig.push(Item::event(meta, SMALL_PAYLOAD));
        rig.turn();
    }

    let reader = rig.reader(0);
    let lent = reader.lend(0..SMALL_PAYLOAD).unwrap();
    assert_eq!(lent.as_ptr() as usize, at);
    assert_eq!(lent, pattern(0, SMALL_PAYLOAD));
    assert!(!matches!(reader.next(), Next::Idle));
}

fn ring_of<M: Plain>(reader: &LandingReader<M, impl Liveness>) -> Range<usize> {
    let start = reader.ring_at().as_ptr() as usize;
    start..start + reader.capacity()
}

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound.max(1)
    }

    fn word_for_line(&mut self) -> u64 {
        match self.next() % 2 {
            0 => self.below(2 * SMALL_RING as u64 / LINE as u64) * LINE as u64,
            _ => self.next(),
        }
    }
}
