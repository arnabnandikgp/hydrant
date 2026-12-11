use {
    super::*,
    crate::journal::{
        INLINE_RESERVATION_MAX, KindRef, Opened, Read as JournalRead, SweepStats, open_tiny,
        open_tiny_with_slots,
    },
    crate::ring::{
        Origin, Publishable, encode_chunks,
        toy::{TOY_SEGMENT, Toy, ToyHeader, ToyMeta, with_writer},
    },
    agave_event_system::wincode::{ReadError, ReadResult},
};

const CAPACITY: usize = Toy::CHUNK_CAPACITY;

fn accept(lanes: &mut Lanes<Toy>, lane: usize, cell: ReadResult<Cell<'_, Toy>>) {
    with_writer(|writer| lanes.accept(lane, cell, writer))
}

fn close_with(lanes: &mut Lanes<Toy>, cause: Cause) {
    with_writer(|writer| lanes.close_with(cause, writer));
}

fn finish(lanes: &mut Lanes<Toy>) {
    with_writer(|writer| lanes.finish(writer));
}

#[derive(Debug, PartialEq, Eq)]
enum Seen {
    Update { lane: usize, version: u32 },
    Gap(Cause),
}

fn update(lane: usize, version: u32) -> Seen {
    Seen::Update { lane, version }
}

fn torn(lane: u32) -> Seen {
    Seen::Gap(Cause::Torn { lane })
}

thread_local! {
    static NONCES: std::cell::Cell<u32> = const { std::cell::Cell::new(1000) };
}

fn fresh_origin() -> Origin {
    let nonce = NONCES.with(|nonces| {
        nonces.set(nonces.get() + 1);
        nonces.get()
    });
    Origin {
        nonce,
        seq: 0,
        horizon: 0,
    }
}

fn cells_from(key: u8, version: u32, chunks: usize, origin: Origin, stamp: u64) -> Vec<Vec<u8>> {
    let data: Vec<u8> = (0..chunks * CAPACITY).map(|index| index as u8).collect();
    encode_chunks::<Toy>(&ToyHeader { key, version }, &data, origin, stamp)
}

fn cells_stamped(key: u8, version: u32, chunks: usize, stamp: u64) -> Vec<Vec<u8>> {
    cells_from(key, version, chunks, fresh_origin(), stamp)
}

fn cells_at(key: u8, version: u32, chunks: usize, seq: u64) -> Vec<Vec<u8>> {
    let origin = Origin {
        nonce: 1,
        seq,
        horizon: 0,
    };
    cells_from(key, version, chunks, origin, 0)
}

fn stamped(key: u8, version: u32, stamp: u64) -> Vec<u8> {
    cells_stamped(key, version, 1, stamp).remove(0)
}

fn cells(key: u8, version: u32, chunks: usize) -> Vec<Vec<u8>> {
    cells_stamped(key, version, chunks, 0)
}

fn single(key: u8, version: u32) -> Vec<u8> {
    cells(key, version, 1).remove(0)
}

fn feed(lanes: &mut Lanes<Toy>, lane: usize, cell: &[u8]) -> Vec<Seen> {
    accept(lanes, lane, Cell::decode(cell));
    lanes.idle();
    seen(lanes)
}

fn feed_busy(lanes: &mut Lanes<Toy>, lane: usize, cell: &[u8]) -> Vec<Seen> {
    accept(lanes, lane, Cell::decode(cell));
    seen(lanes)
}

struct Unread(Vec<usize>);

impl Drained for Unread {
    fn is_lane_drained(&self, lane: usize) -> Option<bool> {
        self.0.get(lane).map(|unread| *unread == 0)
    }
}

fn feed_read(lanes: &mut Lanes<Toy>, ring: &mut Unread, lane: usize, cell: &[u8]) -> Vec<Seen> {
    ring.0[lane] -= 1;
    accept(lanes, lane, Cell::decode(cell));
    lanes.settle(ring);
    seen(lanes)
}

fn seen(lanes: &mut Lanes<Toy>) -> Vec<Seen> {
    lanes
        .drain()
        .map(|delivery| match delivery {
            Delivery::Update { lane, output } => {
                let version = output.meta().version;
                with_writer(|writer| writer.commit(output));
                update(lane, version)
            }
            Delivery::Gap(cause, _) => Seen::Gap(cause),
        })
        .collect()
}

#[test]
fn a_single_chunk_head_completes_at_once() {
    let mut lanes = Lanes::default();
    assert_eq!(feed(&mut lanes, 4, &single(1, 7)), [update(4, 7)]);
    assert!(!lanes.has_pending());
}

#[test]
fn a_multi_chunk_update_completes_on_its_last_chunk() {
    let mut lanes = Lanes::default();
    let cells = cells(1, 7, 3);
    assert!(feed(&mut lanes, 0, &cells[0]).is_empty());
    assert!(lanes.has_pending());
    assert!(feed(&mut lanes, 0, &cells[1]).is_empty());
    assert_eq!(feed(&mut lanes, 0, &cells[2]), [update(0, 7)]);
    assert!(!lanes.has_pending());
}

#[test]
fn a_single_chunk_head_after_a_pending_multi_chunk_head_reports_the_tear_and_is_delivered() {
    let mut lanes = Lanes::default();
    feed(&mut lanes, 2, &cells(1, 7, 3)[0]);
    assert_eq!(feed(&mut lanes, 2, &single(1, 8)), [torn(2), update(2, 8)]);
    assert!(!lanes.has_pending());
}

#[test]
fn a_multi_chunk_head_after_a_pending_head_restarts_the_assembly() {
    let mut lanes = Lanes::default();
    feed(&mut lanes, 2, &cells(1, 7, 3)[0]);
    let fresh = cells(1, 8, 2);
    assert_eq!(feed(&mut lanes, 2, &fresh[0]), [torn(2)]);
    assert_eq!(feed(&mut lanes, 2, &fresh[1]), [update(2, 8)]);
}

#[test]
fn a_skipped_chunk_tears_and_leaves_the_lane_idle() {
    let mut lanes = Lanes::default();
    let cells = cells(1, 7, 4);
    feed(&mut lanes, 0, &cells[0]);
    assert_eq!(feed(&mut lanes, 0, &cells[2]), [torn(0)]);
    assert!(feed(&mut lanes, 0, &cells[3]).is_empty());
    assert!(!lanes.has_pending());
    assert_eq!(feed(&mut lanes, 0, &single(1, 9)), [update(0, 9)]);
}

#[test]
fn a_continuation_without_a_head_tears() {
    let mut lanes = Lanes::default();
    assert_eq!(feed(&mut lanes, 3, &cells(1, 7, 2)[1]), [torn(3)]);
}

#[test]
fn the_continuations_of_an_update_whose_head_was_not_read_tear_once() {
    let mut lanes = Lanes::default();
    let headless = &cells(1, 7, 4)[1..];
    let seen: Vec<Seen> = headless
        .iter()
        .flat_map(|cell| feed(&mut lanes, 3, cell))
        .collect();
    assert_eq!(seen, [torn(3)]);
    assert_eq!(feed(&mut lanes, 3, &single(1, 8)), [update(3, 8)]);
}

#[test]
fn two_updates_whose_heads_were_not_read_tear_once_each() {
    let mut lanes = Lanes::default();
    let (first, second) = (cells(1, 7, 3), cells(2, 8, 3));
    let seen: Vec<Seen> = first[1..]
        .iter()
        .chain(&second[1..])
        .flat_map(|cell| feed(&mut lanes, 3, cell))
        .collect();
    assert_eq!(seen, [torn(3), torn(3)]);
}

#[test]
fn a_continuation_of_another_update_tears() {
    let mut lanes = Lanes::default();
    feed(&mut lanes, 0, &cells(1, 7, 3)[0]);
    assert_eq!(feed(&mut lanes, 0, &cells(1, 8, 3)[1]), [torn(0)]);
    assert!(!lanes.has_pending());
}

#[test]
fn an_undecodable_cell_tears_and_idles_its_lane() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 1, &cells(1, 7, 3)[0]);
    accept(&mut lanes, 1, Err(ReadError::PointerSizedReadError));
    assert_eq!(seen(&mut lanes), [torn(1)]);
    assert!(!lanes.has_pending());
    accept(&mut lanes, 1, Err(ReadError::PointerSizedReadError));
    assert_eq!(seen(&mut lanes), [torn(1)]);
}

thread_local! {
    static SAMPLES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn counting_sampler() -> SweepClock {
    SAMPLES.with(|samples| samples.set(samples.get() + 1));
    SweepClock::wall()
}

#[test]
fn the_clock_is_sampled_once_per_run_of_cells_and_on_idle_not_once_per_cell() {
    SAMPLES.with(|samples| samples.set(0));
    let mut lanes = Lanes::<Toy>::sampling(8, counting_sampler);
    let samples = || SAMPLES.with(std::cell::Cell::get);
    let mut accept_run = |cells: u64| {
        for version in 0..cells {
            accept(&mut lanes, 1, Cell::decode(&single(1, version as u32)));
        }
    };
    accept_run(CLOCK_RESAMPLE_CELLS - 1);
    assert_eq!(samples(), 1);
    accept_run(1);
    assert_eq!(samples(), 2);
    lanes.idle();
    assert_eq!(samples(), 3);
}

fn chunk_of(nonce: u32, index: u32, count: u32, len: usize) -> Vec<u8> {
    agave_event_system::wincode::serialize(&(
        1u8,
        7u32,
        nonce,
        0u64,
        0u64,
        0u64,
        index,
        count,
        vec![0u8; len],
    ))
    .unwrap()
}

fn head_claiming(count: u32) -> Vec<u8> {
    chunk_of(fresh_origin().nonce, 0, count, CAPACITY)
}

fn fed_in_lengths(lens: &[usize]) -> Vec<Seen> {
    let mut lanes = Lanes::<Toy>::default();
    let nonce = fresh_origin().nonce;
    let count = lens.len() as u32;
    let cells = (0..count).zip(lens);
    cells
        .flat_map(|(index, len)| feed(&mut lanes, 0, &chunk_of(nonce, index, count, *len)))
        .collect()
}

#[test]
fn an_update_of_several_chunks_that_carry_no_data_tears_once_at_its_head() {
    assert_eq!(fed_in_lengths(&[0, 0, 0]), [torn(0)]);
    assert_eq!(fed_in_lengths(&[0, CAPACITY]), [torn(0)]);
}

#[test]
fn a_chunk_before_the_last_that_is_not_full_tears_its_update_once() {
    assert_eq!(fed_in_lengths(&[CAPACITY - 1, CAPACITY, 1]), [torn(0)]);
    assert_eq!(fed_in_lengths(&[CAPACITY, CAPACITY - 1, 1]), [torn(0)]);
    assert_eq!(fed_in_lengths(&[CAPACITY, 0, 1, 1]), [torn(0)]);
}

#[test]
fn a_last_chunk_without_data_tears_its_update() {
    assert_eq!(fed_in_lengths(&[CAPACITY, CAPACITY, 0]), [torn(0)]);
    assert_eq!(fed_in_lengths(&[CAPACITY, 0]), [torn(0)]);
}

#[test]
fn a_head_of_several_chunks_that_is_not_full_takes_no_draft() {
    let mut lanes = Lanes::<Toy>::default();
    assert_eq!(feed(&mut lanes, 0, &chunk_of(1, 0, 2, 0)), [torn(0)]);
    assert!(!lanes.has_pending());
}

#[test]
fn every_length_a_publisher_splits_is_assembled_whole() {
    let lens = [
        0,
        1,
        CAPACITY - 1,
        CAPACITY,
        CAPACITY + 1,
        2 * CAPACITY - 1,
        2 * CAPACITY,
        5 * CAPACITY + 3,
    ];
    for len in lens {
        let mut lanes = Lanes::<Toy>::default();
        let data = vec![7; len];
        let header = ToyHeader { key: 1, version: 7 };
        let cells = encode_chunks::<Toy>(&header, &data, fresh_origin(), 0);
        let seen: Vec<Seen> = cells
            .iter()
            .flat_map(|cell| feed(&mut lanes, 0, cell))
            .collect();
        assert_eq!(seen, [update(0, 7)], "len {len}");
    }
}

const SLOTTED_SEGMENT: usize = 1 << 20;
const SLOTTED_POOL: usize = 6;
const LARGE_CHUNKS: usize = INLINE_RESERVATION_MAX / CAPACITY + 1;
const LARGE_SLOTS: usize = 2;

fn large_cells(version: u32) -> Vec<Vec<u8>> {
    cells_from(1, version, LARGE_CHUNKS, fresh_origin(), u64::from(version))
}

#[test]
fn a_large_update_the_journal_has_no_slot_for_is_torn_once_and_the_held_ones_are_delivered() {
    let largest = LARGE_CHUNKS * CAPACITY;
    let Opened { mut writer, .. } =
        open_tiny_with_slots::<ToyMeta>(SLOTTED_SEGMENT, SLOTTED_POOL, largest, LARGE_SLOTS);
    let mut lanes = Lanes::<Toy>::default();
    let mut seen = Vec::new();

    for version in 0..LARGE_SLOTS as u32 + 2 {
        for cell in large_cells(version) {
            lanes.accept(0, Cell::decode(&cell), &mut writer);
        }
    }
    lanes.idle();
    for delivery in lanes.drain() {
        seen.push(match &delivery {
            Delivery::Update { lane, output } => update(*lane, output.meta().version),
            Delivery::Gap(cause, _) => Seen::Gap(*cause),
        });
        delivery.commit(&mut writer);
    }

    assert_eq!(seen, [update(0, 0), update(0, 1), torn(0), torn(0)]);
}

#[test]
fn a_head_claiming_more_chunks_than_the_largest_update_tears() {
    let mut lanes = Lanes::default();
    let limit = Toy::MAX_CHUNKS;
    assert_eq!(feed(&mut lanes, 0, &head_claiming(limit + 1)), [torn(0)]);
    assert!(!lanes.has_pending());
    assert!(feed(&mut lanes, 0, &head_claiming(limit)).is_empty());
    assert!(lanes.has_pending());
}

#[test]
fn the_chunk_bound_admits_a_whole_largest_update() {
    use crate::ring::toy::TOY_MAX_PAYLOAD;
    let capacity = Toy::CHUNK_CAPACITY;
    assert!(TOY_MAX_PAYLOAD.div_ceil(capacity) as u32 <= Toy::MAX_CHUNKS);
    assert!((Toy::MAX_CHUNKS as usize - 1) * capacity < TOY_MAX_PAYLOAD);
}

#[test]
fn lanes_assemble_independently() {
    let mut lanes = Lanes::default();
    let first = cells(1, 7, 2);
    let second = cells(2, 8, 2);
    feed(&mut lanes, 0, &first[0]);
    feed(&mut lanes, 1, &second[0]);
    assert_eq!(feed(&mut lanes, 1, &second[1]), [update(1, 8)]);
    assert_eq!(feed(&mut lanes, 0, &first[1]), [update(0, 7)]);
}

#[test]
fn an_update_for_an_in_flight_account_waits_for_the_older_version() {
    let mut lanes = Lanes::default();
    let slow = cells(1, 10, 3);
    feed(&mut lanes, 0, &slow[0]);
    assert!(feed(&mut lanes, 2, &single(1, 12)).is_empty());
    assert!(feed(&mut lanes, 1, &single(1, 11)).is_empty());
    assert!(feed(&mut lanes, 0, &slow[1]).is_empty());
    assert_eq!(
        feed(&mut lanes, 0, &slow[2]),
        [update(0, 10), update(1, 11), update(2, 12)]
    );
}

#[test]
fn an_unrelated_account_passes_an_in_flight_one() {
    let mut lanes = Lanes::default();
    feed(&mut lanes, 0, &cells(1, 10, 3)[0]);
    assert_eq!(feed(&mut lanes, 1, &single(2, 99)), [update(1, 99)]);
}

#[test]
fn aborting_the_in_flight_lane_releases_what_waited_on_it() {
    let mut lanes = Lanes::default();
    let slow = cells(1, 10, 3);
    feed(&mut lanes, 0, &slow[0]);
    assert!(feed(&mut lanes, 1, &single(1, 11)).is_empty());
    assert_eq!(feed(&mut lanes, 0, &slow[2]), [torn(0), update(1, 11)]);
    assert!(!lanes.has_pending());
}

#[test]
fn a_new_head_aborts_the_in_flight_key_and_releases_what_waited_on_it() {
    let mut lanes = Lanes::default();
    feed(&mut lanes, 0, &cells(1, 10, 3)[0]);
    assert!(feed(&mut lanes, 1, &single(1, 11)).is_empty());
    assert_eq!(
        feed(&mut lanes, 0, &single(2, 5)),
        [torn(0), update(1, 11), update(0, 5)]
    );
}

#[test]
fn a_reconnect_hands_out_held_updates_in_order_before_the_gap() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &cells(1, 10, 3)[0]);
    assert!(feed(&mut lanes, 2, &single(1, 12)).is_empty());
    assert!(feed(&mut lanes, 1, &single(1, 11)).is_empty());
    close_with(&mut lanes, Cause::Reconnected);
    assert_eq!(
        seen(&mut lanes),
        [update(1, 11), update(2, 12), Seen::Gap(Cause::Reconnected)]
    );
    assert!(!lanes.has_pending());
}

#[test]
fn finishing_hands_out_held_updates_without_a_gap() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &cells(1, 10, 3)[0]);
    assert!(feed(&mut lanes, 1, &single(1, 11)).is_empty());
    finish(&mut lanes);
    assert_eq!(seen(&mut lanes), [update(1, 11)]);
    assert!(!lanes.has_pending());
}

fn finish_reading(lanes: &mut Lanes<Toy>, ring: &mut VecDeque<(usize, Vec<u8>)>, bound: usize) {
    with_writer(|writer| {
        lanes.complete_in_flight(bound, |lanes| {
            let (lane, cell) = ring.pop_front()?;
            lanes.accept(lane, Cell::decode(&cell), writer);
            Some(())
        });
        lanes.finish(writer);
    });
}

#[test]
fn a_stop_reads_the_update_in_flight_to_its_end_and_nothing_after_it() {
    let mut lanes = Lanes::<Toy>::default();
    let (slow, after) = (cells(1, 10, 3), single(2, 6));
    feed(&mut lanes, 0, &slow[0]);
    let mut ring = VecDeque::from([
        (1, single(2, 5)),
        (0, slow[1].clone()),
        (0, slow[2].clone()),
        (1, after.clone()),
    ]);
    finish_reading(&mut lanes, &mut ring, usize::MAX);
    assert_eq!(seen(&mut lanes), [update(1, 5), update(0, 10)]);
    assert_eq!(ring, [(1, after)]);
    assert!(!lanes.has_pending());
}

#[test]
fn a_stop_with_nothing_in_flight_reads_nothing() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &single(1, 10));
    let mut ring = VecDeque::from([(0, single(1, 11))]);
    finish_reading(&mut lanes, &mut ring, usize::MAX);
    assert_eq!(ring.len(), 1);
}

#[test]
fn a_stop_that_reaches_its_bound_drops_the_update_still_in_flight() {
    let mut lanes = Lanes::<Toy>::default();
    let slow = cells(1, 10, 3);
    feed(&mut lanes, 0, &slow[0]);
    let mut ring = VecDeque::from([(0, slow[1].clone()), (0, slow[2].clone())]);
    finish_reading(&mut lanes, &mut ring, 1);
    assert!(seen(&mut lanes).is_empty());
    assert_eq!(ring, [(0, slow[2].clone())]);
    assert!(!lanes.has_pending());
}

#[test]
fn after_a_reconnect_a_continuation_of_a_discarded_update_tears() {
    let mut lanes = Lanes::default();
    let slow = cells(1, 10, 2);
    feed(&mut lanes, 0, &slow[0]);
    close_with(&mut lanes, Cause::Reconnected);
    assert_eq!(seen(&mut lanes), [Seen::Gap(Cause::Reconnected)]);
    assert_eq!(feed(&mut lanes, 0, &slow[1]), [torn(0)]);
}

#[test]
fn an_older_version_read_later_on_another_lane_is_delivered_first() {
    let mut lanes = Lanes::<Toy>::new(8);
    let mut ring = Unread(vec![0, 0, 0, 1, 0, 1, 0, 0]);
    assert!(feed_read(&mut lanes, &mut ring, 3, &stamped(1, 2, 20)).is_empty());
    assert_eq!(
        feed_read(&mut lanes, &mut ring, 5, &stamped(1, 1, 10)),
        [update(5, 1), update(3, 2)]
    );
    assert!(!lanes.has_pending());
}

#[test]
fn a_lane_that_is_drained_blocks_nothing_and_one_with_a_backlog_holds_until_it_is_read() {
    let mut lanes = Lanes::<Toy>::new(8);
    let mut ring = Unread(vec![0, 0, 1, 0, 0, 1, 0, 0]);
    assert!(feed_read(&mut lanes, &mut ring, 2, &stamped(1, 1, 10)).is_empty());
    assert_eq!(
        feed_read(&mut lanes, &mut ring, 5, &stamped(2, 1, 11)),
        [update(2, 1), update(5, 1)]
    );
}

#[test]
fn an_update_is_released_at_once_when_every_other_lane_is_drained() {
    let mut lanes = Lanes::<Toy>::new(64);
    let mut ring = Unread(vec![0; 64]);
    ring.0[7] = 1;
    assert_eq!(
        feed_read(&mut lanes, &mut ring, 7, &stamped(1, 1, 10)),
        [update(7, 1)]
    );
}

#[test]
fn a_backlog_of_older_stamps_holds_a_newer_update_until_it_passes() {
    let mut lanes = Lanes::<Toy>::new(4);
    let mut ring = Unread(vec![0, 1, 0, 6]);
    assert!(feed_read(&mut lanes, &mut ring, 1, &stamped(1, 2, 50)).is_empty());
    let mut released = Vec::new();
    for (key, version, stamp) in [(5, 1, 10), (6, 1, 20), (7, 1, 30), (1, 1, 40), (8, 1, 45)] {
        released.extend(feed_read(
            &mut lanes,
            &mut ring,
            3,
            &stamped(key, version, stamp),
        ));
        assert!(released.iter().all(|seen| *seen != update(1, 2)));
    }
    released.extend(feed_read(&mut lanes, &mut ring, 3, &stamped(9, 1, 60)));
    let position = |wanted: Seen| released.iter().position(|seen| *seen == wanted);
    assert!(position(update(3, 1)).unwrap() < position(update(1, 2)).unwrap());
}

#[test]
fn equal_stamps_stay_held_until_every_other_lane_has_been_seen_drained() {
    let mut lanes = Lanes::<Toy>::new(4);
    let mut ring = Unread(vec![0, 2, 1, 1]);
    assert!(feed_read(&mut lanes, &mut ring, 1, &stamped(1, 2, 10)).is_empty());
    assert!(feed_read(&mut lanes, &mut ring, 2, &stamped(1, 1, 10)).is_empty());
    assert!(feed_read(&mut lanes, &mut ring, 1, &stamped(2, 1, 10)).is_empty());
    ring.0[3] = 0;
    lanes.settle(&ring);
    assert_eq!(seen(&mut lanes), [update(2, 1), update(1, 2), update(1, 1)]);
}

#[test]
fn nothing_is_held_once_every_lane_is_drained() {
    let mut lanes = Lanes::<Toy>::new(64);
    let mut ring = Unread(vec![0; 64]);
    let busy = [3, 17, 40, 63];
    for lane in busy {
        ring.0[lane] = 1;
    }
    for (lane, key) in busy.into_iter().zip(1..) {
        let released = feed_read(&mut lanes, &mut ring, lane, &stamped(key, 1, 5));
        assert_eq!(released.len(), if lane == 63 { 4 } else { 0 });
    }
    assert!(!lanes.has_pending());
}

#[test]
fn the_ring_is_not_asked_while_nothing_is_held() {
    struct Forbidden;
    impl Drained for Forbidden {
        fn is_lane_drained(&self, _: usize) -> Option<bool> {
            panic!("the ring was asked with nothing held")
        }
    }
    let mut lanes = Lanes::<Toy>::new(8);
    lanes.settle(&Forbidden);
}

#[test]
fn a_lane_the_ring_does_not_know_is_never_taken_for_drained() {
    struct Unknown;
    impl Drained for Unknown {
        fn is_lane_drained(&self, _: usize) -> Option<bool> {
            None
        }
    }
    let mut lanes = Lanes::<Toy>::new(8);
    accept(&mut lanes, 2, Cell::decode(&stamped(1, 1, 10)));
    lanes.settle(&Unknown);
    assert!(seen(&mut lanes).is_empty());
    assert!(lanes.has_pending());
}

#[test]
fn lanes_observed_drained_by_other_means_release_what_they_held() {
    let mut lanes = Lanes::<Toy>::new(0);
    accept(&mut lanes, 2, Cell::decode(&stamped(1, 1, 10)));
    accept(&mut lanes, 5, Cell::decode(&stamped(2, 1, 11)));
    assert!(seen(&mut lanes).is_empty());
    lanes.observe_drained([0, 1, 3, 4]);
    assert_eq!(seen(&mut lanes), [update(2, 1)]);
}

#[test]
fn a_quiet_ring_does_not_release_an_update_behind_an_in_flight_older_one() {
    let mut lanes = Lanes::<Toy>::new(8);
    feed_busy(&mut lanes, 0, &cells_stamped(1, 10, 3, 5)[0]);
    assert!(feed_busy(&mut lanes, 1, &stamped(1, 11, 9)).is_empty());
    lanes.idle();
    assert!(seen(&mut lanes).is_empty());
    assert!(lanes.has_pending());
}

#[test]
fn a_reconnect_and_the_end_of_a_capture_hand_out_what_is_held_in_order() {
    for close in [true, false] {
        let mut lanes = Lanes::<Toy>::new(8);
        assert!(feed_busy(&mut lanes, 3, &stamped(1, 2, 20)).is_empty());
        assert!(feed_busy(&mut lanes, 5, &stamped(1, 1, 10)).is_empty());
        let mut expected = vec![update(5, 1), update(3, 2)];
        if close {
            close_with(&mut lanes, Cause::Reconnected);
            expected.push(Seen::Gap(Cause::Reconnected));
        } else {
            finish(&mut lanes);
        }
        assert_eq!(seen(&mut lanes), expected);
    }
}

#[test]
fn the_held_queue_does_not_grow_when_updates_are_released_as_they_come() {
    let mut lanes = Lanes::<Toy>::new(8);
    feed(&mut lanes, 0, &single(1, 1));
    let capacity = (
        lanes.lanes[0].held.capacity(),
        lanes.fronts.capacity(),
        lanes.outbox.capacity(),
    );
    for version in 2..200 {
        assert_eq!(feed(&mut lanes, 0, &single(1, version)).len(), 1);
    }
    assert_eq!(
        (
            lanes.lanes[0].held.capacity(),
            lanes.fronts.capacity(),
            lanes.outbox.capacity()
        ),
        capacity
    );
}

fn seeds() -> u64 {
    if cfg!(miri) { 3 } else { 200 }
}

struct Xorshift(u64);

impl Xorshift {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

struct Queues(Vec<VecDeque<Vec<u8>>>);

impl Drained for Queues {
    fn is_lane_drained(&self, lane: usize) -> Option<bool> {
        self.0.get(lane).map(VecDeque::is_empty)
    }
}

impl Queues {
    fn non_empty(&self) -> Vec<usize> {
        (0..self.0.len())
            .filter(|lane| !self.0[*lane].is_empty())
            .collect()
    }
}

fn shuffled_run(seed: u64) -> Vec<(u8, u32)> {
    const LANES: usize = 8;
    const KEYS: usize = 3;
    const UPDATES: usize = 300;
    const BACKLOG: usize = 4;
    let mut random = Xorshift(seed);
    let mut lanes = Lanes::<Toy>::new(LANES);
    let mut queues = Queues(vec![VecDeque::new(); LANES]);
    let mut next_version = [0u32; KEYS];
    let (mut published, mut clock) = (0, 1u64);
    let mut delivered = Vec::new();
    let mut collect = |lanes: &mut Lanes<Toy>| {
        delivered.extend(lanes.drain().filter_map(|delivery| match delivery {
            Delivery::Update { output, .. } => Some((output.meta().key, output.meta().version)),
            Delivery::Gap(..) => None,
        }));
    };
    while published < UPDATES || !queues.non_empty().is_empty() {
        let lane = random.below(LANES);
        if published < UPDATES && random.below(2) == 0 && queues.0[lane].len() < BACKLOG {
            let key = random.below(KEYS);
            next_version[key] += 1;
            clock += random.below(2) as u64;
            queues.0[lane].push_back(stamped(key as u8, next_version[key], clock));
            published += 1;
            continue;
        }
        let readable = queues.non_empty();
        if readable.is_empty() {
            lanes.idle();
        } else {
            let lane = readable[random.below(readable.len())];
            let cell = queues.0[lane].pop_front().unwrap();
            accept(&mut lanes, lane, Cell::decode(&cell));
            lanes.settle(&queues);
        }
        collect(&mut lanes);
    }
    lanes.idle();
    collect(&mut lanes);
    delivered
}

#[test]
fn a_backlog_on_one_lane_does_not_hold_the_updates_of_the_others_until_it_is_read() {
    let mut lanes = Lanes::<Toy>::new(4);
    let mut ring = Unread(vec![50, 0, 1, 0]);
    let mut released_at = None;
    for step in 0..50u64 {
        feed_read(
            &mut lanes,
            &mut ring,
            0,
            &stamped(1, 1 + step as u32, 100 + step),
        );
        if step == 3 {
            let early = feed_read(&mut lanes, &mut ring, 2, &stamped(9, 1, 100));
            released_at = early.contains(&update(2, 1)).then_some(step);
        }
    }
    assert_eq!(released_at, Some(3));
}

#[test]
fn random_interleavings_of_causally_ordered_updates_never_invert_a_key() {
    for seed in 1..seeds() {
        let delivered = shuffled_run(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        assert_eq!(delivered.len(), 300, "seed {seed}");
        for key in 0..3 {
            let versions: Vec<u32> = delivered
                .iter()
                .filter(|(delivered_key, _)| *delivered_key == key)
                .map(|(_, version)| *version)
                .collect();
            assert!(
                versions.windows(2).all(|pair| pair[0] < pair[1]),
                "seed {seed} key {key}"
            );
        }
    }
}

#[test]
fn updates_held_on_different_lanes_are_handed_out_oldest_stamp_first() {
    let mut lanes = Lanes::<Toy>::new(4);
    let mut ring = Unread(vec![0, 1, 1, 1]);
    assert!(feed_read(&mut lanes, &mut ring, 3, &stamped(3, 3, 30)).is_empty());
    assert!(feed_read(&mut lanes, &mut ring, 2, &stamped(2, 2, 20)).is_empty());
    assert_eq!(
        feed_read(&mut lanes, &mut ring, 1, &stamped(1, 1, 10)),
        [update(1, 1), update(2, 2), update(3, 3)]
    );
}

#[test]
fn an_update_waits_for_an_older_version_with_its_stamp_behind_another_update() {
    let mut lanes = Lanes::<Toy>::new(2);
    let mut ring = Unread(vec![1, 2]);
    let mut released = feed_read(&mut lanes, &mut ring, 0, &stamped(1, 2, 5));
    released.extend(feed_read(&mut lanes, &mut ring, 1, &stamped(2, 7, 5)));
    released.extend(feed_read(&mut lanes, &mut ring, 1, &stamped(1, 1, 5)));
    assert_eq!(released, [update(1, 7), update(1, 1), update(0, 2)]);
}

#[test]
fn an_older_version_stamped_later_at_the_head_of_another_lane_is_delivered_first() {
    let mut lanes = Lanes::<Toy>::new(2);
    let mut ring = Unread(vec![1, 1]);
    assert!(feed_read(&mut lanes, &mut ring, 0, &stamped(1, 2, 10)).is_empty());
    assert_eq!(
        feed_read(&mut lanes, &mut ring, 1, &stamped(1, 1, 11)),
        [update(1, 1), update(0, 2)]
    );
    assert!(!lanes.has_pending());
}

#[test]
fn a_newer_version_waits_for_the_frontier_of_the_older_one_stamped_later_and_no_longer() {
    let mut lanes = Lanes::<Toy>::new(3);
    let mut ring = Unread(vec![1, 1, 2]);
    assert!(feed_read(&mut lanes, &mut ring, 0, &stamped(1, 2, 10)).is_empty());
    assert!(feed_read(&mut lanes, &mut ring, 2, &stamped(7, 1, 11)).is_empty());
    assert!(feed_read(&mut lanes, &mut ring, 1, &stamped(1, 1, 12)).is_empty());
    assert_eq!(
        feed_read(&mut lanes, &mut ring, 2, &stamped(8, 1, 13)),
        [update(1, 1), update(0, 2), update(2, 1), update(2, 1)]
    );
    assert!(!lanes.has_pending());
}

#[test]
fn versions_stamped_in_reverse_at_the_heads_of_three_lanes_are_delivered_oldest_first() {
    let mut lanes = Lanes::<Toy>::new(3);
    assert!(feed_busy(&mut lanes, 0, &stamped(1, 3, 10)).is_empty());
    assert!(feed_busy(&mut lanes, 1, &stamped(1, 2, 11)).is_empty());
    assert!(feed_busy(&mut lanes, 2, &stamped(1, 1, 12)).is_empty());
    lanes.idle();
    assert_eq!(seen(&mut lanes), [update(2, 1), update(1, 2), update(0, 3)]);
}

#[test]
fn an_older_version_stamped_later_behind_the_head_of_its_lane_does_not_hold_the_newer_one() {
    let mut lanes = Lanes::<Toy>::new(3);
    assert!(feed_busy(&mut lanes, 0, &stamped(1, 2, 10)).is_empty());
    assert!(feed_busy(&mut lanes, 1, &stamped(2, 5, 11)).is_empty());
    assert!(feed_busy(&mut lanes, 1, &stamped(1, 1, 12)).is_empty());
    lanes.idle();
    assert_eq!(seen(&mut lanes), [update(0, 2), update(1, 5), update(1, 1)]);
    assert!(!lanes.has_pending());
}

#[test]
fn an_older_head_that_is_itself_withheld_behind_another_lane_does_not_stall_the_newer_one() {
    let mut lanes = Lanes::<Toy>::new(3);
    assert!(feed_busy(&mut lanes, 0, &stamped(1, 3, 10)).is_empty());
    assert!(feed_busy(&mut lanes, 1, &stamped(1, 2, 12)).is_empty());
    assert!(feed_busy(&mut lanes, 2, &stamped(9, 1, 12)).is_empty());
    assert!(feed_busy(&mut lanes, 2, &stamped(1, 1, 12)).is_empty());
    lanes.idle();
    assert_eq!(
        seen(&mut lanes),
        [update(0, 3), update(2, 1), update(2, 1), update(1, 2)]
    );
    assert!(!lanes.has_pending());
}

#[test]
fn headers_that_precede_each_other_in_a_circle_across_lanes_are_all_delivered() {
    let mut lanes = Lanes::<Toy>::new(3);
    assert!(feed_busy(&mut lanes, 0, &stamped(1, 2, 10)).is_empty());
    assert!(feed_busy(&mut lanes, 0, &stamped(2, 1, 11)).is_empty());
    assert!(feed_busy(&mut lanes, 1, &stamped(2, 2, 12)).is_empty());
    assert!(feed_busy(&mut lanes, 1, &stamped(1, 1, 13)).is_empty());
    lanes.idle();
    assert_eq!(seen(&mut lanes).len(), 4);
    assert!(!lanes.has_pending());
}

fn skewed_run(seed: u64) -> (usize, usize) {
    const LANES: usize = 6;
    const KEYS: usize = 3;
    const UPDATES: usize = 300;
    const SKEW: usize = 4;
    let mut random = Xorshift(seed);
    let mut lanes = Lanes::<Toy>::new(LANES);
    let mut queues = Queues(vec![VecDeque::new(); LANES]);
    let mut last_stamp = [0u64; LANES];
    let (mut published, mut delivered, mut clock) = (0, 0, SKEW as u64);
    while published < UPDATES || !queues.non_empty().is_empty() {
        let lane = random.below(LANES);
        if published < UPDATES && random.below(2) == 0 {
            published += 1;
            clock += 1;
            let skewed = clock - random.below(SKEW) as u64;
            last_stamp[lane] = last_stamp[lane].max(skewed);
            let key = random.below(KEYS) as u8;
            queues.0[lane].push_back(stamped(key, published as u32, last_stamp[lane]));
            continue;
        }
        let readable = queues.non_empty();
        if readable.is_empty() {
            lanes.idle();
        } else {
            let lane = readable[random.below(readable.len())];
            let cell = queues.0[lane].pop_front().unwrap();
            accept(&mut lanes, lane, Cell::decode(&cell));
            lanes.settle(&queues);
        }
        delivered += seen(&mut lanes).len();
    }
    lanes.idle();
    delivered += seen(&mut lanes).len();
    assert!(!lanes.has_pending(), "seed {seed}");
    (delivered, UPDATES)
}

#[test]
fn random_interleavings_whose_stamps_disagree_with_their_versions_deliver_every_update() {
    for seed in 1..seeds() {
        let (delivered, published) = skewed_run(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        assert_eq!(delivered, published, "seed {seed}");
    }
}

#[test]
fn at_the_bound_of_held_updates_the_stalled_older_version_is_torn_once_and_the_oldest_released() {
    const BOUND: usize = 4;
    let mut lanes = Lanes::<Toy>::new(2);
    lanes.held_bound = BOUND;
    let stalled = cells_stamped(1, 10, 3, 5);
    assert!(feed(&mut lanes, 0, &stalled[0]).is_empty());
    for version in 11..11 + BOUND as u32 {
        assert!(feed(&mut lanes, 1, &stamped(1, version, 9)).is_empty());
    }
    assert_eq!(lanes.held, BOUND);
    let released = feed(&mut lanes, 1, &stamped(1, 99, 9));
    let mut expected = vec![torn(0)];
    expected.extend((11..11 + BOUND as u32).map(|version| update(1, version)));
    expected.push(update(1, 99));
    assert_eq!(released, expected);
    assert!(feed(&mut lanes, 0, &stalled[1]).is_empty());
    assert!(feed(&mut lanes, 0, &stalled[2]).is_empty());
    assert!(!lanes.has_pending());
}

#[test]
fn the_bound_of_held_updates_releases_the_oldest_even_behind_a_lane_that_never_drains() {
    const BOUND: usize = 8;
    let mut lanes = Lanes::<Toy>::new(2);
    lanes.held_bound = BOUND;
    let mut released = Vec::new();
    for version in 1..=3 * BOUND as u32 {
        released.extend(feed_busy(
            &mut lanes,
            0,
            &stamped(1, version, u64::from(version)),
        ));
        assert!(lanes.held <= BOUND);
    }
    let expected: Vec<Seen> = (1..=2 * BOUND as u32)
        .map(|version| update(0, version))
        .collect();
    assert_eq!(released, expected);
}

struct Counting {
    ring: Unread,
    asked: std::cell::Cell<usize>,
}

impl Drained for Counting {
    fn is_lane_drained(&self, lane: usize) -> Option<bool> {
        self.asked.set(self.asked.get() + 1);
        self.ring.is_lane_drained(lane)
    }
}

#[test]
fn a_cell_read_while_many_updates_are_held_asks_the_ring_once() {
    const HELD: usize = 1_000;
    let mut lanes = Lanes::<Toy>::new(4);
    let mut ring = Counting {
        ring: Unread(vec![1, 0, HELD + 1, 0]),
        asked: std::cell::Cell::new(0),
    };
    let mut read = |lanes: &mut Lanes<Toy>, stamp: u64| {
        ring.ring.0[2] -= 1;
        accept(lanes, 2, Cell::decode(&stamped(1, stamp as u32, stamp)));
        lanes.settle(&ring);
        ring.asked.replace(0)
    };
    for stamp in 1..=HELD as u64 {
        read(&mut lanes, stamp);
    }
    assert_eq!(lanes.lanes[2].held.len(), HELD);
    assert_eq!(read(&mut lanes, HELD as u64 + 1), 1);
    assert!(seen(&mut lanes).is_empty());
}

fn round_robin_run(seed: u64) -> (usize, usize) {
    const LANES: usize = 8;
    const RETAINED: usize = 24;
    const PUBLISHES: usize = 600;
    let mut random = Xorshift(seed);
    let mut lanes = Lanes::<Toy>::new(LANES);
    let mut queues = Queues(vec![VecDeque::new(); LANES]);
    let mut clock = 0u64;
    for (lane, queue) in queues.0.iter_mut().enumerate() {
        let start = random.below(RETAINED * LANES) as u64;
        for index in 0..random.below(RETAINED + 1) {
            let stamp = start + index as u64 * (1 + lane as u64);
            clock = clock.max(stamp);
            queue.push_back(stamped(lane as u8, index as u32, stamp));
        }
    }
    let (mut published, mut next, mut peak) = (0, 0, 0);
    while published < PUBLISHES || !queues.non_empty().is_empty() {
        let lane = random.below(LANES);
        if published < PUBLISHES && random.below(2) == 0 && queues.0[lane].len() < RETAINED {
            clock += 1;
            queues.0[lane].push_back(stamped(lane as u8, u32::MAX, clock));
            published += 1;
            continue;
        }
        let Some(lane) = (0..LANES)
            .map(|offset| (next + offset) % LANES)
            .find(|lane| !queues.0[*lane].is_empty())
        else {
            lanes.idle();
            continue;
        };
        next = lane + 1;
        let cell = queues.0[lane].pop_front().unwrap();
        accept(&mut lanes, lane, Cell::decode(&cell));
        lanes.settle(&queues);
        seen(&mut lanes);
        peak = peak.max(
            lanes
                .lanes
                .iter()
                .map(|lane| lane.held.len())
                .max()
                .unwrap_or(0),
        );
    }
    lanes.idle();
    seen(&mut lanes);
    assert!(!lanes.has_pending());
    (peak, RETAINED)
}

#[test]
fn a_round_robin_read_holds_at_most_the_retained_cells_plus_one_update_per_lane() {
    for seed in 1..seeds() {
        let (peak, retained) = round_robin_run(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        assert!(peak <= retained + 1, "seed {seed}: {peak} held");
    }
}

fn dropped(lane: u32, events: u64) -> Seen {
    Seen::Gap(Cause::Dropped { lane, events })
}

fn missed(lane: u32, events: u64) -> Seen {
    Seen::Gap(Cause::MissedBeforeAttach { lane, events })
}

fn single_at(key: u8, version: u32, seq: u64) -> Vec<u8> {
    cells_at(key, version, 1, seq).remove(0)
}

#[test]
fn a_jump_in_the_lane_sequence_is_one_gap_with_the_exact_count_before_the_next_update() {
    let mut lanes = Lanes::<Toy>::default();
    assert_eq!(feed(&mut lanes, 2, &single_at(1, 1, 0)), [update(2, 1)]);
    assert_eq!(feed(&mut lanes, 2, &single_at(2, 2, 1)), [update(2, 2)]);
    assert_eq!(
        feed(&mut lanes, 2, &single_at(3, 3, 5)),
        [dropped(2, 3), update(2, 3)]
    );
    assert_eq!(feed(&mut lanes, 2, &single_at(4, 4, 6)), [update(2, 4)]);
}

#[test]
fn the_lanes_count_every_cell_they_were_given() {
    let mut lanes = Lanes::<Toy>::default();
    let three = cells_at(1, 1, 3, 0);
    for (lane, cell) in [(0, &single_at(2, 2, 5)), (1, &three[0]), (1, &three[1])] {
        accept(&mut lanes, lane, Cell::decode(cell));
    }
    accept(&mut lanes, 2, Err(ReadError::PointerSizedReadError));
    lanes.idle();
    assert_eq!(lanes.cells(), 4);
}

fn single_bounded(version: u32, seq: u64, horizon: u64) -> Vec<u8> {
    let origin = Origin {
        nonce: 1,
        seq,
        horizon,
    };
    encode_chunks::<Toy>(&ToyHeader { key: 1, version }, b"x", origin, 0).remove(0)
}

fn lost_of(lanes: &mut Lanes<Toy>) -> Vec<Lost> {
    lanes
        .drain()
        .filter_map(|delivery| match delivery {
            Delivery::Gap(_, lost) => Some(lost),
            Delivery::Update { .. } => None,
        })
        .collect()
}

#[test]
fn a_loss_is_bounded_by_the_lane_horizon_even_when_the_revealing_update_is_older() {
    let mut lanes = Lanes::<Toy>::default();
    accept(&mut lanes, 0, Cell::decode(&single_bounded(100, 0, 100)));
    accept(&mut lanes, 0, Cell::decode(&single_bounded(100, 2, 101)));
    lanes.idle();
    assert_eq!(lost_of(&mut lanes), [Lost::AtMost(101)]);
}

#[test]
fn what_was_missed_before_the_attach_is_bounded_by_the_lane_horizon() {
    let mut lanes = Lanes::<Toy>::default();
    accept(&mut lanes, 3, Cell::decode(&single_bounded(7, 40, 90)));
    lanes.idle();
    assert_eq!(lost_of(&mut lanes), [Lost::AtMost(90)]);
}

#[test]
fn tears_and_reconnects_have_no_known_bound() {
    let mut lanes = Lanes::<Toy>::default();
    accept(&mut lanes, 1, Err(ReadError::PointerSizedReadError));
    close_with(&mut lanes, Cause::Reconnected);
    assert_eq!(lost_of(&mut lanes), [Lost::Unknown, Lost::Unknown]);
}

#[test]
fn a_loss_on_one_lane_is_not_charged_to_another() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 1, &single_at(1, 1, 0));
    feed(&mut lanes, 2, &single_at(2, 2, 0));
    assert_eq!(
        feed(&mut lanes, 1, &single_at(3, 3, 2)),
        [dropped(1, 1), update(1, 3)]
    );
    assert_eq!(feed(&mut lanes, 2, &single_at(4, 4, 1)), [update(2, 4)]);
}

#[test]
fn the_first_head_on_a_lane_reports_what_was_published_before_the_attach() {
    let mut lanes = Lanes::<Toy>::default();
    assert_eq!(
        feed(&mut lanes, 5, &single_at(1, 1, 40)),
        [missed(5, 40), update(5, 1)]
    );
    assert_eq!(feed(&mut lanes, 6, &single_at(2, 2, 0)), [update(6, 2)]);
}

#[test]
fn a_lane_read_from_its_first_event_reports_nothing_missed() {
    let mut lanes = Lanes::<Toy>::default();
    for seq in 0..4u64 {
        assert_eq!(
            feed(&mut lanes, 3, &single_at(1, seq as u32, seq)),
            [update(3, seq as u32)]
        );
    }
}

#[test]
fn a_restarted_lane_reports_no_bogus_loss() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &single_at(1, 1, 900));
    let restarted = encode_chunks::<Toy>(
        &ToyHeader { key: 1, version: 2 },
        b"x",
        Origin {
            nonce: 2,
            seq: 0,
            horizon: 0,
        },
        0,
    );
    assert_eq!(feed(&mut lanes, 0, &restarted[0]), [update(0, 2)]);
}

#[test]
fn a_loss_is_reported_before_its_multi_chunk_update_not_before_its_head() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &single_at(1, 1, 0));
    let slow = cells_at(2, 2, 3, 4);
    assert!(feed(&mut lanes, 0, &slow[0]).is_empty());
    assert!(feed(&mut lanes, 0, &slow[1]).is_empty());
    assert_eq!(feed(&mut lanes, 0, &slow[2]), [dropped(0, 3), update(0, 2)]);
}

#[test]
fn a_loss_travels_with_its_update_while_the_fence_holds_it() {
    let mut lanes = Lanes::<Toy>::new(8);
    feed(&mut lanes, 3, &single_at(1, 1, 0));
    assert!(feed_busy(&mut lanes, 3, &single_at(1, 3, 2)).is_empty());
    assert!(feed_busy(&mut lanes, 5, &single_at(1, 2, 0)).is_empty());
    lanes.idle();
    assert_eq!(
        seen(&mut lanes),
        [update(5, 2), dropped(3, 1), update(3, 3)]
    );
}

#[test]
fn a_loss_whose_update_is_torn_is_reported_before_the_tear() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &single_at(1, 1, 0));
    let slow = cells_at(2, 2, 3, 3);
    feed(&mut lanes, 0, &slow[0]);
    assert_eq!(feed(&mut lanes, 0, &slow[2]), [dropped(0, 2), torn(0)]);
}

#[test]
fn a_loss_pending_on_an_unfinished_update_is_reported_when_the_reader_closes() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &single_at(1, 1, 0));
    feed(&mut lanes, 0, &cells_at(2, 2, 3, 3)[0]);
    close_with(&mut lanes, Cause::Reconnected);
    assert_eq!(
        seen(&mut lanes),
        [dropped(0, 2), Seen::Gap(Cause::Reconnected)]
    );
}

#[test]
fn after_a_reconnect_the_first_head_of_a_lane_that_goes_on_reports_what_it_published_in_between() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &single_at(1, 1, 0));
    feed(&mut lanes, 1, &single_at(2, 1, 0));
    close_with(&mut lanes, Cause::Reconnected);
    seen(&mut lanes);
    assert_eq!(
        feed(&mut lanes, 0, &single_at(1, 2, 6)),
        [missed(0, 5), update(0, 2)]
    );
    assert_eq!(feed(&mut lanes, 1, &single_at(2, 2, 1)), [update(1, 2)]);
    assert_eq!(feed(&mut lanes, 0, &single_at(1, 3, 7)), [update(0, 3)]);
    assert_eq!(
        feed(&mut lanes, 0, &single_at(1, 4, 9)),
        [dropped(0, 1), update(0, 4)]
    );
}

#[test]
fn after_a_reconnect_the_first_head_of_a_new_publisher_reports_all_it_published_before() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &single_at(1, 1, 9));
    close_with(&mut lanes, Cause::Reconnected);
    seen(&mut lanes);
    let restarted = |version: u32, seq: u64| {
        let origin = Origin {
            nonce: 2,
            seq,
            horizon: 0,
        };
        cells_from(1, version, 1, origin, 0).remove(0)
    };
    assert_eq!(
        feed(&mut lanes, 0, &restarted(2, 4)),
        [missed(0, 4), update(0, 2)]
    );
    assert_eq!(feed(&mut lanes, 0, &restarted(3, 5)), [update(0, 3)]);
    assert_eq!(
        feed(&mut lanes, 3, &single_at(1, 4, 2)),
        [missed(3, 2), update(3, 4)]
    );
}

#[test]
fn a_reader_that_recovered_its_slot_counts_from_the_heads_it_read_and_is_new_to_the_other_lanes_after_a_reconnect()
 {
    let mut lanes = Lanes::<Toy>::joined(2, Joined::Recovered);
    assert_eq!(feed(&mut lanes, 0, &single_at(1, 1, 40)), [update(0, 1)]);
    close_with(&mut lanes, Cause::Reconnected);
    seen(&mut lanes);
    assert_eq!(
        feed(&mut lanes, 0, &single_at(1, 2, 43)),
        [missed(0, 2), update(0, 2)]
    );
    assert_eq!(
        feed(&mut lanes, 1, &single_at(2, 2, 5)),
        [missed(1, 5), update(1, 2)]
    );
}

#[test]
fn a_close_that_is_not_a_reconnect_does_not_count_the_next_head_as_missed() {
    let mut lanes = Lanes::<Toy>::default();
    feed(&mut lanes, 0, &single_at(1, 1, 0));
    close_with(&mut lanes, Cause::Torn { lane: 0 });
    seen(&mut lanes);
    assert_eq!(feed(&mut lanes, 0, &single_at(1, 2, 6)), [update(0, 2)]);
}

#[test]
fn the_reported_losses_add_up_to_the_publishes_that_never_arrived() {
    for seed in 1..seeds() / 4 + 2 {
        let mut random = Xorshift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let mut lanes = Lanes::<Toy>::default();
        let (mut arrived, mut reported, mut last_seq) = (0u64, 0u64, 0u64);
        let attach_at = random.below(20) as u64;
        for seq in 0..400u64 {
            let lane_dropped = seq < attach_at || random.below(4) == 0;
            if lane_dropped {
                continue;
            }
            accept(&mut lanes, 0, Cell::decode(&single_at(1, seq as u32, seq)));
            lanes.idle();
            arrived += 1;
            last_seq = seq;
            for delivery in lanes.drain() {
                if let Delivery::Gap(
                    Cause::Dropped { events, .. } | Cause::MissedBeforeAttach { events, .. },
                    _,
                ) = delivery
                {
                    reported += events;
                }
            }
        }
        assert_eq!(reported, last_seq + 1 - arrived, "seed {seed}");
    }
}

#[test]
fn interleaved_lanes_assemble_in_place_and_relocate_across_a_seal() {
    const LANES: usize = 6;
    const FILLER: usize = 1_500;
    const VERSION: u32 = 7;
    let Opened {
        mut writer,
        mut ports,
        ..
    } = open_tiny::<ToyMeta>(TOY_SEGMENT, 12, 1);
    let mut lanes = Lanes::<Toy>::default();
    let updates: Vec<Vec<Vec<u8>>> = (0..LANES)
        .map(|lane| cells(lane as u8 + 1, VERSION, lane + 1))
        .collect();
    for round in 0..LANES {
        for (lane, cells) in updates.iter().enumerate() {
            if let Some(cell) = cells.get(round) {
                lanes.accept(lane, Cell::decode(cell), &mut writer);
            }
        }
        for _ in 0..3 {
            writer.put(&[0; FILLER], ToyMeta { key: 0, version: 0 }, 0);
        }
    }
    lanes.idle();

    let delivered: Vec<_> = lanes.drain().collect();
    assert_eq!(delivered.len(), LANES);
    for delivery in &delivered {
        let Delivery::Update { lane, output } = delivery else {
            panic!("only updates were expected");
        };
        let expected: Vec<u8> = (0..(lane + 1) * CAPACITY)
            .map(|index| index as u8)
            .collect();
        assert_eq!(writer.wire(output), expected.as_slice(), "lane {lane}");
    }
    delivered
        .into_iter()
        .for_each(|delivery| delivery.commit(&mut writer));
    writer.end_sweep(SweepStats::default());

    assert!(
        writer.relocations() >= 1,
        "a seal must have crossed an open draft"
    );
    let port = &mut ports[0];
    let mut cursor = port.start();
    let mut found = 0;
    while let JournalRead::Record(record) = port.read(&mut cursor) {
        let KindRef::Event(event) = record.kind() else {
            continue;
        };
        if event.meta.key == 0 {
            continue;
        }
        let chunks = usize::from(event.meta.key);
        let expected: Vec<u8> = (0..chunks * CAPACITY).map(|index| index as u8).collect();
        assert_eq!(event.payload.bytes(), expected.as_slice());
        found += 1;
    }
    assert_eq!(found, LANES);
}

mod held_cost {
    use super::*;
    use std::time::Instant;

    fn held(lanes: &Lanes<Toy>) -> usize {
        lanes.lanes.iter().map(|lane| lane.held.len()).sum()
    }

    fn drop_outbox(lanes: &mut Lanes<Toy>) -> usize {
        let mut n = 0;
        while let Some(delivery) = lanes.pop() {
            if let Delivery::Update { output, .. } = delivery {
                with_writer(|writer| writer.commit(output));
                n += 1;
            }
        }
        n
    }

    fn timed_step(lanes: &mut Lanes<Toy>, ring: &mut Unread, lane: usize, cell: &[u8]) -> u64 {
        ring.0[lane] += 1;
        let start = Instant::now();
        ring.0[lane] -= 1;
        with_writer(|writer| lanes.accept(lane, Cell::decode(cell), writer));
        lanes.settle(ring);
        let ns = start.elapsed().as_nanos() as u64;
        drop_outbox(lanes);
        ns
    }

    fn quantiles(mut v: Vec<u64>) -> (u64, u64, u64) {
        v.sort_unstable();
        (v[v.len() / 10], v[v.len() / 2], v[v.len() * 9 / 10])
    }

    fn later(i: usize) -> Vec<u8> {
        stamped((i % 250) as u8, 1, 100 + i as u64)
    }

    fn held_at(lane_count: usize, spread: usize, target: usize) -> (u64, u64, u64, usize) {
        let (trials, window) = if target <= 100 {
            (60, 1)
        } else {
            (1, 64.min(target / 4))
        };
        let mut samples = Vec::new();
        let mut observed = 0;
        for _ in 0..trials {
            let mut lanes = Lanes::<Toy>::new(lane_count);
            let mut ring = Unread(vec![0; lane_count]);
            ring.0[0] = usize::MAX / 2;
            let big = cells_stamped(200, 1, 2, 1);
            accept(&mut lanes, 0, Cell::decode(&big[0]));
            let lo = target.saturating_sub(window / 2);
            let total = lo + window.max(1) + 1;
            let cells: Vec<Vec<u8>> = (0..total).map(later).collect();
            for (i, cell) in cells.iter().enumerate() {
                let lane = 1 + i % spread;
                let held_before = held(&lanes);
                let ns = timed_step(&mut lanes, &mut ring, lane, cell);
                if held_before >= lo && held_before < lo + window.max(1) {
                    samples.push(ns);
                    observed += held_before;
                }
            }
        }
        let n = samples.len().max(1);
        let (p10, med, p90) = quantiles(samples);
        (p10, med, p90, observed / n)
    }

    #[test]
    #[ignore = "benchmark printer, run with --ignored --nocapture"]
    fn per_cell_cost_versus_held() {
        let targets = [0usize, 10, 100, 1000, 2701, 5491, 10000];
        for (lane_count, spread) in [(64, 1), (64, 3), (64, 16), (16, 1), (8, 1)] {
            println!("lanes={lane_count} later-updates spread over {spread} lane(s)");
            for &target in &targets {
                let (p10, med, p90, mean_held) = held_at(lane_count, spread, target);
                println!(
                    "  held~{target:>6} (mean {mean_held:>6}) ns/cell p10={p10:>8} median={med:>8} p90={p90:>8}"
                );
            }
        }
    }

    fn large_update(chunks: usize, r: usize, spread: usize) {
        let lane_count = 64;
        let mut lanes = Lanes::<Toy>::new(lane_count);
        let mut ring = Unread(vec![0; lane_count]);
        let big = cells_stamped(200, 1, chunks, 1);
        ring.0[0] = chunks;
        let mut next = 0usize;
        let total_later = r * (chunks - 1);
        let later_cells: Vec<Vec<u8>> = (0..total_later).map(later).collect();
        let mut peak = 0;
        let mut delivered = 0;
        let mut tail = Vec::new();
        let mut last_step = 0u64;
        let start = Instant::now();
        for (k, chunk) in big.iter().enumerate() {
            ring.0[0] -= 1;
            let t = Instant::now();
            with_writer(|writer| lanes.accept(0, Cell::decode(chunk), writer));
            lanes.settle(&ring);
            last_step = t.elapsed().as_nanos() as u64;
            delivered += drop_outbox(&mut lanes);
            peak = peak.max(held(&lanes));
            if k + 1 == chunks {
                break;
            }
            for _ in 0..r {
                let cell = &later_cells[next];
                let lane = 1 + next % spread;
                next += 1;
                let ns = timed_step(&mut lanes, &mut ring, lane, cell);
                if k + 2 >= chunks {
                    tail.push(ns);
                }
                peak = peak.max(held(&lanes));
            }
        }
        delivered += drop_outbox(&mut lanes);
        let total = start.elapsed();
        let (_, med_tail, _) = if tail.is_empty() {
            (0, 0, 0)
        } else {
            quantiles(tail)
        };
        println!(
            "  chunks={chunks:>5} R={r:>2} total={:>10.3} ms peak_held={peak:>6} median ns/cell at end={med_tail:>8} last-chunk step (release burst)={:>8.3} ms delivered={delivered} held_now={}",
            total.as_secs_f64() * 1e3,
            last_step as f64 / 1e6,
            held(&lanes)
        );
    }

    #[test]
    #[ignore = "benchmark printer, run with --ignored --nocapture"]
    fn large_update_stall() {
        for chunks in [271usize, 2701] {
            for r in [0usize, 1, 3, 10] {
                large_update(chunks, r, 3);
            }
        }
    }

    #[test]
    #[ignore = "benchmark printer, run with --ignored --nocapture"]
    fn steady_state_with_nothing_held() {
        const UPDATES: usize = 200_000;
        for lane_count in [16usize, 64] {
            let mut lanes = Lanes::<Toy>::new(lane_count);
            let ring = Unread(vec![0; lane_count]);
            let cells: Vec<Vec<u8>> = (0..lane_count)
                .map(|lane| stamped(lane as u8, 1, 1))
                .collect();
            let mut delivered = 0;
            let start = Instant::now();
            for i in 0..UPDATES {
                let lane = i % lane_count;
                with_writer(|writer| lanes.accept(lane, Cell::decode(&cells[lane]), writer));
                lanes.settle(&ring);
                delivered += drop_outbox(&mut lanes);
            }
            println!(
                "  steady lanes={lane_count}: {:.1} ns per update (accept + settle + commit), delivered={delivered}, held_end={}",
                start.elapsed().as_nanos() as f64 / UPDATES as f64,
                held(&lanes)
            );
        }
    }

    #[test]
    #[ignore = "benchmark printer, run with --ignored --nocapture"]
    fn catch_up_after_attach() {
        const LANES: usize = 16;
        let backlog: usize = std::env::var("CATCH_BACKLOG")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(5491);
        for (name, offset, step) in [
            ("overlap offset 2000/lane step 3", 2000u64, 3u64),
            ("fully interleaved", 1, 16),
            ("disjoint", 30000, 3),
        ] {
            let mut lanes = Lanes::<Toy>::new(LANES);
            let mut ring = Unread(vec![backlog; LANES]);
            let cells: Vec<Vec<Vec<u8>>> = (0..LANES)
                .map(|lane| {
                    (0..backlog)
                        .map(|j| {
                            let stamp = 10 + lane as u64 * offset + j as u64 * step;
                            stamped((j % 250) as u8, 1 + (lane as u32), stamp)
                        })
                        .collect()
                })
                .collect();
            let mut peak = 0;
            let mut delivered = 0;
            let start = Instant::now();
            for j in 0..backlog {
                for (lane, column) in cells.iter().enumerate() {
                    ring.0[lane] -= 1;
                    with_writer(|writer| lanes.accept(lane, Cell::decode(&column[j]), writer));
                    lanes.settle(&ring);
                    delivered += drop_outbox(&mut lanes);
                    peak = peak.max(held(&lanes));
                }
            }
            println!(
                "  {name}: backlog={backlog} cells={} total={:.3} ms peak_held={peak} delivered={delivered} held_end={}",
                backlog * LANES,
                start.elapsed().as_secs_f64() * 1e3,
                held(&lanes)
            );
        }
    }
}
