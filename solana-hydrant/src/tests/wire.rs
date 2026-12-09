use super::support::{self, Update};

use {
    crate::{
        account_assembly::AccountLanes,
        account_event::{AccountHeader, AccountUpdate, CHUNK_CAPACITY},
        filter::{AccountFilter, DataSlice},
        subscription::Subscription,
        wire::{self, Sliced},
    },
    bytes::Bytes,
    grpc_hydrant::frames::{Frames, Framing, HTTP2_FRAME_SIZE},
    hydrant::{
        journal::Writer,
        ring::{Cell, Delivery, Publishable, SweepClock},
    },
    prost::Message,
    std::{
        sync::Arc,
        time::{SystemTime, UNIX_EPOCH},
    },
    yellowstone_grpc_proto::geyser::{
        SubscribeUpdate, SubscribeUpdateAccount, SubscribeUpdateAccountInfo,
        subscribe_update::UpdateOneof,
    },
};

fn expected(update: &Update, filters: Vec<String>, slice: &DataSlice) -> SubscribeUpdate {
    let header = &update.header;
    SubscribeUpdate {
        filters,
        update_oneof: Some(UpdateOneof::Account(SubscribeUpdateAccount {
            account: Some(SubscribeUpdateAccountInfo {
                pubkey: header.pubkey.to_bytes().to_vec(),
                lamports: header.lamports,
                owner: header.owner.to_bytes().to_vec(),
                executable: header.executable,
                rent_epoch: header.rent_epoch,
                data: slice.parts(update.data()).flatten().copied().collect(),
                write_version: header.write_version,
                txn_signature: header
                    .txn_signature
                    .map(|signature| signature.as_ref().to_vec()),
            }),
            slot: header.slot,
            is_startup: false,
            bank_id: Some(header.bank_id),
        })),
        created_at: None,
    }
}

fn message(head: &Bytes, tail: &Bytes) -> Vec<u8> {
    [&head[..], &tail[..]].concat()
}

fn subscription_named(name: &str, slice: DataSlice) -> Subscription {
    let filter = AccountFilter::unconstrained(wire::filter_name(name));
    Subscription::new(vec![Arc::new(filter)], slice)
}

fn chunks_of(update: &Update, subscription: &Subscription) -> Vec<Bytes> {
    let mut frames = Frames::default();
    let event = update.event();
    let sliced = Sliced::new(&update.meta, update.payload(), &subscription.slice);
    frames.push(sliced.head(subscription.names(1, &event)), sliced);
    std::iter::from_fn(|| frames.take()).collect()
}

fn unframed(chunks: &[Bytes]) -> Vec<u8> {
    let framed = chunks.concat();
    let declared = u32::from_be_bytes(framed[1..support::GRPC_MESSAGE_HEADER].try_into().unwrap());
    assert_eq!(framed[0], 0);
    assert_eq!(
        declared as usize,
        framed.len() - support::GRPC_MESSAGE_HEADER
    );
    framed[support::GRPC_MESSAGE_HEADER..].to_vec()
}

#[test]
fn every_capture_update_framed_in_the_arena_equals_prost() {
    let records = support::capture_accounts();
    assert!(records.len() > 100);
    let head = wire::filter_name("all");
    for record in &records {
        let update = record;
        let bytes = message(&head, record.wire());

        let decoded = SubscribeUpdate::decode(&bytes[..]).unwrap();
        let created_at = decoded.created_at;
        assert!(created_at.is_some());
        let mut canonical = expected(update, vec!["all".into()], &DataSlice::whole());
        canonical.created_at = created_at;
        assert_eq!(decoded, canonical);
        assert_eq!(bytes, canonical.encode_to_vec());
    }
}

#[test]
fn a_slice_is_framed_at_send_time_and_matches_prost() {
    let subscription = subscription_named("sliced", DataSlice::from_ranges(vec![0..4, 8..12]));
    for update in support::capture_accounts().iter().take(200) {
        let message = unframed(&chunks_of(update, &subscription));

        let decoded = SubscribeUpdate::decode(&message[..]).unwrap();
        let mut canonical = expected(update, vec!["sliced".into()], &subscription.slice);
        canonical.created_at = decoded.created_at;
        assert_eq!(decoded, canonical);
        assert_eq!(message, canonical.encode_to_vec());
    }
}

#[test]
fn slices_of_inline_and_large_payloads_match_prost() {
    let inline = Update::new(support::header(5, 6), (0..200u8).collect::<Vec<_>>());
    let ranges = DataSlice::from_ranges(vec![0..32, 100..132]);
    let subscription = subscription_named("i", ranges);
    let decoded = SubscribeUpdate::decode(inline.wire().as_ref()).unwrap();
    let mut canonical = expected(&inline, vec!["i".into()], &subscription.slice);
    canonical.created_at = decoded.created_at;
    assert_eq!(
        unframed(&chunks_of(&inline, &subscription)),
        canonical.encode_to_vec()
    );

    let data: Vec<u8> = (0..(1 << 20)).map(|index| (index % 251) as u8).collect();
    let mut header = support::header(901, 77);
    header.lamports = 500_000;
    header.executable = true;
    header.txn_signature = Some([9u8; 64].into());
    let update = Update::new(header, data);
    let whole_decoded = SubscribeUpdate::decode(update.wire().as_ref()).unwrap();

    let small = subscription_named("s", DataSlice::from_ranges(vec![0..32, 100..132]));
    let chunks = chunks_of(&update, &small);
    assert_eq!(chunks.len(), 1);
    let mut canonical_small = expected(&update, vec!["s".into()], &small.slice);
    canonical_small.created_at = whole_decoded.created_at;
    assert_eq!(unframed(&chunks), canonical_small.encode_to_vec());

    for ranges in [
        std::iter::once(128..128 + HTTP2_FRAME_SIZE).collect(),
        vec![64..4160, 100_000..250_000, 900_000..950_000],
    ] {
        let large = subscription_named("l", DataSlice::from_ranges(ranges.clone()));
        let chunks = chunks_of(&update, &large);

        for range in ranges.iter().filter(|r| r.len() >= HTTP2_FRAME_SIZE) {
            let shared = update.data()[range.start..].as_ptr();
            assert!(chunks.iter().any(|chunk| chunk.as_ptr() == shared));
        }
        let mut canonical_large = expected(&update, vec!["l".into()], &large.slice);
        canonical_large.created_at = whole_decoded.created_at;
        assert_eq!(unframed(&chunks), canonical_large.encode_to_vec());
    }
}

#[test]
fn the_encoding_is_computed_once_and_shared() {
    let records = support::capture_accounts();
    let first = records[0].wire();
    let again = records[0].wire();
    assert_eq!(first.as_ptr(), again.as_ptr());
}

#[test]
fn multi_chunk_assembly_frames_wire_bytes_in_place_matching_prost() {
    let mut lanes = AccountLanes::default();
    let mut writer = support::writer();
    for len in [0, 5, CHUNK_CAPACITY, CHUNK_CAPACITY + 1, 64 << 10] {
        let data: Vec<u8> = (0..len).map(|index| (index % 251) as u8).collect();
        let header = support::header(77, 19);
        let mut cell = vec![0u8; AccountUpdate::CELL_SIZE];
        let mut completed = None;
        for chunk in support::split_on_a_fresh_lane(&header, &data) {
            cell[..chunk.len()].copy_from_slice(&chunk);
            lanes.accept(0, Cell::decode(&cell), &mut writer);
            lanes.idle();
            if let Some(Delivery::Update { output, .. }) = lanes.pop() {
                completed = Some(support::assembled(output, &mut writer));
            }
        }
        let update = completed.expect("multi-chunk assembly completed");
        assert_eq!(update.data(), data.as_slice());
        let decoded = SubscribeUpdate::decode(update.wire().as_ref()).unwrap();
        let mut canonical = expected(&update, Vec::new(), &DataSlice::whole());
        canonical.created_at = decoded.created_at;
        assert_eq!(decoded, canonical);
        assert_eq!(&update.wire()[..], canonical.encode_to_vec().as_slice());
    }
}

const RENT_EPOCHS: [u64; 4] = [0, 1, 300, u64::MAX];

#[test]
fn a_rent_epoch_is_encoded_where_prost_puts_it_and_omitted_when_zero() {
    for rent_epoch in RENT_EPOCHS {
        let header = AccountHeader {
            rent_epoch,
            ..support::header(9, 4)
        };
        let update = Update::new(header, vec![7; 20]);
        for slice in [
            DataSlice::whole(),
            DataSlice::from_ranges(std::iter::once(2..5).collect()),
        ] {
            let subscription = subscription_named("rent", slice);
            let bytes = unframed(&chunks_of(&update, &subscription));
            let decoded = SubscribeUpdate::decode(&bytes[..]).unwrap();
            let mut canonical = expected(&update, vec!["rent".into()], &subscription.slice);
            canonical.created_at = decoded.created_at;
            assert_eq!(decoded, canonical, "rent_epoch {rent_epoch}");
            assert_eq!(bytes, canonical.encode_to_vec());
        }
    }
}

#[test]
fn a_rent_epoch_survives_the_ring_cell() {
    for rent_epoch in RENT_EPOCHS {
        let header = AccountHeader {
            rent_epoch,
            ..support::header(9, 4)
        };
        for chunk in support::split(&header, &[1, 2, 3]) {
            assert_eq!(
                Cell::<AccountUpdate>::decode(&chunk).unwrap().header(),
                &header
            );
        }
    }
}

const OFFSET_NS: i64 = 1_700_000_000_123_456_789;

fn assembled_through(mut lanes: AccountLanes, header: &AccountHeader) -> Update {
    let mut writer: Writer<_> = support::writer();
    for chunk in support::split(header, &[1, 2, 3]) {
        lanes.accept(0, Cell::decode(&chunk), &mut writer);
    }
    lanes.idle();
    let Some(Delivery::Update { output, .. }) = lanes.pop() else {
        panic!("the update did not complete");
    };
    support::assembled(output, &mut writer)
}

fn created_at_ns(update: &Update) -> u64 {
    let decoded = SubscribeUpdate::decode(update.wire().as_ref()).unwrap();
    let created_at = decoded.created_at.unwrap();
    created_at.seconds as u64 * 1_000_000_000 + created_at.nanos as u64
}

fn wall_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

#[test]
fn created_at_is_derived_from_the_publish_time() {
    let header = AccountHeader {
        published_at_ns: 5_000_000_007,
        ..support::header(9, 4)
    };
    let lanes = AccountLanes::sampling(0, || SweepClock::with_offset(OFFSET_NS));
    let update = assembled_through(lanes, &header);
    assert_eq!(created_at_ns(&update), 5_000_000_007 + OFFSET_NS as u64);
}

#[test]
fn created_at_falls_back_to_the_realtime_clock_without_a_publish_time() {
    for lanes in [
        AccountLanes::sampling(0, || SweepClock::with_offset(OFFSET_NS)),
        AccountLanes::default(),
    ] {
        let before = wall_ns();
        let update = assembled_through(lanes, &support::header(9, 4));
        let after = wall_ns();
        assert!((before..=after).contains(&created_at_ns(&update)));
    }
}

#[test]
fn a_capture_replay_ignores_the_recorded_monotonic_stamps() {
    let header = AccountHeader {
        published_at_ns: 5_000_000_007,
        ..support::header(9, 4)
    };
    let before = wall_ns();
    let update = assembled_through(AccountLanes::default(), &header);
    let after = wall_ns();
    assert!((before..=after).contains(&created_at_ns(&update)));
}

#[test]
fn a_pong_decodes_with_its_id() {
    let decoded = SubscribeUpdate::decode(wire::pong(42)).unwrap();
    assert!(matches!(decoded.update_oneof, Some(UpdateOneof::Pong(pong)) if pong.id == 42));
}

#[test]
fn a_selection_becomes_by_reference_exactly_at_the_http2_frame_size() {
    let update = Update::new(support::header(5, 5), vec![7; 4 * HTTP2_FRAME_SIZE]);
    let selecting = |len: usize| {
        subscription_named(
            "n",
            DataSlice::from_ranges(std::iter::once(0..len).collect()),
        )
    };

    assert_eq!(
        chunks_of(&update, &selecting(HTTP2_FRAME_SIZE - 1)).len(),
        1
    );
    assert_eq!(chunks_of(&update, &selecting(HTTP2_FRAME_SIZE)).len(), 3);
}

#[test]
fn the_record_is_128_bytes() {
    assert_eq!(
        hydrant::journal::record_bytes::<crate::account::AccountMeta>(),
        128
    );
}
