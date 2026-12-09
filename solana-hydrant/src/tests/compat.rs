use super::support::{self, Update};

use {
    crate::{
        account::AccountMeta,
        account_assembly::AccountLanes,
        account_event::{self, AccountHeader, AccountUpdate, CHUNK_CAPACITY},
    },
    agave_event_system::{wincode, wincode_dynamic::SchemaDynamic},
    hydrant::{
        journal::Cause,
        journal::Sealed,
        ring::{Cell, Delivery, Origin, Publishable, encode_chunks},
    },
    solana_pubkey::Pubkey,
    solana_signature::Signature,
};

// Fork layout at c728d4525b plus a 20-byte ring stamp (lane nonce, sequence, publish time) after the header, whose own publish time moved there, an 8-byte rent_epoch after the executable flag and an 8-byte horizon after the lane sequence; values derived independently of the encoder.
const SMALL_UNSIGNED_CHUNK: &str = concat!(
    "2a000000000000000300000000000000e8030000000000000101010101010101010101010101",
    "0101010101010101010101010101010101010202020202020202020202020202020202020202",
    "020202020202020202020202d204000000000000010000000000000000000000000000000000",
    "0000000000000000000000000000000000000000000000000000000000000000000000000000",
    "0000000000000000000000000000000000000000000000000000000000000000000000000007",
    "00000000000000000000000100000005000000000000000001020304",
);

fn header(signed: bool) -> AccountHeader {
    AccountHeader {
        published_at_ns: 7,
        slot: 42,
        bank_id: 3,
        write_version: 1000,
        pubkey: Pubkey::new_from_array([1; 32]),
        owner: Pubkey::new_from_array([2; 32]),
        lamports: 1234,
        executable: true,
        rent_epoch: 0,
        txn_signature: signed.then(|| Signature::from([5; 64])),
    }
}

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|index| (index % 251) as u8).collect()
}

fn fnv(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf29ce484222325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn encoded(chunks: &[Vec<u8>]) -> Vec<u8> {
    chunks.concat()
}

fn ring_cell(chunk: &[u8]) -> Vec<u8> {
    let mut cell = vec![0xAA; AccountUpdate::CELL_SIZE];
    cell[..chunk.len()].copy_from_slice(chunk);
    cell
}

fn through_the_ring(
    chunks: &[Vec<u8>],
    lanes: &mut AccountLanes,
    lane: usize,
) -> Vec<Vec<Delivery<Sealed<AccountMeta>>>> {
    chunks
        .iter()
        .map(|chunk| {
            support::accept(lanes, lane, Cell::decode(&ring_cell(chunk)));
            lanes.idle();
            lanes.drain().collect()
        })
        .collect()
}

fn assembled(mut deliveries: Vec<Vec<Delivery<Sealed<AccountMeta>>>>) -> Update {
    let Some(Delivery::Update { output, .. }) =
        deliveries.pop().and_then(|last| last.into_iter().next())
    else {
        panic!("the last chunk did not complete the account");
    };
    assert!(deliveries.iter().all(Vec::is_empty));
    support::complete(output)
}

fn owned_chunks(header: &AccountHeader, data: &[u8]) -> Vec<AccountUpdate> {
    let capacity = AccountUpdate::CHUNK_CAPACITY;
    let count = data.len().div_ceil(capacity).max(1) as u32;
    data.chunks(capacity)
        .chain(data.is_empty().then_some(&[][..]))
        .zip(0..)
        .map(|(piece, index)| AccountUpdate {
            slot: header.slot,
            bank_id: header.bank_id,
            write_version: header.write_version,
            pubkey: header.pubkey.to_bytes(),
            owner: header.owner.to_bytes(),
            lamports: header.lamports,
            executable: header.executable,
            rent_epoch: header.rent_epoch,
            txn_signature: header.txn_signature.map_or([0; 64], <[u8; 64]>::from),
            lane_nonce: 0,
            lane_seq: 0,
            lane_horizon: 0,
            published_at_ns: header.published_at_ns,
            chunk_index: index,
            chunk_count: count,
            data: piece.to_vec(),
        })
        .collect()
}

#[test]
fn the_cell_is_one_page_with_the_chunk_capacity() {
    assert_eq!(AccountUpdate::CELL_SIZE, 4096);
    assert_eq!(AccountUpdate::CHUNK_CAPACITY, 3883);
}

#[test]
fn the_ring_is_sized_for_the_largest_update_and_a_burst_per_publishing_thread() {
    let config = account_event::ACCOUNT_STREAM_CONFIG;
    assert_eq!(AccountUpdate::MAX_CHUNKS, 2701);
    assert_eq!(account_event::ACCOUNT_RING.burst_cells(), 5000);
    assert_eq!(
        (
            config.capacity,
            config.publisher_slots,
            config.subscriber_slots
        ),
        (8192, 64, 1)
    );
}

#[test]
fn the_stream_schema_is_pinned() {
    let schema = wincode::serialize(&AccountUpdate::schema()).unwrap();
    assert_eq!((schema.len(), fnv(&schema)), (498, 0xff18522e50969214));
}

#[test]
fn a_small_account_is_encoded_byte_for_byte_as_pinned() {
    let chunks = support::split(&header(false), &payload(5));
    assert_eq!(hex(&encoded(&chunks)), SMALL_UNSIGNED_CHUNK);
}

#[test]
fn split_accounts_match_the_pinned_checksums() {
    let capacity = AccountUpdate::CHUNK_CAPACITY;
    for (signed, len, chunks, bytes, checksum) in [
        (false, 5, 1, 218, 0x875cbcff2122db57),
        (false, capacity + 1, 2, 4310, 0xcb74936be5283d77),
        (false, 1 << 20, 271, 1106299, 0x1d99ae5c2926a5e8),
        (true, 5, 1, 218, 0xffb876e332e75e97),
        (true, capacity + 1, 2, 4310, 0x1bc40faf3d790977),
        (true, 1 << 20, 271, 1106299, 0xefdf831ebc99dd28),
    ] {
        let split = support::split(&header(signed), &payload(len));
        let encoded = encoded(&split);
        assert_eq!(
            (split.len(), encoded.len(), fnv(&encoded)),
            (chunks, bytes, checksum),
            "len {len}"
        );
    }
}

#[test]
fn accounts_survive_the_cells() {
    let mut lanes = AccountLanes::default();
    for len in [5, 1 << 20, 10 << 20] {
        let data = payload(len);
        let chunks = support::split_on_a_fresh_lane(&header(true), &data);
        let account = assembled(through_the_ring(&chunks, &mut lanes, 3));
        assert_eq!(
            (account.header, account.data()),
            (
                AccountHeader {
                    published_at_ns: 0,
                    ..header(true)
                },
                data.as_slice()
            )
        );
    }
}

#[test]
fn a_torn_sequence_is_reported_and_the_next_account_assembles() {
    let mut lanes = AccountLanes::default();
    let mut torn = support::split_on_a_fresh_lane(&header(false), &payload(3 * CHUNK_CAPACITY));
    torn.remove(1);
    let deliveries = through_the_ring(&torn, &mut lanes, 0);
    assert!(
        matches!(deliveries[..], [ref first, ref second] if first.is_empty()
            && matches!(second[..], [Delivery::Gap(Cause::Torn { lane: 0 }, _)]))
    );

    let next = support::split_on_a_fresh_lane(&header(true), &payload(10));
    assembled(through_the_ring(&next, &mut lanes, 0));
}

fn keyed_header(bank_id: u64, pubkey: u8, write_version: u64) -> AccountHeader {
    AccountHeader {
        bank_id,
        pubkey: Pubkey::new_from_array([pubkey; 32]),
        write_version,
        ..header(false)
    }
}

fn accept_and_drain(lanes: &mut AccountLanes, lane: usize, chunk: &[u8]) -> Vec<u64> {
    support::accept(lanes, lane, Cell::decode(&ring_cell(chunk)));
    lanes.idle();
    versions(lanes)
}

fn versions(lanes: &mut AccountLanes) -> Vec<u64> {
    lanes
        .drain()
        .filter_map(|delivery| match delivery {
            Delivery::Update { output, .. } => Some(support::complete(output).header.write_version),
            Delivery::Gap(..) => None,
        })
        .collect()
}

#[test]
fn cross_lane_updates_for_an_in_flight_account_wait_and_emerge_sorted_by_write_version() {
    let mut lanes = AccountLanes::default();
    let slow = support::split(&keyed_header(1, 0xAA, 10), &payload(3 * CHUNK_CAPACITY));
    let overtake_12 = support::split(&keyed_header(1, 0xAA, 12), b"v12");
    let overtake_11 = support::split(&keyed_header(1, 0xAA, 11), b"v11");

    assert!(accept_and_drain(&mut lanes, 0, &slow[0]).is_empty());
    assert!(accept_and_drain(&mut lanes, 2, &overtake_12[0]).is_empty());
    assert!(accept_and_drain(&mut lanes, 1, &overtake_11[0]).is_empty());
    assert!(accept_and_drain(&mut lanes, 0, &slow[1]).is_empty());

    let released = accept_and_drain(&mut lanes, 0, &slow[2]);
    assert_eq!(released, [10, 11, 12]);
    assert!(!lanes.has_pending());
}

#[test]
fn unrelated_pubkey_and_bank_updates_pass_through_while_another_lane_is_in_flight() {
    let mut lanes = AccountLanes::default();
    let slow = support::split(&keyed_header(1, 0xAA, 10), &payload(3 * CHUNK_CAPACITY));
    let other_pubkey = support::split(&keyed_header(1, 0xBB, 99), b"other");
    let other_bank = support::split(&keyed_header(2, 0xAA, 99), b"bank2");

    assert!(accept_and_drain(&mut lanes, 0, &slow[0]).is_empty());
    assert_eq!(accept_and_drain(&mut lanes, 1, &other_pubkey[0]), [99]);
    assert_eq!(accept_and_drain(&mut lanes, 2, &other_bank[0]), [99]);
    assert!(accept_and_drain(&mut lanes, 0, &slow[1]).is_empty());
    assert_eq!(accept_and_drain(&mut lanes, 0, &slow[2]), [10]);
}

#[test]
fn tearing_an_in_flight_lane_releases_any_cross_lane_update_it_was_holding() {
    let mut lanes = AccountLanes::default();
    let slow = support::split(&keyed_header(1, 0xAA, 10), &payload(3 * CHUNK_CAPACITY));
    let held = support::split(&keyed_header(1, 0xAA, 11), b"v11");

    assert!(accept_and_drain(&mut lanes, 0, &slow[0]).is_empty());
    assert!(accept_and_drain(&mut lanes, 1, &held[0]).is_empty());

    support::accept(&mut lanes, 0, Cell::decode(&ring_cell(&slow[2])));
    lanes.idle();
    assert_eq!(versions(&mut lanes), [11]);
    assert!(!lanes.has_pending());
}

#[test]
fn chunk_views_serialise_exactly_as_the_owned_chunks() {
    let capacity = AccountUpdate::CHUNK_CAPACITY;
    for signed in [false, true] {
        for len in [0, 1, capacity - 1, capacity, capacity + 1, 3 * capacity + 7] {
            let data = payload(len);
            let owned = owned_chunks(&header(signed), &data);
            let views =
                encode_chunks::<AccountUpdate>(&header(signed), &data, Origin::default(), 7);
            assert_eq!(views.len(), owned.len(), "len {len}");
            for (bytes, chunk) in views.iter().zip(&owned) {
                assert_eq!(
                    bytes.len() as u64,
                    wincode::serialized_size(chunk).unwrap(),
                    "len {len}"
                );
                assert_eq!(bytes, &wincode::serialize(chunk).unwrap(), "len {len}");
            }
        }
    }
}

#[test]
fn chunk_view_bytes_decode_and_reassemble_to_the_payload() {
    let capacity = AccountUpdate::CHUNK_CAPACITY;
    let mut lanes = AccountLanes::default();
    for len in [0, 1, capacity - 1, capacity, capacity + 1, 10 << 20] {
        let data = payload(len);
        let deliveries =
            encode_chunks::<AccountUpdate>(&header(true), &data, support::fresh_origin(), 7)
                .iter()
                .map(|bytes| {
                    support::accept(&mut lanes, 2, Cell::decode(bytes));
                    lanes.idle();
                    lanes.drain().collect()
                })
                .collect();
        let account = assembled(deliveries);
        assert_eq!(
            (account.header, account.data()),
            (
                AccountHeader {
                    published_at_ns: 0,
                    ..header(true)
                },
                data.as_slice()
            )
        );
    }
}
