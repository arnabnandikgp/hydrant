mod account;
mod reslice;
mod sliced;
mod update;

use {
    crate::{
        account::AccountMeta,
        account_event::AccountHeader,
        suffix::{
            ACCOUNT_BANK_ID, ACCOUNT_SLOT, INFO_TXN_SIGNATURE, INFO_WRITE_VERSION,
            UPDATE_CREATED_AT,
        },
    },
    bytes::BufMut,
    hydrant::ring::SweepClock,
    prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint, key_len},
    prost_types::Timestamp,
};
pub use {
    account::{MAX_PREFIX, MAX_SUFFIX, encode_prefix, encode_suffix},
    reslice::resliced_prefix,
    sliced::Sliced,
    update::{filter_label, filter_name, ping, pong},
};

const NANOS_PER_SECOND: u64 = 1_000_000_000;
const NO_STAMP: u64 = 0;

const UPDATE_FILTERS: u32 = 1;
const UPDATE_ACCOUNT: u32 = 2;
const ACCOUNT_INFO: u32 = 1;
const INFO_PUBKEY: u32 = 1;
const INFO_LAMPORTS: u32 = 2;
const INFO_OWNER: u32 = 3;
const INFO_EXECUTABLE: u32 = 4;
const INFO_RENT_EPOCH: u32 = 5;
const INFO_DATA: u32 = 6;

/// The meta and the payload the daemon would journal for an update of `header` and `data`, created now: prefix, data and suffix. Public only for the workspace's benches.
pub fn framed(header: &AccountHeader, data: &[u8]) -> (AccountMeta, Vec<u8>) {
    let mut prefix = [0; MAX_PREFIX];
    let prefix_len = encode_prefix(header, data.len(), &mut prefix);
    let mut suffix = [0; MAX_SUFFIX];
    let created_at = SweepClock::wall().realtime_ns(NO_STAMP);
    let suffix_len = encode_suffix(header, created_at, &mut suffix);
    let wire = [&prefix[..prefix_len], data, &suffix[..suffix_len]].concat();
    (
        AccountMeta::from_header(header, (prefix_len, suffix_len)),
        wire,
    )
}

fn timestamp(realtime_ns: u64) -> Timestamp {
    Timestamp {
        seconds: (realtime_ns / NANOS_PER_SECOND) as i64,
        nanos: (realtime_ns % NANOS_PER_SECOND) as i32,
    }
}

fn field_len(tag: u32, len: usize) -> usize {
    key_len(tag) + encoded_len_varint(len as u64) + len
}

fn data_field_len(len: usize) -> usize {
    match len {
        0 => 0,
        len => field_len(INFO_DATA, len),
    }
}

fn put_key_and_len(tag: u32, len: usize, buf: &mut impl BufMut) {
    encode_key(tag, WireType::LengthDelimited, buf);
    encode_varint(len as u64, buf);
}
