use {
    super::{
        ACCOUNT_BANK_ID, ACCOUNT_INFO, ACCOUNT_SLOT, INFO_DATA, INFO_EXECUTABLE, INFO_LAMPORTS,
        INFO_OWNER, INFO_PUBKEY, INFO_RENT_EPOCH, INFO_TXN_SIGNATURE, INFO_WRITE_VERSION,
        UPDATE_ACCOUNT, UPDATE_CREATED_AT, data_field_len, field_len, put_key_and_len, timestamp,
    },
    crate::account_event::AccountHeader,
    bytes::BufMut,
    prost::encoding,
    prost_types::Timestamp,
};

pub const MAX_PREFIX: usize = 128;
pub const MAX_SUFFIX: usize = 128;
const PUBKEY_LEN: usize = 32;
const SIGNATURE_LEN: usize = 64;

pub fn encode_prefix(
    header: &AccountHeader,
    data_len: usize,
    scratch: &mut [u8; MAX_PREFIX],
) -> usize {
    let mut out = &mut scratch[..];
    let info = info_len(header, data_len);
    put_key_and_len(
        UPDATE_ACCOUNT,
        field_len(ACCOUNT_INFO, info) + slot_and_bank_len(header),
        &mut out,
    );
    put_key_and_len(ACCOUNT_INFO, info, &mut out);
    put_key_and_len(INFO_PUBKEY, PUBKEY_LEN, &mut out);
    out.put_slice(header.pubkey.as_ref());
    if header.lamports != 0 {
        encoding::uint64::encode(INFO_LAMPORTS, &header.lamports, &mut out);
    }
    put_key_and_len(INFO_OWNER, PUBKEY_LEN, &mut out);
    out.put_slice(header.owner.as_ref());
    if header.executable {
        encoding::bool::encode(INFO_EXECUTABLE, &header.executable, &mut out);
    }
    if header.rent_epoch != 0 {
        encoding::uint64::encode(INFO_RENT_EPOCH, &header.rent_epoch, &mut out);
    }
    if data_len != 0 {
        put_key_and_len(INFO_DATA, data_len, &mut out);
    }
    MAX_PREFIX - out.len()
}

pub fn encode_suffix(
    header: &AccountHeader,
    created_at_ns: u64,
    scratch: &mut [u8; MAX_SUFFIX],
) -> usize {
    let mut out = &mut scratch[..];
    put_suffix(header, &timestamp(created_at_ns), &mut out);
    MAX_SUFFIX - out.len()
}

fn put_suffix(header: &AccountHeader, created_at: &Timestamp, buf: &mut impl BufMut) {
    if header.write_version != 0 {
        encoding::uint64::encode(INFO_WRITE_VERSION, &header.write_version, buf);
    }
    if let Some(signature) = &header.txn_signature {
        put_key_and_len(INFO_TXN_SIGNATURE, SIGNATURE_LEN, buf);
        buf.put_slice(signature.as_ref());
    }
    if header.slot != 0 {
        encoding::uint64::encode(ACCOUNT_SLOT, &header.slot, buf);
    }
    encoding::uint64::encode(ACCOUNT_BANK_ID, &header.bank_id, buf);
    encoding::message::encode(UPDATE_CREATED_AT, created_at, buf);
}

fn info_len(header: &AccountHeader, data_len: usize) -> usize {
    field_len(INFO_PUBKEY, PUBKEY_LEN)
        + optional_u64_len(INFO_LAMPORTS, header.lamports)
        + field_len(INFO_OWNER, PUBKEY_LEN)
        + optional_u64_len(INFO_EXECUTABLE, header.executable as u64)
        + optional_u64_len(INFO_RENT_EPOCH, header.rent_epoch)
        + data_field_len(data_len)
        + optional_u64_len(INFO_WRITE_VERSION, header.write_version)
        + header
            .txn_signature
            .map_or(0, |_| field_len(INFO_TXN_SIGNATURE, SIGNATURE_LEN))
}

fn slot_and_bank_len(header: &AccountHeader) -> usize {
    optional_u64_len(ACCOUNT_SLOT, header.slot)
        + encoding::uint64::encoded_len(ACCOUNT_BANK_ID, &header.bank_id)
}

fn optional_u64_len(tag: u32, value: u64) -> usize {
    match value {
        0 => 0,
        value => encoding::uint64::encoded_len(tag, &value),
    }
}

#[cfg(test)]
mod tests {
    use {super::*, bytes::BytesMut, solana_pubkey::Pubkey, solana_signature::Signature};

    fn widest() -> AccountHeader {
        AccountHeader {
            published_at_ns: u64::MAX,
            slot: u64::MAX,
            bank_id: u64::MAX,
            write_version: u64::MAX,
            pubkey: Pubkey::new_from_array([0xff; 32]),
            owner: Pubkey::new_from_array([0xff; 32]),
            lamports: u64::MAX,
            executable: true,
            rent_epoch: u64::MAX,
            txn_signature: Some(Signature::from([0xff; 64])),
        }
    }

    #[test]
    fn the_widest_prefix_fits_its_bound() {
        let largest_data =
            crate::account_event::LARGEST_ACCOUNT_DATA + crate::account_event::CHUNK_CAPACITY;
        let mut scratch = [0; MAX_PREFIX];
        let len = encode_prefix(&widest(), largest_data, &mut scratch);
        assert!(len <= MAX_PREFIX, "{len}");
        assert_eq!(len, 107);
        let beyond = encode_prefix(&widest(), u32::MAX as usize, &mut scratch);
        assert!(beyond <= MAX_PREFIX, "{beyond}");
    }

    #[test]
    fn the_widest_suffix_fits_its_bound() {
        let created_at = Timestamp {
            seconds: i64::MAX,
            nanos: 999_999_999,
        };
        let mut buf = BytesMut::new();
        put_suffix(&widest(), &created_at, &mut buf);
        assert!(buf.len() <= MAX_SUFFIX, "{}", buf.len());
        let mut scratch = [0; MAX_SUFFIX];
        let len = encode_suffix(&widest(), u64::MAX, &mut scratch);
        assert!(len <= MAX_SUFFIX, "{len}");
    }
}
