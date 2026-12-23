use {
    super::{
        ACCOUNT_BANK_ID, ACCOUNT_INFO, ACCOUNT_SLOT, INFO_DATA, INFO_EXECUTABLE, INFO_LAMPORTS,
        INFO_OWNER, INFO_PUBKEY, INFO_RENT_EPOCH, INFO_TXN_SIGNATURE, INFO_WRITE_VERSION,
        NANOS_PER_SECOND, UPDATE_ACCOUNT, UPDATE_CREATED_AT, data_field_len, field_len,
    },
    crate::account_event::AccountHeader,
    prost::encoding,
};

pub const MAX_PREFIX: usize = 128;
pub const MAX_SUFFIX: usize = 128;
const PUBKEY_LEN: usize = 32;
const SIGNATURE_LEN: usize = 64;

/// The bytes of a prefix or a suffix as they are written into their scratch array, one protobuf field after another.
///
/// It writes what `prost` writes for the same fields, byte for byte, without a call for each byte: an update's prefix and suffix are some twenty varints, encoded on the pump's thread before the update is committed.
struct Fields<'a, const N: usize> {
    bytes: &'a mut [u8; N],
    len: usize,
}

const VARINT: u32 = 0;
const LENGTH_DELIMITED: u32 = 2;
const TIMESTAMP_SECONDS: u32 = 1;
const TIMESTAMP_NANOS: u32 = 2;

impl<const N: usize> Fields<'_, N> {
    #[inline(always)]
    fn varint(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.bytes[self.len] = value as u8 | 0x80;
            self.len += 1;
            value >>= 7;
        }
        self.bytes[self.len] = value as u8;
        self.len += 1;
    }

    #[inline(always)]
    fn key(&mut self, tag: u32, wire_type: u32) {
        self.varint(u64::from(tag << 3 | wire_type));
    }

    #[inline(always)]
    fn key_and_len(&mut self, tag: u32, len: usize) {
        self.key(tag, LENGTH_DELIMITED);
        self.varint(len as u64);
    }

    #[inline(always)]
    fn uint64(&mut self, tag: u32, value: u64) {
        self.key(tag, VARINT);
        self.varint(value);
    }

    #[inline(always)]
    fn optional_uint64(&mut self, tag: u32, value: u64) {
        if value != 0 {
            self.uint64(tag, value);
        }
    }

    #[inline(always)]
    fn bytes(&mut self, tag: u32, bytes: &[u8]) {
        self.key_and_len(tag, bytes.len());
        self.bytes[self.len..self.len + bytes.len()].copy_from_slice(bytes);
        self.len += bytes.len();
    }
}

pub fn encode_prefix(
    header: &AccountHeader,
    data_len: usize,
    scratch: &mut [u8; MAX_PREFIX],
) -> usize {
    let mut out = Fields {
        bytes: scratch,
        len: 0,
    };
    let info = info_len(header, data_len);
    out.key_and_len(
        UPDATE_ACCOUNT,
        field_len(ACCOUNT_INFO, info) + slot_and_bank_len(header),
    );
    out.key_and_len(ACCOUNT_INFO, info);
    out.bytes(INFO_PUBKEY, header.pubkey.as_ref());
    out.optional_uint64(INFO_LAMPORTS, header.lamports);
    out.bytes(INFO_OWNER, header.owner.as_ref());
    out.optional_uint64(INFO_EXECUTABLE, u64::from(header.executable));
    out.optional_uint64(INFO_RENT_EPOCH, header.rent_epoch);
    if data_len != 0 {
        out.key_and_len(INFO_DATA, data_len);
    }
    out.len
}

pub fn encode_suffix(
    header: &AccountHeader,
    created_at_ns: u64,
    scratch: &mut [u8; MAX_SUFFIX],
) -> usize {
    let mut out = Fields {
        bytes: scratch,
        len: 0,
    };
    out.optional_uint64(INFO_WRITE_VERSION, header.write_version);
    if let Some(signature) = &header.txn_signature {
        out.bytes(INFO_TXN_SIGNATURE, signature.as_ref());
    }
    out.optional_uint64(ACCOUNT_SLOT, header.slot);
    out.uint64(ACCOUNT_BANK_ID, header.bank_id);
    // a timestamp is a message of two varints, each left out when it is zero: seconds are at most 2^64 / 10^9 and nanoseconds below 10^9, so neither is negative
    let (seconds, nanos) = (
        created_at_ns / NANOS_PER_SECOND,
        created_at_ns % NANOS_PER_SECOND,
    );
    let len =
        optional_u64_len(TIMESTAMP_SECONDS, seconds) + optional_u64_len(TIMESTAMP_NANOS, nanos);
    out.key_and_len(UPDATE_CREATED_AT, len);
    out.optional_uint64(TIMESTAMP_SECONDS, seconds);
    out.optional_uint64(TIMESTAMP_NANOS, nanos);
    out.len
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
    use {
        super::{
            super::{put_key_and_len, timestamp},
            *,
        },
        bytes::{BufMut, BytesMut},
        prost_types::Timestamp,
        solana_pubkey::Pubkey,
        solana_signature::Signature,
    };

    fn widest() -> AccountHeader {
        AccountHeader {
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

    /// The prefix as `prost` encodes its fields.
    fn prost_prefix(header: &AccountHeader, data_len: usize) -> Vec<u8> {
        let mut out = Vec::new();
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
        out
    }

    /// The suffix as `prost` encodes its fields.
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

    fn headers() -> Vec<AccountHeader> {
        let numbers = [
            0,
            1,
            127,
            128,
            300,
            16_383,
            16_384,
            u64::from(u32::MAX),
            u64::MAX,
        ];
        let mut headers = vec![widest()];
        for (index, &number) in numbers.iter().enumerate() {
            let other = numbers[(index + 3) % numbers.len()];
            headers.push(AccountHeader {
                slot: number,
                bank_id: other,
                write_version: numbers[(index + 5) % numbers.len()],
                pubkey: Pubkey::new_from_array([index as u8; 32]),
                owner: Pubkey::new_from_array([0xa0 | index as u8; 32]),
                lamports: other,
                executable: index % 2 == 1,
                rent_epoch: number,
                txn_signature: (index % 3 != 0).then(|| Signature::from([index as u8; 64])),
            });
        }
        headers
    }

    #[test]
    fn the_prefix_is_what_prost_encodes_for_its_fields_byte_for_byte() {
        for header in headers() {
            for data_len in [0, 1, 127, 128, 16_384, 10 << 20, u32::MAX as usize] {
                let mut scratch = [0; MAX_PREFIX];
                let len = encode_prefix(&header, data_len, &mut scratch);
                assert_eq!(
                    scratch[..len],
                    prost_prefix(&header, data_len),
                    "{header:?}"
                );
            }
        }
    }

    #[test]
    fn the_suffix_is_what_prost_encodes_for_its_fields_byte_for_byte() {
        let times = [
            0,
            1,
            999_999_999,
            1_000_000_000,
            1_766_000_000_123_456_789,
            u64::MAX,
        ];
        for header in headers() {
            for created_at_ns in times {
                let mut scratch = [0; MAX_SUFFIX];
                let len = encode_suffix(&header, created_at_ns, &mut scratch);
                let mut expected = Vec::new();
                put_suffix(&header, &timestamp(created_at_ns), &mut expected);
                assert_eq!(scratch[..len], expected, "{header:?} at {created_at_ns}");
            }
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
