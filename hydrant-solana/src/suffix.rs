pub(crate) const UPDATE_CREATED_AT: u32 = 11;
pub(crate) const ACCOUNT_SLOT: u32 = 2;
pub(crate) const ACCOUNT_BANK_ID: u32 = 4;
pub(crate) const INFO_WRITE_VERSION: u32 = 7;
pub(crate) const INFO_TXN_SIGNATURE: u32 = 8;
const TIMESTAMP_SECONDS: u32 = 1;
const TIMESTAMP_NANOS: u32 = 2;
const WIRE_VARINT: u64 = 0;
const WIRE_LENGTH_DELIMITED: u64 = 2;
const WIRE_TYPE_BITS: u32 = 3;
const WIRE_TYPE_MASK: u64 = (1 << WIRE_TYPE_BITS) - 1;
const VARINT_PAYLOAD_BITS: u32 = 7;
const VARINT_PAYLOAD_MASK: u8 = (1 << VARINT_PAYLOAD_BITS) - 1;
const VARINT_MORE: u8 = 1 << VARINT_PAYLOAD_BITS;
const VARINT_MAX_BYTES: u32 = 10;
const NANOS_PER_SECOND: u64 = 1_000_000_000;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Suffix<'s> {
    pub(crate) write_version: u64,
    pub(crate) txn_signature: Option<&'s [u8; 64]>,
    pub(crate) slot: u64,
    pub(crate) bank_id: u64,
    pub(crate) created_at_ns: u64,
}

struct Reader<'s>(&'s [u8]);

impl<'s> Reader<'s> {
    fn varint(&mut self) -> Option<u64> {
        let mut value = 0u64;
        for index in 0..VARINT_MAX_BYTES {
            let (byte, rest) = self.0.split_first()?;
            self.0 = rest;
            let payload = u64::from(byte & VARINT_PAYLOAD_MASK);
            value |= payload.checked_shl(index * VARINT_PAYLOAD_BITS)?;
            if byte & VARINT_MORE == 0 {
                return Some(value);
            }
        }
        None
    }

    fn field(&mut self) -> Option<(u32, u64)> {
        let key = self.varint()?;
        Some((
            u32::try_from(key >> WIRE_TYPE_BITS).ok()?,
            key & WIRE_TYPE_MASK,
        ))
    }

    fn length_delimited(&mut self) -> Option<&'s [u8]> {
        let len = usize::try_from(self.varint()?).ok()?;
        let (bytes, rest) = self.0.split_at_checked(len)?;
        self.0 = rest;
        Some(bytes)
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

pub(crate) fn decode(suffix: &[u8]) -> Option<Suffix<'_>> {
    let mut found = Suffix::default();
    let mut reader = Reader(suffix);
    while !reader.is_empty() {
        match reader.field()? {
            (INFO_WRITE_VERSION, WIRE_VARINT) => found.write_version = reader.varint()?,
            (INFO_TXN_SIGNATURE, WIRE_LENGTH_DELIMITED) => {
                found.txn_signature = Some(reader.length_delimited()?.try_into().ok()?);
            }
            (ACCOUNT_SLOT, WIRE_VARINT) => found.slot = reader.varint()?,
            (ACCOUNT_BANK_ID, WIRE_VARINT) => found.bank_id = reader.varint()?,
            (UPDATE_CREATED_AT, WIRE_LENGTH_DELIMITED) => {
                found.created_at_ns = timestamp_ns(reader.length_delimited()?)?;
            }
            _ => return None,
        }
    }
    Some(found)
}

fn timestamp_ns(timestamp: &[u8]) -> Option<u64> {
    let (mut seconds, mut nanos) = (0, 0);
    let mut reader = Reader(timestamp);
    while !reader.is_empty() {
        match reader.field()? {
            (TIMESTAMP_SECONDS, WIRE_VARINT) => seconds = reader.varint()?,
            (TIMESTAMP_NANOS, WIRE_VARINT) => nanos = reader.varint()?,
            _ => return None,
        }
    }
    seconds.checked_mul(NANOS_PER_SECOND)?.checked_add(nanos)
}

#[cfg(test)]
pub(crate) mod captured {
    pub(crate) const CREATED_AT_NS: u64 = 1_700_000_000_123_456_789;
    const SIGNED_HEAD: [u8; 10] = [56, 188, 181, 226, 179, 197, 198, 4, 66, 64];
    const SIGNED_TAIL: [u8; 17] = [
        16, 184, 133, 6, 32, 7, 90, 11, 8, 128, 226, 207, 170, 6, 16, 149, 154,
    ];
    const SIGNED_END: [u8; 2] = [239, 58];

    pub(crate) fn full() -> Vec<u8> {
        [&SIGNED_HEAD[..], &[0xab; 64], &SIGNED_TAIL, &SIGNED_END].concat()
    }

    pub(crate) fn bare() -> Vec<u8> {
        vec![32, 0, 90, 0]
    }
}

#[cfg(test)]
mod tests {
    use super::{captured::*, *};

    #[test]
    fn a_suffix_the_server_encoded_with_every_field_decodes_to_those_fields() {
        assert_eq!(
            decode(&full()),
            Some(Suffix {
                write_version: 0x1234_5678_9abc,
                txn_signature: Some(&[0xab; 64]),
                slot: 99_000,
                bank_id: 7,
                created_at_ns: CREATED_AT_NS,
            })
        );
    }

    #[test]
    fn a_suffix_with_no_write_version_signature_slot_or_time_decodes_to_zeros() {
        assert_eq!(decode(&bare()), Some(Suffix::default()));
        assert_eq!(decode(&[]), Some(Suffix::default()));
    }

    #[test]
    fn a_truncated_malformed_or_unknown_suffix_decodes_to_nothing() {
        let full = full();
        let wrong_signature_length = [INFO_TXN_SIGNATURE as u8 * 8 + 2, 1, 0];
        let unknown_field = [0x78, 1];

        assert_eq!(decode(&full[..full.len() - 1]), None);
        assert_eq!(decode(&full[..1]), None);
        assert_eq!(decode(&wrong_signature_length), None);
        assert_eq!(decode(&unknown_field), None);
        assert_eq!(decode(&[0xff; 11]), None);
    }
}
