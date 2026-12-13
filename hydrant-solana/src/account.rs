#[cfg(feature = "server")]
use crate::account_event::AccountHeader;
use {solana_pubkey::Pubkey, std::ops::Range};

/// The schema tag of the daemon's journal, the bytes `ACCTv001`.
///
/// A reader gives it when it attaches, and a journal that carries another tag is refused with [`AttachError::Mismatch`](crate::AttachError::Mismatch).
pub const SCHEMA: u64 = u64::from_le_bytes(*b"ACCTv001");

/// The fixed-size record the journal keeps beside the payload of each account update.
///
/// The payload is a prefix, the account data and a suffix, which together are one encoded Yellowstone `SubscribeUpdate` without its filter names.
/// The meta holds the fields a filter reads without decoding the payload, and the lengths that locate the data inside it.
/// It is 80 bytes, `repr(C)`, and every bit pattern is a valid value, so a reader in another process can read it from shared memory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct AccountMeta {
    /// The account's address.
    pub pubkey: Pubkey,
    /// The program that owns the account.
    pub owner: Pubkey,
    /// The account's balance in lamports.
    pub lamports: u64,
    prefix_len: u8,
    suffix_len: u8,
    executable: u8,
    signed: u8,
}

impl AccountMeta {
    /// Builds the meta of an update from its header and the lengths in bytes of the prefix and suffix around its data.
    ///
    /// Public only for the workspace's own use.
    ///
    /// # Panics
    ///
    /// If either length is above 255: each is stored in one byte, and a length cut to fit would locate the data wrongly in every reader. The daemon's encoders write at most 128 bytes each.
    #[cfg(feature = "server")]
    pub fn from_header(header: &AccountHeader, (prefix_len, suffix_len): (usize, usize)) -> Self {
        Self {
            pubkey: header.pubkey,
            owner: header.owner,
            lamports: header.lamports,
            prefix_len: u8::try_from(prefix_len).expect("a prefix of at most 255 bytes"),
            suffix_len: u8::try_from(suffix_len).expect("a suffix of at most 255 bytes"),
            executable: u8::from(header.executable),
            signed: u8::from(header.txn_signature.is_some()),
        }
    }

    #[cfg(test)]
    pub(crate) fn framed_by(prefix_len: u8, suffix_len: u8) -> Self {
        Self {
            pubkey: Pubkey::default(),
            owner: Pubkey::default(),
            lamports: 0,
            prefix_len,
            suffix_len,
            executable: 0,
            signed: 0,
        }
    }

    /// Whether the account holds a program.
    pub fn executable(&self) -> bool {
        self.executable != 0
    }

    /// The bytes of the payload before the account data.
    pub fn prefix_len(&self) -> usize {
        usize::from(self.prefix_len)
    }

    /// The bytes of the payload after the account data.
    pub fn suffix_len(&self) -> usize {
        usize::from(self.suffix_len)
    }

    /// The range of the account data in a payload of `wire_len` bytes, or `None` when the payload is shorter than [`prefix_len`](Self::prefix_len) plus [`suffix_len`](Self::suffix_len).
    ///
    /// It never panics, and a range it returns lies inside the payload: a meta read from memory another process writes may name lengths its payload does not hold.
    pub fn data_range(&self, wire_len: usize) -> Option<Range<usize>> {
        let end = wire_len.checked_sub(self.suffix_len())?;
        (self.prefix_len() <= end).then_some(self.prefix_len()..end)
    }
}

#[cfg(feature = "server")]
impl AccountMeta {
    /// Whether the update carries the signature of a transaction.
    pub fn signed(&self) -> bool {
        self.signed != 0
    }

    /// The account data inside the payload `wire`.
    ///
    /// # Panics
    ///
    /// If `wire` is shorter than the prefix and suffix the meta names. A payload the daemon journaled with this meta never is.
    pub fn data<'w>(&self, wire: &'w [u8]) -> &'w [u8] {
        &wire[self.framed_data(wire.len())]
    }

    /// As [`data_range`](Self::data_range), for a payload the daemon journaled with this meta.
    ///
    /// # Panics
    ///
    /// If the payload is shorter than the prefix and suffix the meta names.
    pub(crate) fn framed_data(&self, wire_len: usize) -> Range<usize> {
        self.data_range(wire_len)
            .expect("a payload holds the prefix and the suffix its meta names")
    }

    /// The bytes of the payload `wire` after the account data: the write version, the transaction signature, the slot, the bank id and the creation time, as protobuf fields.
    ///
    /// # Panics
    ///
    /// If `wire` is shorter than [`suffix_len`](Self::suffix_len).
    pub fn suffix<'w>(&self, wire: &'w [u8]) -> &'w [u8] {
        &wire[wire.len() - self.suffix_len()..]
    }

    /// The write version the suffix of the payload `wire` carries: 0 when the suffix omits it, `None` when the suffix does not decode.
    ///
    /// # Panics
    ///
    /// If `wire` is shorter than [`suffix_len`](Self::suffix_len).
    pub fn write_version(&self, wire: &[u8]) -> Option<u64> {
        crate::suffix::decode(self.suffix(wire)).map(|found| found.write_version)
    }
}

// SAFETY: the meta is integers and byte arrays only, so every bit pattern is a valid value
unsafe impl hydrant::journal::Plain for AccountMeta {}

impl hydrant::journal::Schema for AccountMeta {
    const SCHEMA: u64 = SCHEMA;
}

const _: () =
    assert!(hydrant::journal::record_bytes::<AccountMeta>() == hydrant::journal::RECORD_BYTES);

const _: () = {
    use std::mem::{align_of, offset_of, size_of};
    assert!(size_of::<AccountMeta>() == 80 && align_of::<AccountMeta>() == 8);
    assert!(offset_of!(AccountMeta, pubkey) == 0);
    assert!(offset_of!(AccountMeta, owner) == 32);
    assert!(offset_of!(AccountMeta, lamports) == 64);
    assert!(offset_of!(AccountMeta, prefix_len) == 72);
    assert!(offset_of!(AccountMeta, suffix_len) == 73);
    assert!(offset_of!(AccountMeta, executable) == 74);
    assert!(offset_of!(AccountMeta, signed) == 75);
};

#[cfg(test)]
mod tests {
    use super::*;

    const PREFIX: u8 = 10;
    const SUFFIX: u8 = 20;
    const FRAMING: usize = PREFIX as usize + SUFFIX as usize;

    #[test]
    fn the_data_range_of_a_payload_that_holds_its_framing_lies_between_the_prefix_and_the_suffix() {
        let meta = AccountMeta::framed_by(PREFIX, SUFFIX);

        assert_eq!(meta.data_range(FRAMING), Some(10..10));
        assert_eq!(meta.data_range(FRAMING + 5), Some(10..15));
    }

    #[test]
    fn a_payload_shorter_than_its_framing_has_no_data_range() {
        let meta = AccountMeta::framed_by(PREFIX, SUFFIX);

        for short in [0, usize::from(SUFFIX) - 1, usize::from(SUFFIX), FRAMING - 1] {
            assert_eq!(meta.data_range(short), None, "{short}");
        }
        assert_eq!(AccountMeta::framed_by(u8::MAX, u8::MAX).data_range(0), None);
    }

    #[cfg(feature = "server")]
    mod from_header {
        use {super::*, crate::tests::support};

        const WIDEST: usize = u8::MAX as usize;

        #[test]
        fn the_longest_lengths_a_byte_holds_are_kept_whole() {
            let meta = AccountMeta::from_header(&support::header(7, 1), (WIDEST, WIDEST));

            assert_eq!((meta.prefix_len(), meta.suffix_len()), (WIDEST, WIDEST));
        }

        #[test]
        #[should_panic(expected = "a prefix of at most 255 bytes")]
        fn a_prefix_too_long_for_a_byte_is_refused_and_not_truncated() {
            AccountMeta::from_header(&support::header(7, 1), (WIDEST + 1, 0));
        }

        #[test]
        #[should_panic(expected = "a suffix of at most 255 bytes")]
        fn a_suffix_too_long_for_a_byte_is_refused_and_not_truncated() {
            AccountMeta::from_header(&support::header(7, 1), (0, WIDEST + 1));
        }
    }
}
