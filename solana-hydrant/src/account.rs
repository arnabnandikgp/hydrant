#[cfg(feature = "server")]
use crate::account_event::AccountHeader;
use {solana_pubkey::Pubkey, std::ops::Range};

pub const SCHEMA: u64 = u64::from_le_bytes(*b"ACCTv001");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub struct AccountMeta {
    pub pubkey: Pubkey,
    pub owner: Pubkey,
    pub lamports: u64,
    prefix_len: u8,
    suffix_len: u8,
    executable: u8,
    signed: u8,
}

impl AccountMeta {
    #[cfg(feature = "server")]
    pub fn from_header(header: &AccountHeader, (prefix_len, suffix_len): (usize, usize)) -> Self {
        Self {
            pubkey: header.pubkey,
            owner: header.owner,
            lamports: header.lamports,
            prefix_len: prefix_len as u8,
            suffix_len: suffix_len as u8,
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

    pub fn executable(&self) -> bool {
        self.executable != 0
    }

    pub fn prefix_len(&self) -> usize {
        usize::from(self.prefix_len)
    }

    pub fn suffix_len(&self) -> usize {
        usize::from(self.suffix_len)
    }

    pub fn data_range(&self, wire_len: usize) -> Range<usize> {
        self.prefix_len()..wire_len - self.suffix_len()
    }
}

#[cfg(feature = "server")]
impl AccountMeta {
    pub fn signed(&self) -> bool {
        self.signed != 0
    }

    pub fn data<'w>(&self, wire: &'w [u8]) -> &'w [u8] {
        &wire[self.data_range(wire.len())]
    }

    pub fn suffix<'w>(&self, wire: &'w [u8]) -> &'w [u8] {
        &wire[wire.len() - self.suffix_len()..]
    }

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
