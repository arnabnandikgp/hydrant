use super::{TxnSignature, Via};

const TOKEN_ACCOUNT_LEN: usize = 165;
const TOKEN_ACCOUNT_STATE_OFFSET: usize = 108;
const MULTISIG_LEN: usize = 355;
const ACCOUNT_TYPE_ACCOUNT: u8 = 2;

/// A constraint that the account data holds `bytes` at `offset`. Public only for the workspace's benches.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Memcmp {
    /// Where in the account data the bytes must be.
    pub offset: usize,
    /// The bytes the data must hold there.
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Group {
    offset: u32,
    len: u8,
}

impl Group {
    pub fn window(self, data: &[u8]) -> Option<&[u8]> {
        let start = self.offset as usize;
        data.get(start..start + usize::from(self.len))
    }
}

impl Memcmp {
    /// The window of the data this comparison reads, by which a router indexes it. `None` when the offset is above `u32::MAX` or the bytes are more than 255.
    pub fn group(&self) -> Option<Group> {
        Some(Group {
            offset: u32::try_from(self.offset).ok()?,
            len: u8::try_from(self.bytes.len()).ok()?,
        })
    }

    fn matches(&self, data: &[u8]) -> bool {
        #[cfg(test)]
        super::probe::evaluated();
        self.offset
            .checked_add(self.bytes.len())
            .and_then(|end| data.get(self.offset..end))
            .is_some_and(|window| window == self.bytes)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lamports {
    Eq(u64),
    Ne(u64),
    Lt(u64),
    Gt(u64),
}

impl Lamports {
    fn matches(self, lamports: u64) -> bool {
        match self {
            Self::Eq(bound) => lamports == bound,
            Self::Ne(bound) => lamports != bound,
            Self::Lt(bound) => lamports < bound,
            Self::Gt(bound) => lamports > bound,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Criteria {
    pub memcmp: Vec<Memcmp>,
    pub datasize: Option<usize>,
    pub token_account: bool,
    pub lamports: Vec<Lamports>,
    pub signature: TxnSignature,
}

impl Criteria {
    pub fn matches_via(&self, via: Via, data: &[u8], lamports: u64) -> bool {
        (via == Via::Datasize || self.datasize_matches(data))
            && (!self.token_account || is_initialized_token_account(data))
            && self.lamports.iter().all(|bound| bound.matches(lamports))
            && self.unproved_memcmp(via).all(|memcmp| memcmp.matches(data))
    }

    fn datasize_matches(&self, data: &[u8]) -> bool {
        let Some(size) = self.datasize else {
            return true;
        };
        #[cfg(test)]
        super::probe::evaluated();
        data.len() == size
    }

    fn unproved_memcmp(&self, via: Via) -> impl Iterator<Item = &Memcmp> {
        let proved = usize::from(matches!(via, Via::Memcmp(_)));
        self.memcmp.iter().skip(proved)
    }
}

fn is_initialized_token_account(data: &[u8]) -> bool {
    let initialized = data
        .get(TOKEN_ACCOUNT_STATE_OFFSET)
        .is_some_and(|&state| state != 0);
    initialized && (data.len() == TOKEN_ACCOUNT_LEN || has_account_type_extension(data))
}

fn has_account_type_extension(data: &[u8]) -> bool {
    data.len() > TOKEN_ACCOUNT_LEN
        && data.len() != MULTISIG_LEN
        && data[TOKEN_ACCOUNT_LEN] == ACCOUNT_TYPE_ACCOUNT
}
