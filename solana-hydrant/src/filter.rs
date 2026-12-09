mod criteria;
pub mod hasher;
mod slice;

use {
    crate::account::AccountMeta, bytes::Bytes, hasher::KeySet, hydrant::journal::EventRef,
    solana_pubkey::Pubkey, yellowstone_grpc_proto::cuckoo::CuckooFilter,
};
pub use {
    criteria::{Criteria, Group, Lamports, Memcmp},
    slice::DataSlice,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TxnSignature {
    #[default]
    Any,
    Required,
    Forbidden,
}

#[derive(Debug)]
pub enum Index<'a> {
    Pubkeys(&'a KeySet<Pubkey>),
    Owners(&'a KeySet<Pubkey>),
    Memcmp(Group, &'a [u8]),
    Datasize(u32),
    Scan,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Via {
    Pubkey,
    Owner,
    Memcmp(Group),
    Datasize,
    Scan,
}

#[cfg(test)]
pub mod probe {
    use std::cell::Cell;

    thread_local!(static EVALUATIONS: Cell<usize> = const { Cell::new(0) });

    pub fn evaluated() {
        EVALUATIONS.with(|count| count.set(count.get() + 1));
    }

    pub fn take() -> usize {
        EVALUATIONS.with(Cell::take)
    }
}

#[derive(Debug)]
#[repr(C)]
pub struct AccountFilter {
    pub pubkeys: KeySet<Pubkey>,
    pub cuckoo: Option<Box<CuckooFilter<[u8; 32]>>>,
    pub owners: KeySet<Pubkey>,
    pub criteria: Criteria,
    pub name: Bytes,
}

impl AccountFilter {
    pub fn unconstrained(name: Bytes) -> Self {
        Self {
            name,
            pubkeys: KeySet::default(),
            owners: KeySet::default(),
            cuckoo: None,
            criteria: Criteria::default(),
        }
    }

    pub fn index(&self) -> Index<'_> {
        if self.cuckoo.is_some() {
            return Index::Scan;
        }
        if !self.pubkeys.is_empty() {
            return Index::Pubkeys(&self.pubkeys);
        }
        if !self.owners.is_empty() {
            return Index::Owners(&self.owners);
        }
        let first_memcmp = self.criteria.memcmp.first();
        if let Some((group, memcmp)) = first_memcmp.and_then(|m| Some((m.group()?, m))) {
            return Index::Memcmp(group, &memcmp.bytes);
        }
        match self.criteria.datasize.map(u32::try_from) {
            Some(Ok(size)) => Index::Datasize(size),
            _ => Index::Scan,
        }
    }

    pub fn matches(&self, event: &EventRef<'_, AccountMeta>) -> bool {
        self.matches_via(event, Via::Scan)
    }

    pub fn matches_via(&self, event: &EventRef<'_, AccountMeta>, via: Via) -> bool {
        let meta = event.meta;
        (via != Via::Scan || self.holds_pubkey(&meta.pubkey))
            && (via == Via::Owner || self.holds_owner(&meta.owner))
            && match self.criteria.signature {
                TxnSignature::Any => true,
                TxnSignature::Required => meta.signed(),
                TxnSignature::Forbidden => !meta.signed(),
            }
            && self
                .criteria
                .matches_via(via, meta.data(event.payload.bytes()), meta.lamports)
    }

    fn holds_pubkey(&self, pubkey: &Pubkey) -> bool {
        if self.pubkeys.is_empty() && self.cuckoo.is_none() {
            return true;
        }
        #[cfg(test)]
        probe::evaluated();
        self.pubkeys.contains(pubkey) || self.in_cuckoo(pubkey)
    }

    fn in_cuckoo(&self, pubkey: &Pubkey) -> bool {
        self.cuckoo
            .as_ref()
            .is_some_and(|cuckoo| cuckoo.contains(&pubkey.to_bytes()))
    }

    fn holds_owner(&self, owner: &Pubkey) -> bool {
        if self.owners.is_empty() {
            return true;
        }
        #[cfg(test)]
        probe::evaluated();
        self.owners.contains(owner)
    }
}
