use {
    crate::{
        account::AccountMeta,
        account_event::{AccountHeader, AccountUpdate, AccountWire, NO_SIGNATURE},
        wire::{MAX_PREFIX, MAX_SUFFIX, encode_prefix, encode_suffix},
    },
    hydrant::{
        journal::FrameMut,
        ring::{Assembled, Lanes, Reader, SweepClock},
    },
    solana_pubkey::Pubkey,
    solana_signature::Signature,
};

pub type AccountReader = Reader<AccountUpdate>;
/// The lanes that assemble the cells of the account ring into whole updates, in delivery order. Public only for the workspace's benches.
pub type AccountLanes = Lanes<AccountUpdate>;

impl Assembled for AccountUpdate {
    type Meta = AccountMeta;
    const PREFIX_BOUND: usize = MAX_PREFIX;
    const SUFFIX_BOUND: usize = MAX_SUFFIX;

    fn unwire(wire: AccountWire, published_at_ns: u64) -> AccountHeader {
        AccountHeader {
            published_at_ns,
            slot: wire.slot,
            bank_id: wire.bank_id,
            write_version: wire.write_version,
            pubkey: Pubkey::new_from_array(wire.pubkey),
            owner: Pubkey::new_from_array(wire.owner),
            lamports: wire.lamports,
            executable: wire.executable,
            rent_epoch: wire.rent_epoch,
            txn_signature: (wire.txn_signature != NO_SIGNATURE)
                .then(|| Signature::from(wire.txn_signature)),
        }
    }

    fn seal(header: &AccountHeader, frame: &mut FrameMut<'_>, clock: &SweepClock) -> AccountMeta {
        let mut prefix = [0; Self::PREFIX_BOUND];
        let prefix_len = encode_prefix(header, frame.data().len(), &mut prefix);
        frame.put_prefix(&prefix[..prefix_len]);
        let mut suffix = [0; Self::SUFFIX_BOUND];
        let suffix_len = encode_suffix(
            header,
            clock.realtime_ns(header.published_at_ns),
            &mut suffix,
        );
        frame.put_suffix(&suffix[..suffix_len]);
        AccountMeta::from_header(header, (prefix_len, suffix_len))
    }

    fn precedes(earlier: &AccountHeader, later: &AccountHeader) -> bool {
        earlier.bank_id == later.bank_id
            && earlier.pubkey == later.pubkey
            && earlier.write_version < later.write_version
    }
}
