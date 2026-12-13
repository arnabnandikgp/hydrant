use {
    super::support,
    crate::{
        account::AccountMeta,
        account_event::AccountHeader,
        client::Stored,
        suffix::{self, Suffix},
        wire::{MAX_SUFFIX, encode_suffix, framed},
    },
    solana_signature::Signature,
};

const CREATED_AT_NS: u64 = 1_700_000_000_123_456_789;

const DATA: usize = 3000;

fn data() -> Vec<u8> {
    (0..DATA).map(|byte| byte as u8).collect()
}

fn stored_of(meta: AccountMeta, len: usize) -> Stored {
    Stored {
        slot: 7,
        horizon: 7,
        meta,
        len,
    }
}

#[test]
fn the_data_range_of_an_update_is_exactly_the_account_data_inside_the_stored_wire() {
    let data = data();
    let (meta, wire) = framed(&support::header_for(7, 1, 2), &data);
    let stored = stored_of(meta, wire.len());

    let range = stored.data_range().expect("a data range");

    assert_eq!(&wire[range], &data[..]);
}

fn suffix_of(header: &AccountHeader, created_at_ns: u64) -> Vec<u8> {
    let mut scratch = [0; MAX_SUFFIX];
    let len = encode_suffix(header, created_at_ns, &mut scratch);
    scratch[..len].to_vec()
}

#[test]
fn a_suffix_with_every_optional_field_decodes_to_what_the_server_encoded() {
    let header = AccountHeader {
        write_version: u64::MAX,
        slot: u64::MAX,
        bank_id: u64::MAX,
        txn_signature: Some(Signature::from([0xab; 64])),
        ..support::header_for(7, 1, 2)
    };
    let encoded = suffix_of(&header, CREATED_AT_NS);

    assert_eq!(
        suffix::decode(&encoded),
        Some(Suffix {
            write_version: u64::MAX,
            txn_signature: Some(&[0xab; 64]),
            slot: u64::MAX,
            bank_id: u64::MAX,
            created_at_ns: CREATED_AT_NS,
        })
    );
}

#[cfg(all(target_os = "linux", not(miri)))]
mod shared {
    use {
        super::*,
        crate::{
            account::SCHEMA,
            client::{Received, Receiver},
        },
        hydrant::journal::{Ended, JournalConfig, Opened, SweepStats, open},
        std::{
            fs, process,
            sync::atomic::{AtomicU32, Ordering::Relaxed},
        },
    };

    const BUDGET: usize = 2 << 20;
    const LARGEST_UPDATE: usize = 256 << 10;

    static SCRATCH: AtomicU32 = AtomicU32::new(0);

    #[test]
    fn a_receiver_reads_the_account_the_server_framed() {
        let dir = std::env::temp_dir().join(format!(
            "hydrant-client-{}-{}",
            process::id(),
            SCRATCH.fetch_add(1, Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        let Opened {
            mut writer,
            ports: _ports,
            observer: _observer,
            ..
        } = open::<AccountMeta>(
            JournalConfig::default()
                .with_budget(BUDGET)
                .with_largest_update(LARGEST_UPDATE)
                .with_open_drafts(1)
                .shared_at(dir.clone(), SCHEMA)
                .unwrap(),
        )
        .unwrap();
        let mut receiver = Receiver::attach(&dir).unwrap();
        let data = data();
        let header = support::header_for(7, 1, 2);
        let (meta, wire) = framed(&header, &data);
        writer.put(&wire, meta, 7);
        writer.end_sweep(SweepStats::default());

        let Received::Account(account) = receiver.next() else {
            panic!("an account");
        };
        assert_eq!(account.data, &data[..]);
        assert_eq!(account.write_version, 7);
        assert_eq!((account.slot, account.pubkey), (7, header.pubkey));
        assert_eq!(account.owner, header.owner);
        writer.close(Ended::Shutdown);
        let _ = fs::remove_dir_all(&dir);
    }
}
