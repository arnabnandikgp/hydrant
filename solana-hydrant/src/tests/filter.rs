use super::{
    random::{Rng, World, random_subscription, run_seed, sorted},
    support::{self, Update},
};

use {
    crate::{
        account_event::AccountHeader,
        request::{self, Limits, MatchAll, Rejected, Request},
        routes::Routes,
    },
    base64::{Engine, engine::general_purpose::STANDARD},
    hydrant::shard::{Router, SessionKey},
    hydrant_grpc::frames::Head,
    prost::Message,
    solana_pubkey::Pubkey,
    tonic::Code,
    yellowstone_grpc_proto::{
        cuckoo::CuckooFilter,
        geyser::{
            CommitmentLevel, CuckooFilter as CuckooFilterProto, SubscribeRequest,
            SubscribeRequestAccountsDataSlice, SubscribeRequestFilterAccounts,
            SubscribeRequestFilterAccountsFilter, SubscribeRequestFilterAccountsFilterLamports,
            SubscribeRequestFilterAccountsFilterMemcmp, SubscribeRequestFilterSlots,
            SubscribeRequestPing, SubscribeUpdate,
            subscribe_request_filter_accounts_filter::Filter,
            subscribe_request_filter_accounts_filter_lamports::Cmp,
            subscribe_request_filter_accounts_filter_memcmp::Data,
        },
    },
};

struct Account {
    pubkey: u8,
    owner: u8,
    lamports: u64,
    data: Vec<u8>,
    signed: bool,
}

impl Default for Account {
    fn default() -> Self {
        Self {
            pubkey: 1,
            owner: 2,
            lamports: 100,
            data: vec![0, 1, 2, 3, 4, 5, 6, 7],
            signed: false,
        }
    }
}

impl Account {
    fn update(&self) -> Update {
        let header = AccountHeader {
            bank_id: 1,
            write_version: 5,
            lamports: self.lamports,
            txn_signature: self.signed.then(|| [7; 64].into()),
            ..support::header_for(9, self.pubkey, self.owner)
        };
        Update::new(header, self.data.clone())
    }
}

fn accounts(filters: Vec<(&str, SubscribeRequestFilterAccounts)>) -> SubscribeRequest {
    SubscribeRequest {
        accounts: filters
            .into_iter()
            .map(|(name, filter)| (name.to_string(), filter))
            .collect(),
        ..Default::default()
    }
}

fn single(filter: SubscribeRequestFilterAccounts) -> SubscribeRequest {
    accounts(vec![("f", filter)])
}

fn any_number_of_filters() -> Limits {
    Limits {
        filters: usize::MAX,
        ..Limits::default()
    }
}

fn subscribe(request: SubscribeRequest) -> Result<request::Subscribe, tonic::Status> {
    match request::parse(request, &any_number_of_filters())? {
        Request::Subscribe(subscribe) => Ok(subscribe),
        Request::Ping(_) => panic!("not a subscribe request"),
    }
}

fn matched_names(request: SubscribeRequest, account: &Account) -> Vec<String> {
    let subscribe = subscribe(request).unwrap();
    let subscription = &subscribe.subscription;
    let update = account.update();
    let event = update.event();
    let mut names = Vec::new();
    subscription
        .names(subscription.mask_for(&event), &event)
        .put(&mut names);
    let mut names = SubscribeUpdate::decode(&names[..]).unwrap().filters;
    names.sort();
    names
}

fn pubkeys(keys: &[u8]) -> Vec<String> {
    keys.iter()
        .map(|byte| support::key(*byte).to_string())
        .collect()
}

fn criterion(filter: Filter) -> SubscribeRequestFilterAccounts {
    SubscribeRequestFilterAccounts {
        filters: vec![SubscribeRequestFilterAccountsFilter {
            filter: Some(filter),
        }],
        ..Default::default()
    }
}

fn memcmp(offset: u64, data: Data) -> Filter {
    Filter::Memcmp(SubscribeRequestFilterAccountsFilterMemcmp {
        offset,
        data: Some(data),
    })
}

fn lamports(cmp: Cmp) -> Filter {
    Filter::Lamports(SubscribeRequestFilterAccountsFilterLamports { cmp: Some(cmp) })
}

fn expect_names(request: SubscribeRequest, account: Account, expected: &[&str]) {
    assert_eq!(matched_names(request, &account), expected);
}

#[test]
fn account_and_owner_lists_must_both_match_when_both_are_given() {
    let filter = |account: &[u8], owner: &[u8]| {
        single(SubscribeRequestFilterAccounts {
            account: pubkeys(account),
            owner: pubkeys(owner),
            ..Default::default()
        })
    };
    expect_names(filter(&[1, 9], &[]), Account::default(), &["f"]);
    expect_names(filter(&[9], &[]), Account::default(), &[]);
    expect_names(filter(&[], &[2]), Account::default(), &["f"]);
    expect_names(filter(&[], &[9]), Account::default(), &[]);
    expect_names(filter(&[1], &[2]), Account::default(), &["f"]);
    expect_names(filter(&[1], &[9]), Account::default(), &[]);
    expect_names(filter(&[9], &[2]), Account::default(), &[]);
}

fn cuckoo_of(keys: &[u8]) -> CuckooFilterProto {
    let mut filter = CuckooFilter::<[u8; 32]>::with_capacity(16).unwrap();
    for key in keys {
        filter.insert(&support::key(*key).to_bytes()).unwrap();
    }
    CuckooFilterProto::from(&filter)
}

fn with_cuckoo(keys: &[u8]) -> SubscribeRequestFilterAccounts {
    SubscribeRequestFilterAccounts {
        cuckoo_accounts_filter: Some(cuckoo_of(keys)),
        ..Default::default()
    }
}

#[test]
fn a_cuckoo_filter_matches_the_pubkeys_it_holds() {
    let account = |pubkey| Account {
        pubkey,
        ..Account::default()
    };
    expect_names(single(with_cuckoo(&[1, 7])), account(1), &["f"]);
    expect_names(single(with_cuckoo(&[1, 7])), account(7), &["f"]);
    expect_names(single(with_cuckoo(&[1, 7])), account(2), &[]);
    expect_names(single(with_cuckoo(&[])), account(1), &[]);
}

#[test]
fn a_cuckoo_filter_and_an_account_list_match_either_and_the_owner_list_must_also_match() {
    let account = |pubkey| Account {
        pubkey,
        ..Account::default()
    };
    let request = |owner: &[u8]| {
        single(SubscribeRequestFilterAccounts {
            account: pubkeys(&[3]),
            owner: pubkeys(owner),
            ..with_cuckoo(&[1])
        })
    };
    expect_names(request(&[]), account(1), &["f"]);
    expect_names(request(&[]), account(3), &["f"]);
    expect_names(request(&[]), account(2), &[]);
    expect_names(request(&[2]), account(3), &["f"]);
    expect_names(request(&[9]), account(3), &[]);
    expect_names(request(&[9]), account(1), &[]);
}

#[test]
fn a_filter_without_criteria_matches_everything() {
    expect_names(
        single(SubscribeRequestFilterAccounts::default()),
        Account::default(),
        &["f"],
    );
}

#[test]
fn memcmp_compares_bytes_at_an_offset_in_all_three_encodings() {
    let bytes = |offset, data: &[u8]| single(criterion(memcmp(offset, Data::Bytes(data.to_vec()))));
    expect_names(bytes(2, &[2, 3]), Account::default(), &["f"]);
    expect_names(bytes(2, &[3, 4]), Account::default(), &[]);
    expect_names(bytes(6, &[6, 7]), Account::default(), &["f"]);
    expect_names(bytes(7, &[7, 8]), Account::default(), &[]);
    expect_names(bytes(u64::MAX - 1, &[1]), Account::default(), &[]);

    let base58 = bs58::encode([2, 3]).into_string();
    expect_names(
        single(criterion(memcmp(2, Data::Base58(base58)))),
        Account::default(),
        &["f"],
    );
    let base64 = "AgM=".to_string();
    expect_names(
        single(criterion(memcmp(2, Data::Base64(base64)))),
        Account::default(),
        &["f"],
    );
}

#[test]
fn datasize_requires_the_exact_length() {
    let size = |size| single(criterion(Filter::Datasize(size)));
    expect_names(size(8), Account::default(), &["f"]);
    expect_names(size(7), Account::default(), &[]);
}

#[test]
fn token_account_state_follows_the_plugin_rule_for_token_2022_extensions() {
    let token = |len: usize, state: u8, account_type: u8| {
        let mut data = vec![0; len];
        if len > 108 {
            data[108] = state;
        }
        if len > 165 {
            data[165] = account_type;
        }
        Account {
            data,
            ..Account::default()
        }
    };
    let request = || single(criterion(Filter::TokenAccountState(true)));
    expect_names(request(), token(165, 1, 0), &["f"]);
    expect_names(request(), token(165, 2, 0), &["f"]);
    expect_names(request(), token(165, 0, 0), &[]);
    expect_names(request(), token(170, 1, 2), &["f"]);
    expect_names(request(), token(170, 0, 2), &[]);
    expect_names(request(), token(170, 1, 1), &[]);
    expect_names(request(), token(166, 1, 0), &[]);
    expect_names(request(), token(355, 1, 2), &[]);
    expect_names(request(), token(100, 1, 0), &[]);
}

#[test]
fn lamports_comparisons_follow_the_reference_direction() {
    let rows = [
        (Cmp::Eq(100), true),
        (Cmp::Eq(99), false),
        (Cmp::Ne(99), true),
        (Cmp::Ne(100), false),
        (Cmp::Lt(101), true),
        (Cmp::Lt(100), false),
        (Cmp::Gt(99), true),
        (Cmp::Gt(100), false),
    ];
    for (cmp, expected) in rows {
        let names = matched_names(single(criterion(lamports(cmp))), &Account::default());
        assert_eq!(!names.is_empty(), expected, "{cmp:?}");
    }
}

#[test]
fn nonempty_txn_signature_selects_signed_or_unsigned_updates() {
    let request = |required| {
        single(SubscribeRequestFilterAccounts {
            nonempty_txn_signature: Some(required),
            ..Default::default()
        })
    };
    let signed = || Account {
        signed: true,
        ..Account::default()
    };
    expect_names(request(true), signed(), &["f"]);
    expect_names(request(true), Account::default(), &[]);
    expect_names(request(false), signed(), &[]);
    expect_names(request(false), Account::default(), &["f"]);
}

#[test]
fn several_criteria_in_one_filter_must_all_hold() {
    let filter = SubscribeRequestFilterAccounts {
        filters: vec![
            SubscribeRequestFilterAccountsFilter {
                filter: Some(Filter::Datasize(8)),
            },
            SubscribeRequestFilterAccountsFilter {
                filter: Some(lamports(Cmp::Gt(50))),
            },
        ],
        ..Default::default()
    };
    expect_names(single(filter.clone()), Account::default(), &["f"]);
    let poor = Account {
        lamports: 10,
        ..Account::default()
    };
    expect_names(single(filter), poor, &[]);
}

#[test]
fn the_response_lists_every_matching_filter_and_only_those() {
    let by_account = SubscribeRequestFilterAccounts {
        account: pubkeys(&[1]),
        ..Default::default()
    };
    let by_owner = SubscribeRequestFilterAccounts {
        owner: pubkeys(&[2]),
        ..Default::default()
    };
    let by_other_owner = SubscribeRequestFilterAccounts {
        owner: pubkeys(&[3]),
        ..Default::default()
    };
    let request = || {
        accounts(vec![
            ("by-account", by_account.clone()),
            ("by-owner", by_owner.clone()),
            ("elsewhere", by_other_owner.clone()),
        ])
    };
    expect_names(request(), Account::default(), &["by-account", "by-owner"]);
    let other = Account {
        pubkey: 5,
        ..Account::default()
    };
    expect_names(request(), other, &["by-owner"]);
    let stranger = Account {
        pubkey: 5,
        owner: 6,
        ..Account::default()
    };
    expect_names(request(), stranger, &[]);
}

#[test]
fn data_slices_keep_the_listed_ranges_and_skip_those_past_the_end() {
    let slice = |ranges: &[(u64, u64)]| {
        let request = SubscribeRequest {
            accounts_data_slice: ranges
                .iter()
                .map(|(offset, length)| SubscribeRequestAccountsDataSlice {
                    offset: *offset,
                    length: *length,
                })
                .collect(),
            ..single(SubscribeRequestFilterAccounts::default())
        };
        let slice = subscribe(request).unwrap().subscription.slice;
        slice
            .parts(&[0, 1, 2, 3, 4, 5, 6, 7])
            .flatten()
            .copied()
            .collect::<Vec<u8>>()
    };
    assert_eq!(slice(&[]), [0, 1, 2, 3, 4, 5, 6, 7]);
    assert_eq!(slice(&[(2, 2)]), [2, 3]);
    assert_eq!(slice(&[(0, 1), (6, 2)]), [0, 6, 7]);
    assert_eq!(slice(&[(6, 3)]), Vec::<u8>::new());
    assert_eq!(slice(&[(0, 0)]), Vec::<u8>::new());
}

fn rejected(request: SubscribeRequest) -> tonic::Status {
    request::parse(request, &Limits::default()).unwrap_err()
}

#[test]
fn malformed_filters_are_invalid_argument() {
    let malformed = [
        single(SubscribeRequestFilterAccounts {
            account: vec!["not a key".into()],
            ..Default::default()
        }),
        single(SubscribeRequestFilterAccounts {
            filters: vec![SubscribeRequestFilterAccountsFilter { filter: None }],
            ..Default::default()
        }),
        single(criterion(Filter::TokenAccountState(false))),
        single(criterion(memcmp(0, Data::Base58("0OIl".into())))),
        single(criterion(memcmp(0, Data::Base64("***".into())))),
        single(criterion(memcmp(0, Data::Bytes(vec![0; 129])))),
        single(criterion(memcmp(u64::MAX, Data::Bytes(vec![0; 2])))),
        single(SubscribeRequestFilterAccounts {
            filters: vec![
                SubscribeRequestFilterAccountsFilter {
                    filter: Some(Filter::Datasize(1)),
                },
                SubscribeRequestFilterAccountsFilter {
                    filter: Some(Filter::Datasize(2)),
                },
            ],
            ..Default::default()
        }),
        single(SubscribeRequestFilterAccounts {
            filters: (0..5)
                .map(|_| SubscribeRequestFilterAccountsFilter {
                    filter: Some(lamports(Cmp::Gt(1))),
                })
                .collect(),
            ..Default::default()
        }),
        SubscribeRequest {
            accounts_data_slice: vec![
                SubscribeRequestAccountsDataSlice {
                    offset: 4,
                    length: 2,
                },
                SubscribeRequestAccountsDataSlice {
                    offset: 0,
                    length: 1,
                },
            ],
            ..Default::default()
        },
        SubscribeRequest {
            accounts_data_slice: vec![
                SubscribeRequestAccountsDataSlice {
                    offset: 0,
                    length: 4,
                },
                SubscribeRequestAccountsDataSlice {
                    offset: 3,
                    length: 1,
                },
            ],
            ..Default::default()
        },
        SubscribeRequest {
            accounts_data_slice: vec![SubscribeRequestAccountsDataSlice {
                offset: u64::MAX,
                length: 1,
            }],
            ..Default::default()
        },
        SubscribeRequest {
            commitment: Some(77),
            ..Default::default()
        },
    ];
    for request in malformed {
        assert_eq!(
            rejected(request.clone()).code(),
            Code::InvalidArgument,
            "{request:?}"
        );
    }
}

#[test]
fn parts_hydrant_cannot_serve_are_unimplemented() {
    let unsupported = [
        SubscribeRequest {
            slots: [("s".to_string(), SubscribeRequestFilterSlots::default())].into(),
            ..Default::default()
        },
        SubscribeRequest {
            transactions: [("t".to_string(), Default::default())].into(),
            ..Default::default()
        },
        SubscribeRequest {
            transactions_status: [("t".to_string(), Default::default())].into(),
            ..Default::default()
        },
        SubscribeRequest {
            blocks: [("b".to_string(), Default::default())].into(),
            ..Default::default()
        },
        SubscribeRequest {
            blocks_meta: [("b".to_string(), Default::default())].into(),
            ..Default::default()
        },
        SubscribeRequest {
            entry: [("e".to_string(), Default::default())].into(),
            ..Default::default()
        },
        SubscribeRequest {
            block_footer: [("e".to_string(), Default::default())].into(),
            ..Default::default()
        },
        SubscribeRequest {
            commitment: Some(CommitmentLevel::Confirmed as i32),
            ..Default::default()
        },
        SubscribeRequest {
            commitment: Some(CommitmentLevel::Finalized as i32),
            ..Default::default()
        },
    ];
    for request in unsupported {
        let status = rejected(request.clone());
        assert_eq!(status.code(), Code::Unimplemented, "{request:?}");
    }
}

#[test]
fn processed_commitment_is_accepted_and_a_ping_short_circuits_the_rest() {
    let processed = SubscribeRequest {
        commitment: Some(CommitmentLevel::Processed as i32),
        ..single(SubscribeRequestFilterAccounts::default())
    };
    assert!(subscribe(processed).is_ok());
    let ping = SubscribeRequest {
        ping: Some(SubscribeRequestPing { id: 42 }),
        slots: [("s".to_string(), SubscribeRequestFilterSlots::default())].into(),
        ..Default::default()
    };
    assert!(matches!(
        request::parse(ping, &Limits::default()),
        Ok(Request::Ping(42))
    ));
}

#[test]
fn a_request_with_no_accounts_and_no_from_slot_asks_for_nothing() {
    let empty = subscribe(SubscribeRequest::default()).unwrap();
    assert!(empty.asks_for_nothing());
    let replay = subscribe(SubscribeRequest {
        from_slot: Some(1),
        ..Default::default()
    })
    .unwrap();
    assert!(!replay.asks_for_nothing());
}

fn within(limits: Limits, request: SubscribeRequest) -> Result<Request, tonic::Status> {
    request::parse(request, &limits)
}

fn distinct_pubkeys(count: usize) -> Vec<String> {
    (0..count)
        .map(|index| Pubkey::new_from_array([index as u8; 32]).to_string())
        .collect()
}

fn assert_limit_named(status: tonic::Status, limit: usize) {
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert!(
        status.message().contains(&format!("only {limit} allowed")),
        "{}",
        status.message()
    );
}

#[test]
fn more_filters_than_the_limit_are_rejected_naming_the_limit() {
    let limits = Limits {
        filters: 2,
        ..Limits::default()
    };
    let filters = |count: usize| {
        accounts(
            ["a", "b", "c"]
                .into_iter()
                .take(count)
                .map(|name| (name, SubscribeRequestFilterAccounts::default()))
                .collect(),
        )
    };

    assert!(within(limits, filters(2)).is_ok());
    assert_limit_named(within(limits, filters(3)).unwrap_err(), 2);
}

#[test]
fn more_data_slices_than_the_limit_are_rejected_naming_the_limit() {
    let limits = Limits {
        data_slices: 2,
        ..Limits::default()
    };
    let slices = |count: u64| SubscribeRequest {
        accounts_data_slice: (0..count)
            .map(|index| SubscribeRequestAccountsDataSlice {
                offset: index * 10,
                length: 1,
            })
            .collect(),
        ..single(SubscribeRequestFilterAccounts::default())
    };

    assert!(within(limits, slices(2)).is_ok());
    assert_limit_named(within(limits, slices(3)).unwrap_err(), 2);
}

#[test]
fn the_default_limits_are_the_plugins_defaults_except_for_128_filters() {
    const PAST_THE_OLD_PUBKEY_LIMIT: u32 = 10_001;
    const PAST_THE_OLD_SLICE_LIMIT: u64 = 33;
    const DEFAULT_FILTERS: usize = 128;
    let limits = Limits::default();
    let names: Vec<String> = (0..=DEFAULT_FILTERS)
        .map(|index| format!("f{index}"))
        .collect();
    let filters = |count: usize| {
        accounts(
            names[..count]
                .iter()
                .map(|name| (name.as_str(), SubscribeRequestFilterAccounts::default()))
                .collect(),
        )
    };
    let many_pubkeys = single(SubscribeRequestFilterAccounts {
        account: (0..PAST_THE_OLD_PUBKEY_LIMIT)
            .map(|index| {
                let mut bytes = [0; 32];
                bytes[..4].copy_from_slice(&index.to_le_bytes());
                Pubkey::new_from_array(bytes).to_string()
            })
            .collect(),
        ..Default::default()
    });
    let many_slices = SubscribeRequest {
        accounts_data_slice: (0..PAST_THE_OLD_SLICE_LIMIT)
            .map(|index| SubscribeRequestAccountsDataSlice {
                offset: index * 10,
                length: 1,
            })
            .collect(),
        ..single(SubscribeRequestFilterAccounts::default())
    };

    assert!(within(limits, many_pubkeys).is_ok());
    assert!(within(limits, many_slices).is_ok());
    assert!(within(limits, filters(DEFAULT_FILTERS)).is_ok());
    assert_limit_named(
        within(limits, filters(DEFAULT_FILTERS + 1)).unwrap_err(),
        DEFAULT_FILTERS,
    );
    assert!(within(any_number_of_filters(), filters(DEFAULT_FILTERS + 1)).is_ok());
    assert_eq!(limits.message_bytes, 4 * 1024 * 1024);
    assert_eq!(limits.cuckoo_bytes, 1024 * 1024);
}

#[test]
fn a_request_with_more_filters_than_mask_bits_names_every_matching_filter() {
    const OWNERS: usize = 5;
    for count in [65, 200, 1_000] {
        let names: Vec<String> = (0..count).map(|index| format!("f{index:04}")).collect();
        let owned_by = |index: usize| SubscribeRequestFilterAccounts {
            owner: vec![support::key(2 + (index % OWNERS) as u8).to_string()],
            ..Default::default()
        };
        let request = accounts(
            names
                .iter()
                .enumerate()
                .map(|(index, name)| (name.as_str(), owned_by(index)))
                .collect(),
        );
        let expected: Vec<&str> = names.iter().step_by(OWNERS).map(String::as_str).collect();

        expect_names(request, Account::default(), &expected);
    }
}

#[test]
fn a_ping_is_validated_like_any_request_and_never_ponged_over_an_invalid_filter() {
    let limits = Limits {
        filters: 0,
        ..Limits::default()
    };
    let ping = |accounts| SubscribeRequest {
        ping: Some(SubscribeRequestPing { id: 1 }),
        ..accounts
    };

    assert!(matches!(
        within(limits, ping(SubscribeRequest::default())),
        Ok(Request::Ping(1))
    ));
    let refused = within(limits, ping(single(Default::default()))).unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    let malformed = ping(single(criterion(Filter::TokenAccountState(false))));
    assert_eq!(rejected(malformed).code(), Code::InvalidArgument);
}

fn assert_refused(status: tonic::Status, text: &str) {
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(status.message(), format!("failed to create filter: {text}"));
}

#[test]
fn a_filter_naming_nothing_is_refused_when_match_all_is_forbidden() {
    let limits = Limits {
        match_all: MatchAll::Forbidden,
        ..Limits::default()
    };
    let named = SubscribeRequestFilterAccounts {
        owner: distinct_pubkeys(1),
        ..Default::default()
    };

    assert!(
        within(
            Limits::default(),
            single(SubscribeRequestFilterAccounts::default())
        )
        .is_ok()
    );
    assert!(within(limits, single(named)).is_ok());
    assert_refused(
        within(limits, single(SubscribeRequestFilterAccounts::default())).unwrap_err(),
        "Subscribe on full stream with `any` is not allowed, at least one filter required",
    );
}

#[test]
fn account_and_owner_maxima_apply_per_filter() {
    let limits = Limits {
        account_keys: 2,
        owner_keys: 1,
        ..Limits::default()
    };
    let with = |account, owner| {
        single(SubscribeRequestFilterAccounts {
            account: distinct_pubkeys(account),
            owner: distinct_pubkeys(owner),
            ..Default::default()
        })
    };
    let max = "Max amount of Pubkeys reached, only";

    assert!(within(limits, with(2, 1)).is_ok());
    assert_refused(
        within(limits, with(3, 1)).unwrap_err(),
        &format!("{max} 2 allowed"),
    );
    assert_refused(
        within(limits, with(2, 2)).unwrap_err(),
        &format!("{max} 1 allowed"),
    );
}

#[test]
fn a_rejected_pubkey_or_owner_is_refused_by_name() {
    let banned = Pubkey::new_from_array([9; 32]);
    let limits = Limits {
        rejected_accounts: Rejected::listing(vec![banned]),
        rejected_owners: Rejected::listing(vec![banned]),
        ..Limits::default()
    };
    let naming = |account: Vec<String>, owner: Vec<String>| {
        single(SubscribeRequestFilterAccounts {
            account,
            owner,
            ..Default::default()
        })
    };
    let text = format!("Pubkey {banned} in filters is not allowed");

    assert!(within(limits, naming(distinct_pubkeys(2), distinct_pubkeys(2))).is_ok());
    assert_refused(
        within(limits, naming(vec![banned.to_string()], vec![])).unwrap_err(),
        &text,
    );
    assert_refused(
        within(limits, naming(vec![], vec![banned.to_string()])).unwrap_err(),
        &text,
    );
}

#[test]
fn a_cuckoo_filter_that_is_not_the_shape_the_client_library_builds_is_refused_by_its_fault() {
    let sound = cuckoo_of(&[1]);
    let buckets = sound.bucket_count;
    let malformed = [
        (
            CuckooFilterProto {
                hash_algorithm: 1,
                ..sound.clone()
            },
            "cuckoo filter hash algorithm must be SIP_HASH",
        ),
        (
            CuckooFilterProto {
                entries_per_bucket: 2,
                ..sound.clone()
            },
            "cuckoo filter must have 4 entries per bucket",
        ),
        (
            CuckooFilterProto {
                fingerprint_bits: 8,
                ..sound.clone()
            },
            "cuckoo filter must have 16 fingerprint bits",
        ),
        (
            CuckooFilterProto {
                bucket_count: 3,
                data: vec![0; 24],
                ..sound.clone()
            },
            "cuckoo filter bucket count must be a power of two",
        ),
        (
            CuckooFilterProto {
                bucket_count: 0,
                data: Vec::new(),
                ..sound.clone()
            },
            "cuckoo filter bucket count must be a power of two",
        ),
        (
            CuckooFilterProto {
                bucket_count: 2 * buckets,
                ..sound.clone()
            },
            "cuckoo filter data must be 8 bytes per bucket",
        ),
        (
            CuckooFilterProto {
                data: sound.data[1..].to_vec(),
                ..sound.clone()
            },
            "cuckoo filter data must be 8 bytes per bucket",
        ),
    ];

    assert_eq!(sound.data.len(), buckets as usize * 8);
    for (cuckoo, text) in malformed {
        let request = single(SubscribeRequestFilterAccounts {
            cuckoo_accounts_filter: Some(cuckoo),
            ..Default::default()
        });
        assert_refused(within(Limits::default(), request).unwrap_err(), text);
    }
}

#[test]
fn a_cuckoo_filter_is_refused_above_the_byte_limit_and_whenever_accounts_are_rejected() {
    let bytes = cuckoo_of(&[1]).data.len();
    let sized = |cuckoo_bytes: usize| Limits {
        cuckoo_bytes,
        ..Limits::default()
    };
    let rejecting = Limits {
        rejected_accounts: Rejected::listing(vec![Pubkey::new_from_array([9; 32])]),
        ..Limits::default()
    };
    let rejecting_owners = Limits {
        rejected_owners: Rejected::listing(vec![Pubkey::new_from_array([9; 32])]),
        ..Limits::default()
    };

    assert!(within(sized(bytes), single(with_cuckoo(&[1]))).is_ok());
    assert!(within(rejecting_owners, single(with_cuckoo(&[1]))).is_ok());
    assert_refused(
        within(sized(bytes - 1), single(with_cuckoo(&[1]))).unwrap_err(),
        &format!(
            "cuckoo filter data too large, only {} bytes allowed",
            bytes - 1
        ),
    );
    assert_refused(
        within(rejecting, single(with_cuckoo(&[1]))).unwrap_err(),
        "cuckoo_accounts_filter is not allowed while accounts are rejected",
    );
}

fn first_with_data(updates: &[Update], at_least: usize) -> &Update {
    updates
        .iter()
        .find(|update| update.data().len() >= at_least)
        .expect("the capture has an account with data")
}

fn every_filter_kind(updates: &[Update]) -> Vec<SubscribeRequest> {
    let sample = first_with_data(updates, 8);
    let (pubkey, owner) = (
        sample.header.pubkey.to_string(),
        sample.header.owner.to_string(),
    );
    let lead = sample.data()[..4].to_vec();
    let lamports_bound = sample.header.lamports;
    let few: Vec<String> = updates
        .iter()
        .take(50)
        .map(|update| update.header.pubkey.to_string())
        .collect();
    let listing = |account: Vec<String>, owner: Vec<String>| SubscribeRequestFilterAccounts {
        account,
        owner,
        ..Default::default()
    };
    let signed = |wanted| SubscribeRequestFilterAccounts {
        nonempty_txn_signature: Some(wanted),
        ..Default::default()
    };
    let several = SubscribeRequestFilterAccounts {
        owner: vec![owner.clone()],
        filters: vec![
            SubscribeRequestFilterAccountsFilter {
                filter: Some(memcmp(0, Data::Bytes(lead.clone()))),
            },
            SubscribeRequestFilterAccountsFilter {
                filter: Some(lamports(Cmp::Gt(0))),
            },
        ],
        ..Default::default()
    };
    let size = sample.data().len() as u64;
    let two_memcmps = SubscribeRequestFilterAccounts {
        filters: vec![
            SubscribeRequestFilterAccountsFilter {
                filter: Some(memcmp(0, Data::Bytes(lead[..2].to_vec()))),
            },
            SubscribeRequestFilterAccountsFilter {
                filter: Some(memcmp(2, Data::Bytes(lead[2..].to_vec()))),
            },
        ],
        ..Default::default()
    };
    let memcmp_and_datasize = |wanted: u64| SubscribeRequestFilterAccounts {
        filters: vec![
            SubscribeRequestFilterAccountsFilter {
                filter: Some(memcmp(0, Data::Bytes(lead.clone()))),
            },
            SubscribeRequestFilterAccountsFilter {
                filter: Some(Filter::Datasize(wanted)),
            },
        ],
        ..Default::default()
    };
    let datasize_and_lamports = SubscribeRequestFilterAccounts {
        filters: vec![
            SubscribeRequestFilterAccountsFilter {
                filter: Some(Filter::Datasize(size)),
            },
            SubscribeRequestFilterAccountsFilter {
                filter: Some(lamports(Cmp::Gt(0))),
            },
        ],
        ..Default::default()
    };
    vec![
        single(listing(vec![pubkey.clone()], vec![])),
        single(listing(vec![], vec![owner.clone()])),
        single(listing(vec![pubkey.clone()], vec![owner.clone()])),
        single(listing(few, vec![])),
        single(SubscribeRequestFilterAccounts::default()),
        single(criterion(memcmp(0, Data::Bytes(lead.clone())))),
        single(criterion(memcmp(
            0,
            Data::Base58(bs58::encode(&lead).into_string()),
        ))),
        single(criterion(memcmp(0, Data::Base64(STANDARD.encode(&lead))))),
        single(criterion(Filter::Datasize(sample.data().len() as u64))),
        single(criterion(Filter::TokenAccountState(true))),
        single(criterion(lamports(Cmp::Eq(lamports_bound)))),
        single(criterion(lamports(Cmp::Ne(lamports_bound)))),
        single(criterion(lamports(Cmp::Lt(lamports_bound)))),
        single(criterion(lamports(Cmp::Gt(lamports_bound)))),
        single(signed(true)),
        single(signed(false)),
        single(several.clone()),
        single(two_memcmps),
        single(memcmp_and_datasize(size)),
        single(memcmp_and_datasize(size + 1)),
        single(datasize_and_lamports),
        single(criterion(Filter::Datasize(0))),
        single(criterion(memcmp(0, Data::Bytes(vec![])))),
        single(criterion(memcmp(1 << 20, Data::Bytes(lead.clone())))),
        accounts(vec![
            ("zeta", listing(vec![], vec![owner.clone()])),
            (
                "alpha",
                criterion(Filter::Datasize(sample.data().len() as u64)),
            ),
            ("mid", signed(false)),
            ("beta", several),
        ]),
    ]
}

const NEVER_MATCHING: usize = 3;

#[test]
fn route_and_select_agree() {
    let updates = support::capture_accounts();
    let subscriptions: Vec<_> = every_filter_kind(&updates)
        .into_iter()
        .map(|request| subscribe(request).unwrap().subscription)
        .collect();
    let mut routes = Routes::default();
    for (index, subscription) in subscriptions.iter().enumerate() {
        routes.insert(SessionKey::new(index as u32, 0), subscription);
    }
    let mut matches = Vec::new();
    let mut matching_subscriptions = vec![false; subscriptions.len()];

    for update in &updates {
        matches.clear();
        routes.route(update.event(), &mut matches);
        for (index, subscription) in subscriptions.iter().enumerate() {
            let routed = matches
                .iter()
                .find(|found| found.key.index() == index)
                .map_or(0, |found| found.mask);
            let selected = Routes::select(subscription, update.event());
            assert_eq!(routed, selected, "subscription {index}");
            matching_subscriptions[index] |= selected != 0;
        }
    }

    let matching = matching_subscriptions.iter().filter(|hit| **hit).count();
    assert!(
        matching >= subscriptions.len() - NEVER_MATCHING,
        "{matching_subscriptions:?}"
    );
}

const RANDOM_SUBSCRIPTIONS: usize = 400;
const CAPTURE_RECORDS: usize = 3_000;

#[test]
fn index_and_scan_agree_on_every_filter_kind() {
    let seed = run_seed();
    let updates = support::capture_accounts();
    let world = World::of_capture(&updates);
    let mut rng = Rng::new(seed);
    let subscriptions: Vec<_> = (0..RANDOM_SUBSCRIPTIONS)
        .map(|_| random_subscription(&mut rng, &world))
        .collect();
    let mut routes = Routes::default();
    for (index, subscription) in subscriptions.iter().enumerate() {
        routes.insert(SessionKey::new(index as u32, 0), subscription);
    }
    let mut matches = Vec::new();
    let mut hits = 0;
    for update in updates.iter().take(CAPTURE_RECORDS) {
        matches.clear();
        routes.route(update.event(), &mut matches);
        let scanned: Vec<_> = subscriptions
            .iter()
            .enumerate()
            .map(|(index, subscription)| (index, 0, Routes::select(subscription, update.event())))
            .filter(|(_, _, mask)| *mask != 0)
            .collect();
        hits += scanned.len();
        assert_eq!(sorted(matches.clone()), scanned, "seed {seed}");
    }
    assert!(hits > 0, "seed {seed}");
}

fn slice(offset: u64, length: u64) -> SubscribeRequestAccountsDataSlice {
    SubscribeRequestAccountsDataSlice { offset, length }
}

fn sliced(slices: Vec<SubscribeRequestAccountsDataSlice>) -> SubscribeRequest {
    SubscribeRequest {
        accounts_data_slice: slices,
        ..Default::default()
    }
}

#[test]
fn malformed_requests_carry_the_plugins_status_texts() {
    const PREFIX: &str = "failed to create filter: ";
    let long_name = "n".repeat(129);
    let cases = [
        (
            single(SubscribeRequestFilterAccounts {
                account: vec!["not a key".into()],
                ..Default::default()
            }),
            "Invalid Base58 string".to_string(),
        ),
        (
            single(SubscribeRequestFilterAccounts {
                owner: vec!["1".into()],
                ..Default::default()
            }),
            "String is the wrong size".to_string(),
        ),
        (
            single(SubscribeRequestFilterAccounts {
                filters: (0..5)
                    .map(|_| SubscribeRequestFilterAccountsFilter {
                        filter: Some(lamports(Cmp::Gt(1))),
                    })
                    .collect(),
                ..Default::default()
            }),
            "Too many filters provided; max 4".to_string(),
        ),
        (
            accounts(vec![(
                long_name.as_str(),
                SubscribeRequestFilterAccounts::default(),
            )]),
            "oversized filter name (max allowed size 128), found 129".to_string(),
        ),
        (
            SubscribeRequest {
                commitment: Some(77),
                ..Default::default()
            },
            "failed to create CommitmentLevel from 77".to_string(),
        ),
        (
            sliced(vec![slice(4, 2), slice(0, 1)]),
            format!("{PREFIX}data slices out of order"),
        ),
        (
            sliced(vec![slice(0, 4), slice(3, 1)]),
            format!("{PREFIX}data slices overlapped"),
        ),
        (
            sliced(vec![slice(u64::MAX, 1)]),
            format!("{PREFIX}data slice offset plus length overflows"),
        ),
    ];
    for (request, text) in cases {
        let status = rejected(request.clone());
        assert_eq!(status.code(), Code::InvalidArgument, "{request:?}");
        assert_eq!(status.message(), format!("{PREFIX}{text}"), "{request:?}");
    }
}

#[test]
fn data_slices_are_checked_in_the_order_the_plugin_reports_them() {
    let out_of_order = "data slices out of order";
    let overlapped = "data slices overlapped";
    let cases = [
        (
            vec![slice(0, 100), slice(50, 10), slice(20, 10)],
            out_of_order,
        ),
        (
            vec![slice(0, 10), slice(5, 3), slice(20, 10), slice(15, 1)],
            overlapped,
        ),
        (
            vec![slice(10, 10), slice(0, 5), slice(30, 10)],
            out_of_order,
        ),
    ];
    for (slices, text) in cases {
        let status = rejected(sliced(slices.clone()));
        assert!(status.message().ends_with(text), "{slices:?}");
    }
    assert!(subscribe(sliced(vec![slice(0, 2), slice(2, 2), slice(9, 0)])).is_ok());
}

#[test]
fn an_invalid_request_is_invalid_argument_before_it_is_unimplemented() {
    let both = SubscribeRequest {
        commitment: Some(CommitmentLevel::Finalized as i32),
        accounts_data_slice: vec![slice(4, 2), slice(0, 1)],
        slots: [("s".to_string(), SubscribeRequestFilterSlots::default())].into(),
        ..Default::default()
    };

    assert_eq!(rejected(both).code(), Code::InvalidArgument);
}
