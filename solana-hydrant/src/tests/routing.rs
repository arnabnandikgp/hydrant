use super::{
    random::{Rng, World, random_filter, random_subscription, random_update, run_seed, sorted},
    support::{self, Update, header_for, key},
};

use {
    crate::{
        account::AccountMeta,
        account_event::AccountHeader,
        filter::{
            AccountFilter, DataSlice, Memcmp,
            hasher::{Keyed, Seed},
            probe,
        },
        routes::{MAX_MEMCMP_GROUPS, Routes},
        subscription::Subscription,
        wire,
    },
    bytes::Bytes,
    grpc_hydrant::{
        frames::{Frames, Framing, Head},
        protocol::Selects,
    },
    hydrant::{
        journal::{Cause, JournalConfig, Lost, Opened, SweepStats, Writer, open},
        shard::{
            Close, ENTRY_QUEUE_BOUND, Match, Opener, Pulled, Reason, Router, SessionHandle,
            SessionKey, Shard,
        },
    },
    prost::Message,
    solana_pubkey::Pubkey,
    std::{
        collections::HashSet,
        future::Future,
        hash::BuildHasher,
        pin::Pin,
        sync::Arc,
        task::{Context, Poll, Waker},
    },
    yellowstone_grpc_proto::{
        cuckoo::CuckooFilter,
        geyser::{SubscribeUpdate, subscribe_update::UpdateOneof},
    },
};

struct Rig {
    writer: Writer<AccountMeta>,
    shard: Shard<Routes>,
    opener: Opener<Routes>,
}

fn rig_with(config: JournalConfig, queue_bound: usize) -> Rig {
    let Opened {
        writer, mut ports, ..
    } = open::<AccountMeta>(config).unwrap();
    let (shard, opener) = Shard::with_queue_bound(ports.remove(0), Routes::default(), queue_bound);
    Rig {
        writer,
        shard,
        opener,
    }
}

fn rig() -> Rig {
    rig_with(JournalConfig::default(), ENTRY_QUEUE_BOUND)
}

fn publish(writer: &mut Writer<AccountMeta>) {
    writer.end_sweep(SweepStats::default());
}

fn append(writer: &mut Writer<AccountMeta>, slot: u64, pubkey: u8, owner: u8) {
    Update::new(header_for(slot, pubkey, owner), vec![pubkey; 4]).append(writer);
    publish(writer);
}

fn append_segment_sized(writer: &mut Writer<AccountMeta>, slot: u64) {
    Update::new(header_for(slot, 1, 7), vec![0; support::EVICTING_PAYLOAD]).append(writer);
    publish(writer);
}

fn owned_by(name: &str, owners: &[u8]) -> Subscription {
    let mut filter = AccountFilter::unconstrained(wire::filter_name(name));
    filter.owners = owners.iter().map(|byte| key(*byte)).collect();
    Subscription::new(vec![Arc::new(filter)], DataSlice::whole())
}

fn run(shard: &mut Shard<Routes>) {
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(
        Pin::new(shard).poll(&mut cx),
        Poll::Pending | Poll::Ready(_)
    ));
}

fn pull_all(session: &mut SessionHandle<Routes>) -> (Vec<(u64, Vec<String>)>, Pulled) {
    let mut frames = Frames::default();
    let mut chunks = Vec::new();
    let pulled = loop {
        let pulled = session.pull(
            &mut Context::from_waker(Waker::noop()),
            &mut support::Framed(&mut frames),
        );
        chunks.extend(frames.take());
        match pulled {
            Pulled::Full => {}
            other => break other,
        }
    };
    let delivered = support::decoded(chunks)
        .into_iter()
        .map(|update| {
            let Some(UpdateOneof::Account(account)) = update.update_oneof else {
                panic!("an account update was expected");
            };
            (account.slot, update.filters)
        })
        .collect();
    (delivered, pulled)
}

fn slots(session: &mut SessionHandle<Routes>) -> Vec<u64> {
    pull_all(session)
        .0
        .into_iter()
        .map(|(slot, _)| slot)
        .collect()
}

fn closed(pulled: Pulled) -> Close {
    match pulled {
        Pulled::Closed(close) => close,
        other => panic!("expected a close, got {other:?}"),
    }
}

#[test]
fn each_session_receives_only_what_its_filters_match_tagged_with_their_names() {
    let mut rig = rig();
    let mut mine = rig.opener.open(owned_by("mine", &[7]), None).unwrap();
    let mut theirs = rig.opener.open(owned_by("theirs", &[8, 9]), None).unwrap();
    let mut everything = rig.opener.open(Subscription::everything(), None).unwrap();

    append(&mut rig.writer, 1, 1, 7);
    append(&mut rig.writer, 2, 2, 8);
    append(&mut rig.writer, 3, 3, 5);
    run(&mut rig.shard);

    assert_eq!(pull_all(&mut mine).0, [(1, vec!["mine".into()])]);
    assert_eq!(pull_all(&mut theirs).0, [(2, vec!["theirs".into()])]);
    assert_eq!(slots(&mut everything), [1, 2, 3]);
}

#[test]
fn replacing_a_subscription_takes_effect_for_later_records_only() {
    let mut rig = rig();
    let mut session = rig.opener.open(owned_by("old", &[7]), None).unwrap();
    append(&mut rig.writer, 1, 1, 7);
    append(&mut rig.writer, 2, 1, 8);
    run(&mut rig.shard);

    session.replace(owned_by("new", &[8]), None).unwrap();
    append(&mut rig.writer, 3, 1, 7);
    append(&mut rig.writer, 4, 1, 8);
    run(&mut rig.shard);

    assert_eq!(
        pull_all(&mut session).0,
        [(1, vec!["old".into()]), (4, vec!["new".into()])]
    );
}

#[test]
fn replacing_a_subscription_during_a_replay_leaves_the_records_before_it_to_the_older_filters() {
    let mut rig = rig();
    for slot in 1..=5 {
        append(&mut rig.writer, slot, 1, 7 + (slot % 2 == 0) as u8);
    }
    run(&mut rig.shard);
    let mut session = rig.opener.open(owned_by("old", &[7]), Some(2)).unwrap();

    session.replace(owned_by("newer", &[7, 8]), None).unwrap();
    session.replace(owned_by("new", &[8]), None).unwrap();
    append(&mut rig.writer, 6, 1, 8);
    append(&mut rig.writer, 7, 1, 7);
    run(&mut rig.shard);

    assert_eq!(
        pull_all(&mut session).0,
        [
            (3, vec!["old".into()]),
            (5, vec!["old".into()]),
            (6, vec!["new".into()])
        ]
    );
}

#[test]
fn a_closed_sessions_key_never_reaches_the_session_that_reuses_its_slot() {
    let mut rig = rig();
    let first = rig.opener.open(Subscription::everything(), None).unwrap();
    let stale = first.key();
    drop(first);

    let mut second = rig.opener.open(Subscription::everything(), None).unwrap();
    append(&mut rig.writer, 1, 1, 1);
    run(&mut rig.shard);

    assert_eq!(
        (second.key().index(), second.key().generation()),
        (stale.index(), stale.generation() + 1)
    );
    assert_eq!(
        pull_all(&mut second),
        (vec![(1, Vec::<String>::new())], Pulled::Idle)
    );
}

#[test]
fn routing_with_a_stale_key_is_ignored() {
    let subscription = owned_by("mine", &[7]);
    let mut routes = Routes::default();
    let (stale, current) = (SessionKey::new(0, 0), SessionKey::new(0, 1));
    routes.insert(current, &subscription);
    routes.remove(stale, &subscription);

    let update = Update::new(header_for(1, 1, 7), vec![]);
    let mut matches = Vec::new();
    routes.route(update.event(), &mut matches);

    assert_eq!(
        matches,
        [Match {
            key: current,
            mask: 1
        }]
    );
}

#[test]
fn from_slot_replays_the_journal_from_that_slot_and_then_continues_live_without_gaps_or_repeats() {
    let mut rig = rig();
    for slot in 1..=6 {
        append(&mut rig.writer, slot, 1, 7);
    }
    run(&mut rig.shard);

    let mut session = rig.opener.open(owned_by("late", &[7]), Some(4)).unwrap();
    append(&mut rig.writer, 7, 1, 7);
    append(&mut rig.writer, 8, 1, 9);
    run(&mut rig.shard);

    assert_eq!(slots(&mut session), [4, 5, 6, 7]);
}

#[test]
fn a_from_slot_session_that_went_live_is_not_sent_an_update_below_its_slot() {
    let mut rig = rig();
    for slot in 1..=6 {
        append(&mut rig.writer, slot, 1, 7);
    }
    run(&mut rig.shard);
    let late = owned_by("late", &[7]).since(4);
    let mut session = rig.opener.open(late, Some(4)).unwrap();
    assert_eq!(slots(&mut session), [4, 5, 6]);

    append(&mut rig.writer, 3, 1, 7);
    append(&mut rig.writer, 7, 1, 7);
    run(&mut rig.shard);

    assert_eq!(slots(&mut session), [7]);
}

#[test]
fn from_slot_older_than_the_journal_retains_is_refused_with_the_first_complete_slot() {
    let mut rig = rig_with(
        JournalConfig::default()
            .with_budget(support::EVICTING_BUDGET)
            .with_ports(1),
        ENTRY_QUEUE_BOUND,
    );
    for slot in 1..=support::EVICTING_UPDATES {
        append_segment_sized(&mut rig.writer, slot);
    }
    run(&mut rig.shard);

    let refused = rig.opener.open(Subscription::everything(), Some(2)).err();

    let Some(Close {
        reason: Reason::Incomplete,
        resume: Some(first_complete),
        ..
    }) = refused
    else {
        panic!("the open should be refused as incomplete, got {refused:?}");
    };
    assert!(first_complete > 2 && first_complete <= support::EVICTING_UPDATES);
}

#[test]
fn from_slot_after_the_startup_slot_replays_everything_when_nothing_was_evicted() {
    let mut rig = rig();
    for slot in 4..=7 {
        append(&mut rig.writer, slot, 1, 7);
    }
    run(&mut rig.shard);

    let mut session = rig
        .opener
        .open(Subscription::everything(), Some(5))
        .unwrap();

    assert_eq!(slots(&mut session), [5, 6, 7]);
}

#[test]
fn a_gap_inside_the_replayed_range_closes_the_session_with_a_resume_slot_that_succeeds() {
    let mut rig = rig();
    append(&mut rig.writer, 1, 1, 7);
    append(&mut rig.writer, 2, 1, 7);
    let mut watching = rig.opener.open(Subscription::everything(), None).unwrap();
    rig.writer.gap(Cause::Reconnected, Lost::Unknown);
    append(&mut rig.writer, 3, 1, 7);
    run(&mut rig.shard);

    let (delivered, pulled) = pull_all(&mut watching);
    let close = closed(pulled);

    assert_eq!(delivered.len(), 2);
    assert_eq!(close.reason, Reason::Gap(Cause::Reconnected));
    let resume = close.resume.unwrap();
    append(&mut rig.writer, 4, 1, 7);
    run(&mut rig.shard);
    let mut retry = rig
        .opener
        .open(Subscription::everything(), Some(resume))
        .unwrap();
    assert_eq!(slots(&mut retry), [3, 4]);
}

fn sorted_subscription(names: &[&str]) -> Subscription {
    let filters = names
        .iter()
        .map(|name| Arc::new(AccountFilter::unconstrained(wire::filter_name(name))))
        .collect();
    Subscription::new(filters, DataSlice::whole())
}

#[test]
fn filter_names_follow_alphabetical_order_live_and_in_replay() {
    let mut rig = rig_with(JournalConfig::default(), 1);
    let names = ["zebra", "apple", "mango", "kiwi"];
    let mut live = rig.opener.open(sorted_subscription(&names), None).unwrap();
    for slot in 1..=4 {
        append(&mut rig.writer, slot, 1, 7);
    }
    run(&mut rig.shard);
    let mut replayed = rig
        .opener
        .open(sorted_subscription(&names), Some(2))
        .unwrap();

    let alphabetical: Vec<String> = ["apple", "kiwi", "mango", "zebra"].map(String::from).into();
    for session in [&mut live, &mut replayed] {
        let (delivered, _) = pull_all(session);
        assert!(delivered.len() >= 3);
        assert!(
            delivered
                .iter()
                .all(|(_, filters)| *filters == alphabetical)
        );
    }
}

#[test]
fn a_later_request_with_from_slot_replays_from_that_slot() {
    let mut rig = rig();
    let mut session = rig.opener.open(Subscription::everything(), None).unwrap();
    for slot in 1..=6 {
        append(&mut rig.writer, slot, 1, 7);
    }
    run(&mut rig.shard);
    assert_eq!(slots(&mut session), [1, 2, 3, 4, 5, 6]);

    session
        .replace(Subscription::everything(), Some(4))
        .unwrap();

    assert_eq!(slots(&mut session), [4, 5, 6]);
}

#[test]
fn a_session_whose_queue_fills_becomes_replaying_and_still_receives_every_matching_slot_once() {
    let mut rig = rig_with(JournalConfig::default(), 4);
    let mut session = rig.opener.open(owned_by("mine", &[7]), None).unwrap();
    let mut expected = Vec::new();
    for slot in 1..=2_000u64 {
        let owner = if slot % 3 == 0 { 7 } else { 8 };
        append(&mut rig.writer, slot, 1, owner);
        if owner == 7 {
            expected.push(slot);
        }
        if slot % 100 == 0 {
            run(&mut rig.shard);
        }
    }
    run(&mut rig.shard);

    assert_eq!(slots(&mut session), expected);
}

fn account(pubkey: Pubkey, owner: Pubkey, data: &[u8]) -> Update {
    let header = AccountHeader {
        pubkey,
        owner,
        ..support::header_for(1, 0, 0)
    };
    Update::new(header, data)
}

fn only_filter(configure: impl FnOnce(&mut AccountFilter)) -> Subscription {
    let mut filter = AccountFilter::unconstrained(wire::filter_name("f"));
    configure(&mut filter);
    Subscription::new(vec![Arc::new(filter)], DataSlice::whole())
}

fn routed(routes: &mut Routes, update: &Update) -> Vec<Match> {
    let mut matches = Vec::new();
    routes.route(update.event(), &mut matches);
    matches
}

fn memcmp_at(offset: usize, bytes: &[u8]) -> Memcmp {
    Memcmp {
        offset,
        bytes: bytes.to_vec(),
    }
}

#[test]
fn a_memcmp_only_filter_is_found_through_its_group() {
    let mut routes = Routes::default();
    let wanted = only_filter(|f| f.criteria.memcmp.push(memcmp_at(3, &[9, 9])));
    let sibling = only_filter(|f| f.criteria.memcmp.push(memcmp_at(3, &[7, 7])));
    let other_group = only_filter(|f| f.criteria.memcmp.push(memcmp_at(0, &[1])));
    for (index, subscription) in [&wanted, &sibling, &other_group].into_iter().enumerate() {
        routes.insert(SessionKey::new(index as u32, 0), subscription);
    }
    assert_eq!((routes.scanning(), routes.memcmp_routes()), (0, 3));

    let hit = account(key(1), key(2), &[0, 0, 0, 9, 9, 0]);
    assert_eq!(sorted(routed(&mut routes, &hit)), vec![(0, 0, 1)]);
    let both = account(key(1), key(2), &[1, 0, 0, 7, 7]);
    assert_eq!(
        sorted(routed(&mut routes, &both)),
        vec![(1, 0, 1), (2, 0, 1)]
    );
    let short = account(key(1), key(2), &[1, 0, 0, 9]);
    assert_eq!(sorted(routed(&mut routes, &short)), vec![(2, 0, 1)]);
    assert!(routed(&mut routes, &account(key(1), key(2), &[])).is_empty());

    routes.remove(SessionKey::new(0, 0), &wanted);
    assert!(routed(&mut routes, &hit).is_empty());
    assert_eq!(routes.memcmp_routes(), 2);
}

#[test]
fn memcmp_filters_past_the_bound_of_indexed_groups_are_scanned_and_still_match_exactly() {
    const SESSIONS: usize = MAX_MEMCMP_GROUPS + 8;
    let mut routes = Routes::default();
    let subscriptions: Vec<Subscription> = (0..SESSIONS)
        .map(|offset| only_filter(|f| f.criteria.memcmp.push(memcmp_at(offset, &[9]))))
        .collect();
    for (index, subscription) in subscriptions.iter().enumerate() {
        routes.insert(SessionKey::new(index as u32, 0), subscription);
    }
    assert_eq!(routes.memcmp_groups(), MAX_MEMCMP_GROUPS);
    assert_eq!((routes.scanning(), routes.memcmp_routes()), (0, SESSIONS));

    let mut data = vec![0; SESSIONS];
    data[SESSIONS - 1] = 9;
    let last = (SESSIONS - 1, 0, 1);
    assert_eq!(
        sorted(routed(&mut routes, &account(key(1), key(2), &data))),
        [last]
    );
    data[0] = 9;
    assert_eq!(
        sorted(routed(&mut routes, &account(key(1), key(2), &data))),
        [(0, 0, 1), last]
    );

    routes.remove(SessionKey::new(0, 0), &subscriptions[0]);
    let late = only_filter(|f| f.criteria.memcmp.push(memcmp_at(SESSIONS - 1, &[9])));
    routes.insert(SessionKey::new(0, 0), &late);
    assert_eq!(
        sorted(routed(&mut routes, &account(key(1), key(2), &data))),
        [(0, 0, 1), last]
    );
    routes.remove(SessionKey::new(0, 0), &late);
    for (index, subscription) in subscriptions.iter().enumerate().skip(1) {
        routes.remove(SessionKey::new(index as u32, 0), subscription);
    }
    assert_eq!((routes.memcmp_groups(), routes.memcmp_routes()), (0, 0));
    assert!(routed(&mut routes, &account(key(1), key(2), &data)).is_empty());
}

fn first_matched(routes: &mut Routes, update: &Update) -> usize {
    routed(routes, update)[0].key.index()
}

#[test]
fn each_session_in_turn_is_matched_first_whichever_way_its_filter_is_found() {
    const SESSIONS: usize = 5;
    let ways: [fn(&mut AccountFilter); 5] = [
        |_| {},
        |f| f.pubkeys = [key(1)].into_iter().collect(),
        |f| f.owners = [key(2)].into_iter().collect(),
        |f| f.criteria.memcmp.push(memcmp_at(0, &[4])),
        |f| f.criteria.datasize = Some(3),
    ];
    let update = account(key(1), key(2), &[4, 5, 6]);
    for way in ways {
        let mut routes = Routes::default();
        let subscription = only_filter(way);
        for index in 0..SESSIONS {
            routes.insert(SessionKey::new(index as u32, 0), &subscription);
        }

        let firsts: Vec<usize> = (0..2 * SESSIONS)
            .map(|_| first_matched(&mut routes, &update))
            .collect();

        let turns: Vec<usize> = (0..2 * SESSIONS).map(|turn| turn % SESSIONS).collect();
        assert_eq!(firsts, turns);
        assert_eq!(routed(&mut routes, &update).len(), SESSIONS);
    }
}

#[test]
fn the_sessions_after_the_first_follow_in_the_order_they_were_inserted_and_wrap_to_the_start() {
    const SESSIONS: usize = 5;
    let mut routes = Routes::default();
    let subscription = only_filter(|f| f.owners = [key(2)].into_iter().collect());
    for index in 0..SESSIONS {
        routes.insert(SessionKey::new(index as u32, 0), &subscription);
    }
    let update = account(key(1), key(2), &[4, 5, 6]);

    for turn in 0..2 * SESSIONS {
        let order: Vec<usize> = routed(&mut routes, &update)
            .iter()
            .map(|matched| matched.key.index())
            .collect();

        let turned: Vec<usize> = (turn..turn + SESSIONS).map(|at| at % SESSIONS).collect();
        assert_eq!(order, turned);
    }
}

fn cuckoo_holding(key_byte: u8) -> Box<CuckooFilter<[u8; 32]>> {
    let mut cuckoo = CuckooFilter::<[u8; 32]>::with_capacity(16).unwrap();
    cuckoo.insert(&key(key_byte).to_bytes()).unwrap();
    Box::new(cuckoo)
}

#[test]
fn a_cuckoo_filter_is_scanned_and_still_honours_its_owner_and_account_lists() {
    let mut routes = Routes::default();
    let owned = only_filter(|f| {
        f.cuckoo = Some(cuckoo_holding(1));
        f.owners = [key(2)].into_iter().collect();
    });
    let unowned = only_filter(|f| f.cuckoo = Some(cuckoo_holding(1)));
    let listed = only_filter(|f| {
        f.cuckoo = Some(cuckoo_holding(1));
        f.pubkeys = [key(5)].into_iter().collect();
    });
    for (index, subscription) in [&owned, &unowned, &listed].into_iter().enumerate() {
        routes.insert(SessionKey::new(index as u32, 0), subscription);
    }
    assert_eq!(routes.scanning(), 3);

    let held = account(key(1), key(2), &[]);
    assert_eq!(
        sorted(routed(&mut routes, &held)),
        vec![(0, 0, 1), (1, 0, 1), (2, 0, 1)]
    );
    let held_elsewhere = account(key(1), key(8), &[]);
    assert_eq!(
        sorted(routed(&mut routes, &held_elsewhere)),
        vec![(1, 0, 1), (2, 0, 1)]
    );
    let listed_key = account(key(5), key(8), &[]);
    assert_eq!(sorted(routed(&mut routes, &listed_key)), vec![(2, 0, 1)]);
    assert!(routed(&mut routes, &account(key(6), key(2), &[])).is_empty());

    for (index, subscription) in [&owned, &unowned, &listed].into_iter().enumerate() {
        routes.remove(SessionKey::new(index as u32, 0), subscription);
    }
    assert_eq!(routes.scanning(), 0);
}

fn evaluations_when_routing(subscription: &Subscription, update: &Update) -> (usize, usize) {
    let mut routes = Routes::default();
    routes.insert(SessionKey::new(0, 0), subscription);
    probe::take();
    let found = routed(&mut routes, update).len();
    (probe::take(), found)
}

#[test]
fn proved_predicates_are_not_reevaluated() {
    let update = account(key(1), key(2), &[5, 6, 7, 8]);
    let by_pubkey = only_filter(|f| {
        f.pubkeys.insert(key(1));
    });
    let by_owner = only_filter(|f| {
        f.owners.insert(key(2));
    });
    let by_memcmp = only_filter(|f| f.criteria.memcmp.push(memcmp_at(1, &[6, 7])));
    let by_datasize = only_filter(|f| f.criteria.datasize = Some(4));
    let datasize_after_memcmp = only_filter(|f| {
        f.criteria.memcmp.push(memcmp_at(0, &[5]));
        f.criteria.datasize = Some(4);
    });
    let second_memcmp = only_filter(|f| {
        f.criteria.memcmp.push(memcmp_at(0, &[5]));
        f.criteria.memcmp.push(memcmp_at(3, &[8]));
    });
    let pubkey_then_owner = only_filter(|f| {
        f.pubkeys.insert(key(1));
        f.owners.insert(key(2));
    });
    let cases = [
        (&by_pubkey, 0),
        (&by_owner, 0),
        (&by_memcmp, 0),
        (&by_datasize, 0),
        (&datasize_after_memcmp, 1),
        (&second_memcmp, 1),
        (&pubkey_then_owner, 1),
    ];
    for (index, (subscription, expected)) in cases.into_iter().enumerate() {
        assert_eq!(
            evaluations_when_routing(subscription, &update),
            (expected, 1),
            "case {index}"
        );
        probe::take();
        assert_ne!(Routes::select(subscription, update.event()), 0);
        assert!(probe::take() > expected, "case {index}");
    }
}

fn colliding_pubkey(low: u64) -> Pubkey {
    let mut bytes = [0; 32];
    bytes[..8].copy_from_slice(&low.to_le_bytes());
    bytes[16..24].copy_from_slice(&(low ^ 0x5555).to_le_bytes());
    Pubkey::new_from_array(bytes)
}

fn distinct_hashes(keyed: Keyed, keys: &[Pubkey]) -> usize {
    keys.iter()
        .map(|pubkey| keyed.hash_one(pubkey))
        .collect::<HashSet<_>>()
        .len()
}

#[test]
fn colliding_pubkeys_without_the_seed_do_not_collide_with_it() {
    let keys: Vec<_> = (1..=4096).map(colliding_pubkey).collect();
    assert_eq!(distinct_hashes(Keyed::with_seed(Seed::ZERO), &keys), 1);
    assert_eq!(distinct_hashes(Keyed::default(), &keys), keys.len());
}

const OPERATIONS: usize = 600;
const SEEDS: u64 = 12;
const SESSION_SLOTS: usize = 24;
const SMALL_ALPHABET: u8 = 3;
const DATA_LENGTHS: [usize; 6] = [0, 3, 8, 41, 165, 170];

struct Naive {
    sessions: Vec<(SessionKey, Subscription)>,
}

impl Naive {
    fn route(&self, update: &Update) -> Vec<Match> {
        self.sessions
            .iter()
            .map(|(key, subscription)| Match {
                key: *key,
                mask: Routes::select(subscription, update.event()),
            })
            .filter(|found| found.mask != 0)
            .collect()
    }
}

fn small_world(colliding: bool) -> World {
    let key_of = |n: u64| match colliding {
        true => colliding_pubkey(n),
        false => Pubkey::new_from_array([n as u8; 32]),
    };
    let data = |length: usize, fill: u8| {
        (0..length)
            .map(|n| (n as u8 + fill) % SMALL_ALPHABET)
            .collect()
    };
    World {
        pubkeys: (1..=6).map(key_of).collect(),
        owners: (100..=103).map(key_of).collect(),
        datas: DATA_LENGTHS
            .into_iter()
            .flat_map(|length| (0..SMALL_ALPHABET).map(move |fill| (length, fill)))
            .map(|(length, fill)| data(length, fill))
            .collect(),
        lamports: vec![0, 1, 5],
    }
}

fn run_against_naive(mut routes: Routes, world: &World, seed: u64) -> usize {
    let mut agreed = 0;
    let mut rng = Rng::new(seed);
    let mut naive = Naive {
        sessions: Vec::new(),
    };
    let mut generations = [0_u32; SESSION_SLOTS];
    for _ in 0..OPERATIONS {
        let slot = rng.below(SESSION_SLOTS);
        let live = naive
            .sessions
            .iter()
            .position(|(key, _)| key.index() == slot);
        match (live, rng.below(4)) {
            (Some(at), 0) => {
                let (key, subscription) = naive.sessions.swap_remove(at);
                routes.remove(key, &subscription);
            }
            (None, 0..=1) => {
                generations[slot] += 1;
                let key = SessionKey::new(slot as u32, generations[slot]);
                let subscription = random_subscription(&mut rng, world);
                routes.insert(key, &subscription);
                naive.sessions.push((key, subscription));
            }
            _ => {
                let update = random_update(&mut rng, world);
                let found = sorted(routed(&mut routes, &update));
                assert_eq!(found, sorted(naive.route(&update)), "seed {seed}");
                agreed += found.len();
            }
        }
    }
    agreed
}

#[test]
fn the_indexed_router_equals_evaluating_every_filter_for_every_session() {
    let run = run_seed();
    for colliding in [false, true] {
        let world = small_world(colliding);
        let mut agreed = 0;
        for seed in 0..SEEDS {
            let weak = Routes::keyed(Keyed::with_seed(Seed::ZERO));
            agreed += run_against_naive(weak, &world, run ^ seed);
            agreed += run_against_naive(Routes::default(), &world, run ^ seed);
        }
        assert!(agreed > 0, "run {run}");
    }
}

const WIDE_SIZES: [usize; 3] = [65, 200, 1_000];
const WIDE_UPDATES: usize = 400;
const WIDE_CUCKOO_EVERY: usize = 9;
const PHASE_SIZES: [usize; 3] = [10, 100, 10];
const PHASE_UPDATES: u64 = 60;
const REPLAYED_UPDATES: u64 = 80;
const REPLAY_FROM: u64 = 30;
const LIVE_UPDATES: u64 = 40;

fn wide_subscription(rng: &mut Rng, world: &World, count: usize, slice: DataSlice) -> Subscription {
    let filters = (0..count)
        .map(|name| {
            let mut filter = random_filter(rng, world, name);
            if name % WIDE_CUCKOO_EVERY == 0 {
                filter.cuckoo = Some(cuckoo_holding(1 + rng.below(world.pubkeys.len()) as u8));
            }
            Arc::new(filter)
        })
        .collect();
    Subscription::new(filters, slice)
}

fn label(name: &Bytes) -> String {
    String::from_utf8(wire::filter_label(name).to_vec()).unwrap()
}

fn evaluated_names(subscription: &Subscription, update: &Update) -> Vec<String> {
    subscription
        .filters()
        .iter()
        .filter(|filter| filter.matches(&update.event()))
        .map(|filter| label(&filter.name))
        .collect()
}

fn delivered_names(subscription: &Subscription, mask: u64, update: &Update) -> Vec<String> {
    let event = update.event();
    let mut names = Vec::new();
    subscription.names(mask, &event).put(&mut names);
    SubscribeUpdate::decode(&names[..]).unwrap().filters
}

fn at_slot(rng: &mut Rng, world: &World, slot: u64) -> Update {
    let update = random_update(rng, world);
    Update::new(
        AccountHeader {
            slot,
            ..update.header
        },
        update.data(),
    )
}

fn appended(rig: &mut Rig, update: &Update) {
    update.append(&mut rig.writer);
    publish(&mut rig.writer);
}

#[test]
fn a_session_with_more_filters_than_mask_bits_is_named_exactly_the_filters_that_match() {
    let seed = run_seed();
    let world = small_world(false);
    for count in WIDE_SIZES {
        let mut rng = Rng::new(seed ^ count as u64);
        let wide = wide_subscription(&mut rng, &world, count, DataSlice::whole());
        let mut routes = Routes::default();
        routes.insert(SessionKey::new(0, 0), &wide);
        assert!(routes.scanning() > 0 && routes.memcmp_routes() > 0);
        let mut named = 0;
        for _ in 0..WIDE_UPDATES {
            let update = random_update(&mut rng, &world);
            let expected = evaluated_names(&wide, &update);
            let mask = routed(&mut routes, &update)
                .first()
                .map_or(0, |found| found.mask);
            assert_eq!(mask, Routes::select(&wide, update.event()), "seed {seed}");
            assert_eq!(
                delivered_names(&wide, mask, &update),
                expected,
                "seed {seed}"
            );
            named += expected.len();
        }
        assert!(named > 0, "seed {seed}");
        routes.remove(SessionKey::new(0, 0), &wide);
        assert_eq!((routes.scanning(), routes.memcmp_routes()), (0, 0));
    }
}

#[test]
fn replacing_ten_filters_with_a_hundred_and_back_names_each_record_by_the_filters_it_was_routed_with()
 {
    let seed = run_seed();
    let mut rng = Rng::new(seed);
    let world = small_world(false);
    let mut rig = rig();
    let phases =
        PHASE_SIZES.map(|count| wide_subscription(&mut rng, &world, count, DataSlice::whole()));
    let mut session = rig.opener.open(phases[0].clone(), None).unwrap();
    let mut expected = Vec::new();
    let mut slot = 0;
    for (phase, subscription) in phases.iter().enumerate() {
        if phase > 0 {
            session.replace(subscription.clone(), None).unwrap();
        }
        for _ in 0..PHASE_UPDATES {
            slot += 1;
            let update = at_slot(&mut rng, &world, slot);
            appended(&mut rig, &update);
            let names = evaluated_names(subscription, &update);
            if !names.is_empty() {
                expected.push((slot, names));
            }
        }
        run(&mut rig.shard);
    }

    assert!(expected.len() > PHASE_SIZES.len(), "seed {seed}");
    assert_eq!(pull_all(&mut session).0, expected, "seed {seed}");
}

#[test]
fn a_wide_session_with_a_data_slice_replays_from_slot_and_continues_live_with_exact_names() {
    let seed = run_seed();
    let world = small_world(false);
    for count in WIDE_SIZES {
        let mut rng = Rng::new(seed ^ count as u64);
        let slice = DataSlice::from_ranges(vec![0..2, 4..6]);
        let wide = wide_subscription(&mut rng, &world, count, slice);
        let mut rig = rig();
        let mut expected = Vec::new();
        let mut record = |rig: &mut Rig, rng: &mut Rng, slot: u64| {
            let update = at_slot(rng, &world, slot);
            appended(rig, &update);
            let names = evaluated_names(&wide, &update);
            if slot >= REPLAY_FROM && !names.is_empty() {
                expected.push((slot, names));
            }
        };
        (1..=REPLAYED_UPDATES).for_each(|slot| record(&mut rig, &mut rng, slot));
        run(&mut rig.shard);
        let mut session = rig.opener.open(wide.clone(), Some(REPLAY_FROM)).unwrap();
        let live = REPLAYED_UPDATES + 1..=REPLAYED_UPDATES + LIVE_UPDATES;
        live.for_each(|slot| record(&mut rig, &mut rng, slot));
        run(&mut rig.shard);

        assert!(!expected.is_empty(), "seed {seed}");
        assert_eq!(pull_all(&mut session).0, expected, "seed {seed}");
    }
}
