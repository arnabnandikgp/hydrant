mod memcmp;

#[cfg(test)]
pub use memcmp::MAX_MEMCMP_GROUPS;

use {
    crate::{
        account::AccountMeta,
        filter::{
            AccountFilter, Index, Via,
            hasher::{KeyMap, Keyed},
        },
        subscription::Subscription,
    },
    hydrant::{
        journal::EventRef,
        shard::{Match, Router, SessionKey},
    },
    memcmp::MemcmpIndex,
    solana_pubkey::Pubkey,
    std::{borrow::Borrow, hash::Hash, mem, sync::Arc},
};

struct Route {
    key: SessionKey,
    bit: u64,
    filter: Arc<AccountFilter>,
}

#[derive(Default)]
struct Tally {
    masks: Vec<u64>,
    touched: Vec<SessionKey>,
}

impl Tally {
    fn reserve(&mut self, key: SessionKey) {
        if self.masks.len() <= key.index() {
            self.masks.resize(key.index() + 1, 0);
        }
    }

    /// Offers the record to the routes of one list, starting `turn` entries in. A list of one route or none has no order to turn and is offered as it is.
    #[inline]
    fn offer(
        &mut self,
        routes: &[Route],
        event: &EventRef<'_, AccountMeta>,
        via: Via,
        turn: usize,
    ) {
        match routes {
            [] => {}
            [only] => self.admit(only, event, via),
            _ => self.offer_from(turn % routes.len(), routes, event, via),
        }
    }

    /// One pass of as many steps as there are routes, whatever `first` is, with the index wrapped without a branch: the steps are then predicted as well as those of a list that is not turned, which two passes that end at a different entry for every record are not.
    #[inline(never)]
    fn offer_from(
        &mut self,
        first: usize,
        routes: &[Route],
        event: &EventRef<'_, AccountMeta>,
        via: Via,
    ) {
        let len = routes.len();
        for step in 0..len {
            let at = match first + step {
                at if at >= len => at - len,
                at => at,
            };
            self.admit(&routes[at], event, via);
        }
    }

    #[inline]
    fn admit(&mut self, route: &Route, event: &EventRef<'_, AccountMeta>, via: Via) {
        if !route.filter.matches_via(event, via) {
            return;
        }
        let mask = &mut self.masks[route.key.index()];
        if *mask == 0 {
            self.touched.push(route.key);
        }
        *mask |= route.bit;
    }

    fn drain_into(&mut self, matches: &mut Vec<Match>) {
        matches.extend(self.touched.drain(..).map(|key| Match {
            key,
            mask: mem::take(&mut self.masks[key.index()]),
        }));
    }
}

/// The router of one shard: it indexes the filters of every session by pubkey, owner, memcmp window and data size, and keeps the rest on a scan list, so a record is offered only to the sessions that can match it. Public only for the workspace's benches.
pub struct Routes {
    by_pubkey: KeyMap<Pubkey, Vec<Route>>,
    by_owner: KeyMap<Pubkey, Vec<Route>>,
    by_datasize: KeyMap<u32, Vec<Route>>,
    memcmp: MemcmpIndex,
    scanning: Vec<Route>,
    tally: Tally,
    turn: usize,
}

impl Default for Routes {
    fn default() -> Self {
        Self::keyed(Keyed::default())
    }
}

impl Routes {
    /// Empty routes whose maps hash with `keyed`.
    pub fn keyed(keyed: Keyed) -> Self {
        Self {
            by_pubkey: KeyMap::with_hasher(keyed),
            by_owner: KeyMap::with_hasher(keyed),
            by_datasize: KeyMap::with_hasher(keyed),
            memcmp: MemcmpIndex::new(keyed),
            scanning: Vec::new(),
            tally: Tally::default(),
            turn: 0,
        }
    }

    fn accumulate(&mut self, event: &EventRef<'_, AccountMeta>) {
        let meta = event.meta;
        let tally = &mut self.tally;
        let turn = self.turn;
        self.turn = turn.wrapping_add(1);
        if let Some(routes) = self.by_pubkey.get(&meta.pubkey) {
            tally.offer(routes, event, Via::Pubkey, turn);
        }
        if let Some(routes) = self.by_owner.get(&meta.owner) {
            tally.offer(routes, event, Via::Owner, turn);
        }
        let data = meta.data(event.payload.bytes());
        for (group, routes) in self.memcmp.candidates(data) {
            tally.offer(routes, event, Via::Memcmp(group), turn);
        }
        if let Some(routes) = u32::try_from(data.len())
            .ok()
            .and_then(|len| self.by_datasize.get(&len))
        {
            tally.offer(routes, event, Via::Datasize, turn);
        }
        tally.offer(self.memcmp.unindexed(), event, Via::Scan, turn);
        tally.offer(&self.scanning, event, Via::Scan, turn);
    }

    /// The routes on the scan list. For tests.
    #[cfg(test)]
    pub fn scanning(&self) -> usize {
        self.scanning.len()
    }

    /// The routes of memcmp filters, indexed by window or not. For tests.
    #[cfg(test)]
    pub fn memcmp_routes(&self) -> usize {
        self.memcmp.routes()
    }

    /// The distinct memcmp windows indexed. For tests.
    #[cfg(test)]
    pub fn memcmp_groups(&self) -> usize {
        self.memcmp.groups()
    }
}

impl Router for Routes {
    type Meta = AccountMeta;
    type Subscription = Subscription;

    fn insert(&mut self, key: SessionKey, subscription: &Subscription) {
        self.tally.reserve(key);
        for (index, filter) in subscription.filters().iter().enumerate() {
            let route = || Route {
                key,
                bit: subscription.bit(index),
                filter: Arc::clone(filter),
            };
            match filter.index() {
                Index::Pubkeys(keys) => keys
                    .iter()
                    .for_each(|pubkey| remember(&mut self.by_pubkey, *pubkey, route())),
                Index::Owners(keys) => keys
                    .iter()
                    .for_each(|owner| remember(&mut self.by_owner, *owner, route())),
                Index::Memcmp(group, value) => self.memcmp.insert(group, value, route()),
                Index::Datasize(size) => remember(&mut self.by_datasize, size, route()),
                Index::Scan => self.scanning.push(route()),
            }
        }
    }

    fn remove(&mut self, key: SessionKey, subscription: &Subscription) {
        for filter in subscription.filters() {
            match filter.index() {
                Index::Pubkeys(keys) => keys
                    .iter()
                    .for_each(|pubkey| forget(&mut self.by_pubkey, pubkey, key)),
                Index::Owners(keys) => keys
                    .iter()
                    .for_each(|owner| forget(&mut self.by_owner, owner, key)),
                Index::Memcmp(group, value) => self.memcmp.remove(group, value, key),
                Index::Datasize(size) => forget(&mut self.by_datasize, &size, key),
                Index::Scan => self.scanning.retain(|route| route.key != key),
            }
        }
    }

    fn route(&mut self, event: EventRef<'_, AccountMeta>, matches: &mut Vec<Match>) {
        self.accumulate(&event);
        self.tally.drain_into(matches);
    }

    fn select(subscription: &Subscription, event: EventRef<'_, AccountMeta>) -> u64 {
        match subscription.precedes(event.position) {
            true => 0,
            false => subscription.mask_for(&event),
        }
    }

    fn admits(subscription: &Subscription, event: EventRef<'_, AccountMeta>) -> bool {
        !subscription.precedes(event.position)
    }
}

fn remember<K: Hash + Eq>(routes: &mut KeyMap<K, Vec<Route>>, at: K, route: Route) {
    routes.entry(at).or_default().push(route);
}

fn forget<K, Q>(routes: &mut KeyMap<K, Vec<Route>>, at: &Q, key: SessionKey)
where
    K: Hash + Eq + Borrow<Q>,
    Q: Hash + Eq + ?Sized,
{
    let Some(entries) = routes.get_mut(at) else {
        return;
    };
    entries.retain(|route| route.key != key);
    if entries.is_empty() {
        routes.remove(at);
    }
}
