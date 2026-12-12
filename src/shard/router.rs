use {
    crate::journal::{EventRef, Meta},
    std::marker::PhantomData,
};

/// The key of a session in its shard, as a [`Router`] is given it: an index that is reused once the session is gone, and a generation that tells the sessions of one index apart.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SessionKey {
    index: u32,
    generation: u32,
}

impl SessionKey {
    /// A key from its parts, for a router's tests.
    pub fn new(index: u32, generation: u32) -> Self {
        Self { index, generation }
    }

    /// The index of the session, small and reused: a router can keep per-session state in a vector by it.
    pub fn index(&self) -> usize {
        self.index as usize
    }

    /// The generation of the index.
    pub fn generation(&self) -> u32 {
        self.generation
    }
}

/// One session an event goes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Match {
    /// The session.
    pub key: SessionKey,
    /// A value the router gives the event for this session, handed to [`Sink::record`](super::Sink::record) unchanged. It must not be 0.
    pub mask: u64,
}

/// Decides which sessions an event goes to.
///
/// A router belongs to one shard and is called only on that shard's thread, so it needs no synchronisation.
pub trait Router: 'static {
    /// The metadata of the journal's records.
    type Meta: Meta;
    /// What a session subscribes with: the filters of one client.
    type Subscription: 'static;

    /// Called when a session starts being routed: on opening live, when its replay catches up, or when its subscription is replaced while routed.
    /// From then until `remove`, `route` must match the key for the events its subscription selects.
    fn insert(&mut self, key: SessionKey, subscription: &Self::Subscription);
    /// Called with the subscription last inserted for the key, before the session closes, is replaced or overflows its queue.
    /// `route` must not return the key again until the next `insert`: the shard does not check that a matched key is routed.
    fn remove(&mut self, key: SessionKey, subscription: &Self::Subscription);
    /// Called once per live event with `matches` empty; push one `Match` for each inserted session that selects it.
    /// A live `Match` is delivered whatever its mask, so push none with mask 0, which replay would drop.
    fn route(&mut self, event: EventRef<'_, Self::Meta>, matches: &mut Vec<Match>);
    /// Called per event when a session replays, and 0 means the event is not delivered: it must return the mask `route` would give this subscription.
    /// The library gives the mask no meaning: it is queued with the entry and handed to `Sink::record` unchanged.
    fn select(subscription: &Self::Subscription, event: EventRef<'_, Self::Meta>) -> u64;
    /// Called per live event `route` matched for a session that began from a position, with the subscription the event was matched under, and false means the event is not delivered.
    /// It need refuse only what `select` refuses and `route` does not check, such as an event below that position; unless a router says otherwise every such event is delivered.
    fn admits(_: &Self::Subscription, _: EventRef<'_, Self::Meta>) -> bool {
        true
    }
}

const EVERYONE: u64 = 1;

/// The router that sends every event to every session, with a mask of 1.
pub struct Broadcast<M> {
    keys: Vec<SessionKey>,
    meta: PhantomData<fn() -> M>,
}

impl<M> Default for Broadcast<M> {
    fn default() -> Self {
        Self {
            keys: Vec::new(),
            meta: PhantomData,
        }
    }
}

impl<M: Meta> Router for Broadcast<M> {
    type Meta = M;
    type Subscription = ();

    fn insert(&mut self, key: SessionKey, _: &()) {
        self.keys.push(key);
    }

    fn remove(&mut self, key: SessionKey, _: &()) {
        self.keys.retain(|held| *held != key);
    }

    fn route(&mut self, _: EventRef<'_, M>, matches: &mut Vec<Match>) {
        matches.extend(self.keys.iter().map(|&key| Match {
            key,
            mask: EVERYONE,
        }));
    }

    fn select(_: &(), _: EventRef<'_, M>) -> u64 {
        EVERYONE
    }
}

#[cfg(test)]
mod tests {
    use {super::*, crate::journal::PayloadRef};

    fn event(meta: &u8) -> EventRef<'_, u8> {
        EventRef {
            meta,
            position: 0,
            payload: PayloadRef::Inline(&[]),
        }
    }

    fn routed(router: &mut Broadcast<u8>) -> Vec<Match> {
        let mut matches = Vec::new();
        router.route(event(&0), &mut matches);
        matches
    }

    #[test]
    fn every_inserted_session_receives_every_event_with_the_same_mask() {
        let mut router = Broadcast::<u8>::default();
        let (first, second) = (SessionKey::new(0, 0), SessionKey::new(1, 0));
        router.insert(first, &());
        router.insert(second, &());
        assert_eq!(
            routed(&mut router),
            [
                Match {
                    key: first,
                    mask: EVERYONE
                },
                Match {
                    key: second,
                    mask: EVERYONE
                },
            ]
        );
        assert_eq!(Broadcast::<u8>::select(&(), event(&0)), EVERYONE);
    }

    #[test]
    fn a_removed_session_is_no_longer_matched_and_an_empty_router_matches_nobody() {
        let mut router = Broadcast::<u8>::default();
        assert!(routed(&mut router).is_empty());
        let (first, second) = (SessionKey::new(0, 0), SessionKey::new(1, 0));
        router.insert(first, &());
        router.insert(second, &());
        router.remove(first, &());
        assert_eq!(
            routed(&mut router),
            [Match {
                key: second,
                mask: EVERYONE
            }]
        );
    }

    #[test]
    fn a_reused_slot_with_a_new_generation_is_a_different_session() {
        let mut router = Broadcast::<u8>::default();
        router.insert(SessionKey::new(0, 1), &());
        router.remove(SessionKey::new(0, 0), &());
        assert_eq!(routed(&mut router).len(), 1);
    }
}
