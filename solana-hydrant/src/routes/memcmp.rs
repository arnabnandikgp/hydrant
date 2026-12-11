use {
    super::{Route, forget, remember},
    crate::filter::{
        Group,
        hasher::{KeyMap, Keyed},
    },
    hydrant::shard::SessionKey,
};

/// The most distinct `(offset, length)` pairs indexed at once, each costing one lookup per update; filters of further pairs are scanned.
pub const MAX_MEMCMP_GROUPS: usize = 64;

pub struct MemcmpIndex {
    groups: KeyMap<Group, KeyMap<Box<[u8]>, Vec<Route>>>,
    unindexed: Vec<Route>,
    keyed: Keyed,
}

impl MemcmpIndex {
    pub fn new(keyed: Keyed) -> Self {
        Self {
            groups: KeyMap::with_hasher(keyed),
            unindexed: Vec::new(),
            keyed,
        }
    }

    pub fn insert(&mut self, group: Group, value: &[u8], route: Route) {
        if self.groups.len() >= MAX_MEMCMP_GROUPS && !self.groups.contains_key(&group) {
            return self.unindexed.push(route);
        }
        let values = self
            .groups
            .entry(group)
            .or_insert_with(|| KeyMap::with_hasher(self.keyed));
        remember(values, value.into(), route);
    }

    pub fn remove(&mut self, group: Group, value: &[u8], key: SessionKey) {
        self.unindexed.retain(|route| route.key != key);
        let Some(values) = self.groups.get_mut(&group) else {
            return;
        };
        forget(values, value, key);
        if values.is_empty() {
            self.groups.remove(&group);
        }
    }

    pub fn candidates<'a>(
        &'a self,
        data: &'a [u8],
    ) -> impl Iterator<Item = (Group, &'a [Route])> + 'a {
        self.groups.iter().filter_map(move |(group, values)| {
            let routes = values.get(group.window(data)?)?;
            Some((*group, routes.as_slice()))
        })
    }

    pub fn unindexed(&self) -> &[Route] {
        &self.unindexed
    }

    #[cfg(test)]
    pub fn groups(&self) -> usize {
        self.groups.len()
    }

    #[cfg(test)]
    pub fn routes(&self) -> usize {
        let indexed = self.groups.values().flat_map(|values| values.values());
        indexed.map(Vec::len).sum::<usize>() + self.unindexed.len()
    }
}
