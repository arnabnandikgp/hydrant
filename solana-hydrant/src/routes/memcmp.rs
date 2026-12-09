use {
    super::{Route, forget, remember},
    crate::filter::{
        Group,
        hasher::{KeyMap, Keyed},
    },
    hydrant::shard::SessionKey,
};

pub struct MemcmpIndex {
    groups: KeyMap<Group, KeyMap<Box<[u8]>, Vec<Route>>>,
    keyed: Keyed,
}

impl MemcmpIndex {
    pub fn new(keyed: Keyed) -> Self {
        Self {
            groups: KeyMap::with_hasher(keyed),
            keyed,
        }
    }

    pub fn insert(&mut self, group: Group, value: &[u8], route: Route) {
        let values = self
            .groups
            .entry(group)
            .or_insert_with(|| KeyMap::with_hasher(self.keyed));
        remember(values, value.into(), route);
    }

    pub fn remove(&mut self, group: Group, value: &[u8], key: SessionKey) {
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

    #[cfg(test)]
    pub fn routes(&self) -> usize {
        self.groups
            .values()
            .flat_map(|values| values.values())
            .map(Vec::len)
            .sum()
    }
}
