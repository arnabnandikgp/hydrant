use super::router::SessionKey;

struct Slot<T> {
    generation: u32,
    value: Option<T>,
}

pub(crate) struct Slab<T> {
    slots: Vec<Slot<T>>,
    vacant: Vec<u32>,
}

impl<T> Default for Slab<T> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            vacant: Vec::new(),
        }
    }
}

impl<T> Slab<T> {
    pub fn insert(&mut self, value: T) -> SessionKey {
        match self.vacant.pop() {
            Some(index) => {
                let slot = &mut self.slots[index as usize];
                slot.value = Some(value);
                SessionKey::new(index, slot.generation)
            }
            None => {
                self.slots.push(Slot {
                    generation: 0,
                    value: Some(value),
                });
                SessionKey::new(self.slots.len() as u32 - 1, 0)
            }
        }
    }

    pub fn get(&self, key: SessionKey) -> Option<&T> {
        let slot = self.slots.get(key.index())?;
        (slot.generation == key.generation())
            .then_some(slot.value.as_ref())
            .flatten()
    }

    pub fn remove(&mut self, key: SessionKey) -> Option<T> {
        let slot = self.slots.get_mut(key.index())?;
        if slot.generation != key.generation() {
            return None;
        }
        let value = slot.value.take()?;
        slot.generation = slot.generation.wrapping_add(1);
        self.vacant.push(key.index() as u32);
        Some(value)
    }

    pub fn is_empty(&self) -> bool {
        self.slots.len() == self.vacant.len()
    }

    pub fn iter(&self) -> impl Iterator<Item = (SessionKey, &T)> {
        self.slots.iter().enumerate().filter_map(|(index, slot)| {
            let value = slot.value.as_ref()?;
            Some((SessionKey::new(index as u32, slot.generation), value))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_removed_key_never_reaches_the_value_that_reuses_its_slot() {
        let mut slab = Slab::default();
        let first = slab.insert("a");
        assert_eq!(slab.remove(first), Some("a"));

        let second = slab.insert("b");

        assert_eq!(second.index(), first.index());
        assert_eq!(second.generation(), first.generation() + 1);
        assert_eq!(slab.get(first), None);
        assert_eq!(slab.remove(first), None);
        assert_eq!(slab.get(second), Some(&"b"));
    }

    #[test]
    fn iteration_yields_live_values_with_their_current_keys() {
        let mut slab = Slab::default();
        let keys: Vec<_> = (0..4).map(|value| slab.insert(value)).collect();
        slab.remove(keys[1]);

        let live: Vec<_> = slab.iter().map(|(key, value)| (key, *value)).collect();

        assert_eq!(live, [(keys[0], 0), (keys[2], 2), (keys[3], 3)]);
    }
}
