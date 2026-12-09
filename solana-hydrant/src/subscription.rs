use {
    crate::{
        account::AccountMeta,
        filter::{AccountFilter, DataSlice},
        wire::{Sliced, filter_label},
    },
    bytes::{BufMut, Bytes},
    grpc_hydrant::{
        frames::{Framing, Head},
        protocol::Selects,
    },
    hydrant::journal::EventRef,
    std::{iter, sync::Arc},
};

const MASK_BITS: usize = u64::BITS as usize;

#[derive(Debug, Clone)]
pub struct Subscription {
    filters: Vec<Arc<AccountFilter>>,
    pub slice: DataSlice,
    since: u64,
}

pub struct Names<'s> {
    filters: &'s [Arc<AccountFilter>],
    mask: u64,
    event: &'s EventRef<'s, AccountMeta>,
}

impl Subscription {
    pub fn new(mut filters: Vec<Arc<AccountFilter>>, slice: DataSlice) -> Self {
        filters.sort_by(|a, b| filter_label(&a.name).cmp(filter_label(&b.name)));
        Self {
            filters,
            slice,
            since: 0,
        }
    }

    pub fn nothing() -> Self {
        Self::new(Vec::new(), DataSlice::whole())
    }

    pub fn precedes(&self, position: u64) -> bool {
        position < self.since
    }

    pub fn everything() -> Self {
        Self::new(
            vec![Arc::new(AccountFilter::unconstrained(Bytes::new()))],
            DataSlice::whole(),
        )
    }

    pub fn filters(&self) -> &[Arc<AccountFilter>] {
        &self.filters
    }

    pub fn bit(&self, index: usize) -> u64 {
        1 << (index >> spread(self.filters.len()))
    }

    pub fn mask_for(&self, event: &EventRef<'_, AccountMeta>) -> u64 {
        match self.filters.len() <= MASK_BITS {
            true => self.exact_mask(event),
            false => self.spread_mask(event),
        }
    }

    fn exact_mask(&self, event: &EventRef<'_, AccountMeta>) -> u64 {
        self.matching(event)
            .fold(0, |mask, index| mask | 1 << index)
    }

    fn spread_mask(&self, event: &EventRef<'_, AccountMeta>) -> u64 {
        let spread = spread(self.filters.len());
        self.matching(event)
            .fold(0, |mask, index| mask | 1 << (index >> spread))
    }

    fn matching(&self, event: &EventRef<'_, AccountMeta>) -> impl Iterator<Item = usize> {
        self.filters
            .iter()
            .enumerate()
            .filter(|(_, filter)| filter.matches(event))
            .map(|(index, _)| index)
    }

    pub fn frame(&self, frames: &mut impl Framing, mask: u64, event: &EventRef<'_, AccountMeta>) {
        let names = self.names(mask, event);
        match self.slice.is_whole() {
            true => frames.push(names, event.payload),
            false => {
                let sliced = Sliced::new(event.meta, event.payload, &self.slice);
                frames.push(sliced.head(names), sliced);
            }
        }
    }

    pub fn names<'s>(&'s self, mask: u64, event: &'s EventRef<'s, AccountMeta>) -> Names<'s> {
        Names {
            filters: &self.filters,
            mask,
            event,
        }
    }
}

impl Selects for Subscription {
    fn is_empty(&self) -> bool {
        self.filters.is_empty()
    }

    fn since(self, slot: u64) -> Self {
        Self {
            since: slot,
            ..self
        }
    }
}

impl Names<'_> {
    fn exact(&self) -> impl Iterator<Item = &Bytes> {
        self.filters
            .iter()
            .enumerate()
            .filter(|(index, _)| self.mask >> index & 1 == 1)
            .map(|(_, filter)| &filter.name)
    }

    fn rechecked(&self) -> impl Iterator<Item = &Bytes> {
        let spread = spread(self.filters.len());
        set_bits(self.mask)
            .flat_map(move |bucket| self.bucket(bucket, spread))
            .filter(|filter| filter.matches(self.event))
            .map(|filter| &filter.name)
    }

    fn bucket(&self, bucket: usize, spread: u32) -> &[Arc<AccountFilter>] {
        let start = bucket << spread;
        let end = (start + (1 << spread)).min(self.filters.len());
        &self.filters[start..end]
    }
}

impl Head for Names<'_> {
    fn len(&self) -> usize {
        match self.filters.len() <= MASK_BITS {
            true => self.exact().map(Bytes::len).sum(),
            false => self.rechecked().map(Bytes::len).sum(),
        }
    }

    fn put(&self, out: &mut impl BufMut) {
        match self.filters.len() <= MASK_BITS {
            true => self.exact().for_each(|name| out.put_slice(name)),
            false => self.rechecked().for_each(|name| out.put_slice(name)),
        }
    }
}

fn spread(filters: usize) -> u32 {
    filters
        .div_ceil(MASK_BITS)
        .next_power_of_two()
        .trailing_zeros()
}

fn set_bits(mut mask: u64) -> impl Iterator<Item = usize> {
    iter::from_fn(move || {
        let bit = (mask != 0).then(|| mask.trailing_zeros() as usize);
        mask &= mask.wrapping_sub(1);
        bit
    })
}
