use {
    crate::request::{invalid, within_filters},
    bytes::Bytes,
    hydrant::journal::Large,
    std::ops::Range,
    tonic::Status,
    yellowstone_grpc_proto::geyser::SubscribeRequestAccountsDataSlice,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataSlice {
    ranges: Vec<Range<usize>>,
}

impl DataSlice {
    pub fn parse(slices: &[SubscribeRequestAccountsDataSlice], max: usize) -> Result<Self, Status> {
        within_filters(slices.len(), max)?;
        let ranges = slices.iter().map(range).collect::<Result<Vec<_>, _>>()?;
        in_order(&ranges)?;
        Ok(Self::from_ranges(ranges))
    }

    pub fn whole() -> Self {
        Self::default()
    }

    pub fn from_ranges(ranges: Vec<Range<usize>>) -> Self {
        Self { ranges }
    }

    pub fn is_whole(&self) -> bool {
        self.ranges.is_empty()
    }

    pub fn parts<'a>(&'a self, data: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
        let whole = self.is_whole().then_some(data);
        let ranges = self
            .ranges
            .iter()
            .filter(|range| range.end <= data.len())
            .map(|range| &data[range.clone()]);
        whole.into_iter().chain(ranges)
    }

    pub fn shared_parts<'a>(
        &'a self,
        wire: Large<'a>,
        data: Range<usize>,
    ) -> impl Iterator<Item = Bytes> + 'a {
        let (start, len) = (data.start, data.len());
        let whole = (self.is_whole() && len != 0).then(|| wire.slice(data));
        let ranges = self
            .ranges
            .iter()
            .filter(move |range| !range.is_empty() && range.end <= len)
            .map(move |range| wire.slice(start + range.start..start + range.end));
        whole.into_iter().chain(ranges)
    }

    pub fn selected_len(&self, data: &[u8]) -> usize {
        self.parts(data).map(<[u8]>::len).sum()
    }
}

fn range(slice: &SubscribeRequestAccountsDataSlice) -> Result<Range<usize>, Status> {
    let end = slice.offset.checked_add(slice.length).ok_or_else(|| {
        invalid("failed to create filter: data slice offset plus length overflows")
    })?;
    Ok(slice.offset as usize..end as usize)
}

fn in_order(ranges: &[Range<usize>]) -> Result<(), Status> {
    let mut later_start = Vec::with_capacity(ranges.len());
    let mut smallest = usize::MAX;
    for range in ranges.iter().rev() {
        later_start.push(smallest);
        smallest = smallest.min(range.start);
    }
    later_start.reverse();
    let mut furthest_end = 0;
    for (range, later) in ranges.iter().zip(later_start) {
        if range.start > later {
            return Err(invalid("failed to create filter: data slices out of order"));
        }
        if range.start < furthest_end {
            return Err(invalid("failed to create filter: data slices overlapped"));
        }
        furthest_end = furthest_end.max(range.end);
    }
    Ok(())
}
