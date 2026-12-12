use {
    crate::request::{invalid, within_filters},
    bytes::Bytes,
    hydrant::journal::Large,
    std::ops::Range,
    tonic::Status,
    yellowstone_grpc_proto::geyser::SubscribeRequestAccountsDataSlice,
};

/// The ranges of the account data a subscription asks for, in place of the whole data. Public only for the workspace's benches.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataSlice {
    ranges: Vec<Range<usize>>,
}

impl DataSlice {
    /// The slices of a subscribe request, checked.
    ///
    /// Fails with `InvalidArgument` when there are more than `max`, when an offset plus its length overflows, or when the slices are out of order or overlap.
    pub fn parse(slices: &[SubscribeRequestAccountsDataSlice], max: usize) -> Result<Self, Status> {
        within_filters(slices.len(), max)?;
        let ranges = slices.iter().map(range).collect::<Result<Vec<_>, _>>()?;
        in_order(&ranges)?;
        Ok(Self::from_ranges(ranges))
    }

    /// No slicing: the whole data is sent.
    pub fn whole() -> Self {
        Self::default()
    }

    /// The given ranges, unchecked: they must be in order and must not overlap.
    pub fn from_ranges(ranges: Vec<Range<usize>>) -> Self {
        Self { ranges }
    }

    /// Whether the whole data is sent.
    pub fn is_whole(&self) -> bool {
        self.ranges.is_empty()
    }

    /// The parts of `data` to send, in order. A range that ends past the data is left out.
    pub fn parts<'a>(&'a self, data: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
        let whole = self.is_whole().then_some(data);
        let ranges = self
            .ranges
            .iter()
            .filter(|range| range.end <= data.len())
            .map(|range| &data[range.clone()]);
        whole.into_iter().chain(ranges)
    }

    /// As [`parts`](Self::parts) for the data at `data` in a payload sent by reference: each part keeps the payload alive, and empty parts are left out.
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

    /// The bytes of `data` the slice sends.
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
