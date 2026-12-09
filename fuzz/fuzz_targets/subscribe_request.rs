#![no_main]

use {
    bytes::Bytes,
    hydrant_fuzz::request::{Limits, Request, parse},
    libfuzzer_sys::fuzz_target,
    prost::Message,
    yellowstone_grpc_proto::geyser::SubscribeRequest,
};

const DATA: usize = 4096;

fuzz_target!(|input: (u8, u8, u8, &[u8])| {
    let (filters, keys, slices, encoded) = input;
    let limits = Limits {
        filters: usize::from(filters),
        account_keys: usize::from(keys),
        owner_keys: usize::from(keys),
        data_slices: usize::from(slices),
        message_bytes: encoded.len(),
        ..Limits::default()
    };
    let Ok(request) = SubscribeRequest::decode(encoded) else {
        return;
    };
    let Ok(Request::Subscribe(subscribe)) = parse(request, &limits) else {
        return;
    };
    let subscription = subscribe.subscription;
    assert!(subscription.filters().len() <= limits.filters);
    for filter in subscription.filters() {
        assert!(filter.pubkeys.len() <= limits.account_keys);
        assert!(filter.owners.len() <= limits.owner_keys);
    }
    let data = Bytes::from(vec![7; DATA]);
    assert!(subscription.slice.selected_len(&data) <= DATA);
    let sliced: usize = subscription
        .slice
        .slice_bytes(&data)
        .map(|part| part.len())
        .sum();
    assert!(sliced <= DATA);
});
