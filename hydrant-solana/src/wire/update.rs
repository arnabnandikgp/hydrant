use {
    super::{UPDATE_FILTERS, timestamp},
    bytes::{Bytes, BytesMut},
    hydrant::ring::SweepClock,
    prost::{
        Message,
        encoding::{self, key_len},
    },
    yellowstone_grpc_proto::geyser::{
        SubscribeUpdate, SubscribeUpdatePing, SubscribeUpdatePong, subscribe_update::UpdateOneof,
    },
};

/// A filter name encoded as the `filters` field of a `SubscribeUpdate`. Public only for the workspace's benches.
pub fn filter_name(name: &str) -> Bytes {
    let mut buf = BytesMut::with_capacity(key_len(UPDATE_FILTERS) + 1 + name.len());
    encoding::string::encode(UPDATE_FILTERS, &name.to_owned(), &mut buf);
    buf.freeze()
}

pub fn filter_label(name: &Bytes) -> &[u8] {
    let Some(rest) = name.get(1..) else {
        return &[];
    };
    let length_bytes = rest.iter().take_while(|byte| **byte & 0x80 != 0).count() + 1;
    rest.get(length_bytes..).unwrap_or_default()
}

pub fn ping() -> Bytes {
    stamped(UpdateOneof::Ping(SubscribeUpdatePing {}))
}

pub fn pong(id: i32) -> Bytes {
    stamped(UpdateOneof::Pong(SubscribeUpdatePong { id }))
}

fn stamped(update: UpdateOneof) -> Bytes {
    SubscribeUpdate {
        filters: Vec::new(),
        update_oneof: Some(update),
        created_at: Some(timestamp(SweepClock::wall().realtime_ns(0))),
    }
    .encode_to_vec()
    .into()
}
