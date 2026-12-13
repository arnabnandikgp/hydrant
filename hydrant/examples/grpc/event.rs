use hydrant::{
    Event,
    wincode::{SchemaRead, SchemaWrite},
};

#[derive(Clone, Copy, PartialEq, SchemaRead, SchemaWrite)]
#[wincode(crate = "hydrant::wincode")]
pub struct Message {
    pub id: u64,
}

impl Event for Message {
    const STREAM: &str = "grpc.messages";
    const MAX_PAYLOAD: usize = 1024;

    fn position(&self) -> u64 {
        self.id
    }
}
