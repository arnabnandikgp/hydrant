use hydrant::{
    Event,
    journal::Plain,
    wincode::{SchemaRead, SchemaWrite},
};

#[derive(Clone, Copy, PartialEq, SchemaRead, SchemaWrite)]
#[wincode(crate = "hydrant::wincode")]
#[repr(C)]
pub struct Message {
    pub id: u64,
}

impl Event for Message {
    const STREAM: &str = "rdma.messages";
    const MAX_PAYLOAD: usize = 1024;

    fn position(&self) -> u64 {
        self.id
    }
}

// SAFETY: a repr(C) struct of one integer holds no pointer and is valid for every bit pattern
unsafe impl Plain for Message {}
