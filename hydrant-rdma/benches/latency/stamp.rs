use hydrant::journal::{Plain, Schema};

pub const SCHEMA: u64 = 0x1A7E_5CA1;

#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Stamp {
    pub published_ns: u64,
    pub seq: u64,
}

// SAFETY: two u64 fields under repr(C): no pointer, no padding, every bit pattern valid
unsafe impl Plain for Stamp {}

impl Schema for Stamp {
    const SCHEMA: u64 = SCHEMA;
}
