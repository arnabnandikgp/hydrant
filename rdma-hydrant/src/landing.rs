mod forwarder;
mod frame;
mod key;
mod reader;
mod region;
mod shape;
mod writer;

#[cfg(test)]
mod tests;

#[cfg(target_os = "linux")]
pub(crate) use key::random_word;
use std::{
    io,
    ops::{DerefMut, Range},
    time::Duration,
};
pub use {
    forwarder::{Forwarded, Forwarder},
    frame::CONTROL_BYTES,
    key::Key,
    reader::LandingReader,
    shape::Shape,
};

const PARK_FOR: Duration = Duration::from_millis(20);

pub trait Wire {
    type Slab: DerefMut<Target = [u8]>;

    /// Staging memory of at least `bytes` bytes that `write` can send from.
    fn slab(&mut self, bytes: usize) -> io::Result<Self::Slab>;

    /// Writes `slab[range]` at `at` in the reader's ring, landing in ascending address order and after every earlier write; the caller keeps those bytes untouched until `completed` counts this write.
    fn write(&mut self, at: u64, slab: &Self::Slab, range: Range<usize>) -> io::Result<()>;

    /// The number of writes, counted from the first, that no longer read their bytes; writes complete in the order they were made.
    fn completed(&mut self) -> io::Result<u64>;

    /// The reader's consumed count, possibly stale.
    fn consumed(&mut self) -> io::Result<u64>;
}

pub trait Liveness {
    /// True only once the exporter has certainly gone.
    fn gone(&mut self) -> bool;
}

impl<F: FnMut() -> bool> Liveness for F {
    fn gone(&mut self) -> bool {
        self()
    }
}
