mod cursor;
mod fanout;
mod frame;
mod key;
mod reader;
mod region;
mod shape;
mod stream;
mod sum;
mod visits;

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
    fanout::{Fanout, Tally, Turned},
    frame::{CONTROL_BYTES, LINE},
    key::Key,
    reader::{LandingReader, Payloads},
    shape::Shape,
};

const PARK_FOR: Duration = Duration::from_millis(20);
pub const READER_BITS: u32 = 62;
const SLOT_BITS: u32 = u32::BITS;
const GENERATIONS: u32 = 1 << (READER_BITS - SLOT_BITS);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Reader {
    slot: u32,
    generation: u32,
}

impl Reader {
    pub fn bits(self) -> u64 {
        (u64::from(self.generation) << SLOT_BITS) | u64::from(self.slot)
    }

    pub fn from_bits(bits: u64) -> Self {
        Self {
            slot: bits as u32,
            generation: (bits >> SLOT_BITS) as u32 % GENERATIONS,
        }
    }

    pub fn slot(self) -> usize {
        self.slot as usize
    }

    fn next_generation(generation: u32) -> u32 {
        (generation + 1) % GENERATIONS
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Posted {
    Sent,
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Completion {
    Written { reader: Reader, writes: u32 },
    Consumed { reader: Reader, consumed: u64 },
    Failed { reader: Reader },
    Released { reader: Reader },
}

pub trait Wire {
    type Slab: DerefMut<Target = [u8]>;
    type Peer;

    /// Staging memory of at least `bytes` bytes that `write` can send from.
    fn slab(&mut self, bytes: usize) -> io::Result<Self::Slab>;

    /// Readies the wire to post to `reader` from `slab`, before its first post.
    fn admit(&mut self, reader: Reader, peer: &Self::Peer, slab: &Self::Slab) -> io::Result<()>;

    /// Posts one write of `slab[range]` at `at` in the reader's ring without waiting, landing in ascending address order after every earlier post to that reader; the caller keeps those bytes untouched until a `Written` completion counts it.
    fn write(
        &mut self,
        reader: Reader,
        peer: &Self::Peer,
        at: u64,
        slab: &Self::Slab,
        range: Range<usize>,
    ) -> io::Result<Posted>;

    /// Posts one inline write of `line` at `at` in the reader's ring without waiting, ordered as `write`; it is never counted in `Written`.
    fn line(
        &mut self,
        reader: Reader,
        peer: &Self::Peer,
        at: u64,
        line: [u8; LINE],
    ) -> io::Result<Posted>;

    /// Posts a read of the reader's consumed count, answered by a `Consumed` completion.
    fn read_consumed(&mut self, reader: Reader, peer: &Self::Peer) -> io::Result<Posted>;

    /// The next completion, without waiting; writes to one reader complete in the order they were posted.
    fn poll(&mut self) -> io::Result<Option<Completion>>;

    /// The most bytes one `write` to this reader may carry.
    fn longest_write(&self, peer: &Self::Peer) -> usize;

    /// How long a write to this reader may go unacknowledged before its path counts as dead.
    fn grace(&self, peer: &Self::Peer) -> Duration;

    /// The fan-out no longer serves this reader; what was posted to it may read the slab until `poll` answers `Released` for it.
    fn close(&mut self, reader: Reader, peer: Self::Peer);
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
