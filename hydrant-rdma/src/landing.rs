//! The ring a reader's events land in, the frames it carries, and the fan-out that fills many rings from one source.
//!
//! This is the half of the crate that knows no transport. A [`Fanout`] stages each event once and posts it to every reader through a [`Wire`], and a [`LandingReader`] reads a ring that a wire writes. The Linux exporter and reader put the RDMA verbs behind them, and the tests put plain memory. The module is public for this workspace's own use, by its benches, and is not an interface to build on.
//!
//! A frame is a whole number of [`LINE`]-byte lines. It starts and ends with a seal, which is a mix of the stream's [`Key`] and the frame's sequence, and it carries a keyed 64-bit checksum of all its bytes before the seal at its end. A reader delivers a frame only once both seals and the checksum match, and trusts nothing it reads from the ring before that. This keeps a frame from being delivered half-landed or taken for another. The checksum is not a message authentication code: whoever watches the traffic to the ring can work the key out and compute seals and checksums, so a matching frame does not prove who wrote it.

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
/// How many low bits [`Reader::bits`] fills. A wire may keep the bits above them for a tag of its own.
pub const READER_BITS: u32 = 62;
const SLOT_BITS: u32 = u32::BITS;
const GENERATIONS: u32 = 1 << (READER_BITS - SLOT_BITS);

/// Why a fan-out no longer serves a reader, as [`Wire::close`] is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Parting {
    /// The reader left, or the fan-out was parted at the end of its stream or at a stop: nothing went wrong.
    Parted,
    /// The fan-out cut the reader and counted it dropped: a write to it failed or went unacknowledged, or it reported more consumed than it was sent.
    Cut,
}

/// A fan-out's handle on one reader it serves: a slot and the generation of that slot.
///
/// A slot is given to another reader only after the wire released the reader before, and then under the next generation, so a completion for a reader that left never reaches the one that took its slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Reader {
    slot: u32,
    generation: u32,
}

impl Reader {
    /// The handle packed into the low [`READER_BITS`] bits of a word, for a wire to tag what it posts with.
    pub fn bits(self) -> u64 {
        (u64::from(self.generation) << SLOT_BITS) | u64::from(self.slot)
    }

    /// The handle [`Reader::bits`] packed. The bits above [`READER_BITS`] are ignored.
    pub fn from_bits(bits: u64) -> Self {
        Self {
            slot: bits as u32,
            generation: (bits >> SLOT_BITS) as u32 % GENERATIONS,
        }
    }

    /// The reader's slot: a small index a wire can keep what it holds for the reader under. Slots are reused.
    pub fn slot(self) -> usize {
        self.slot as usize
    }

    fn next_generation(generation: u32) -> u32 {
        (generation + 1) % GENERATIONS
    }
}

/// Whether a [`Wire`] took a post.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Posted {
    /// The wire took the post.
    Sent,
    /// The wire has no room now and posted nothing. The fan-out offers the same bytes again after a later completion.
    Full,
}

/// What a [`Wire`] answers from [`Wire::poll`]. A later version may add a variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Completion {
    /// Posts of [`Wire::write`] to a reader were acknowledged, the oldest first.
    Written {
        /// The reader written to.
        reader: Reader,
        /// How many of its writes completed, in the order they were posted.
        writes: u32,
    },
    /// The answer to [`Wire::read_consumed`].
    Consumed {
        /// The reader that was read.
        reader: Reader,
        /// The bytes of the stream the reader says it consumed. The value comes from the remote peer: a fan-out cuts a reader that claims more than it was sent whole.
        consumed: u64,
    },
    /// A post to a reader failed. A fan-out cuts the reader and counts it dropped.
    Failed {
        /// The reader the post was for.
        reader: Reader,
    },
    /// Nothing posted to a reader handed to [`Wire::close`] reads the staging any more, so its slot may be given to another reader.
    Released {
        /// The reader that was closed.
        reader: Reader,
    },
}

/// The transport a [`Fanout`] posts through: RDMA verbs on Linux, plain memory in the tests. No method waits.
pub trait Wire {
    /// Staging memory the wire can send from.
    type Slab: DerefMut<Target = [u8]>;
    /// What the wire needs to reach one reader's ring.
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

    /// The fan-out no longer serves this reader, for the reason `parting` gives; what was posted to it may read the slab until `poll` answers `Released` for it.
    fn close(&mut self, reader: Reader, peer: Self::Peer, parting: Parting);
}

/// Tells a [`LandingReader`] whether its exporter has gone. The reader asks only after many empty polls and at the end of a `park` that found nothing. Any `FnMut() -> bool` is one.
pub trait Liveness {
    /// True only once the exporter has certainly gone.
    fn gone(&mut self) -> bool;
}

impl<F: FnMut() -> bool> Liveness for F {
    fn gone(&mut self) -> bool {
        self()
    }
}
