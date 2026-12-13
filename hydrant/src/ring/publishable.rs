use {
    super::clock::SweepClock,
    crate::journal::{FrameMut, Meta, Room},
    agave_event_system::{
        Event as CellEvent,
        stream_name::StreamName,
        wincode::{SchemaRead, SchemaWrite, config::DefaultConfig},
        wincode_dynamic::{SchemaDynamic, SerializedSize},
    },
    std::{mem::size_of, num::NonZeroUsize},
};

/// An event as the ring carries it: a header that every cell of an update repeats, and data cut over the cells.
///
/// Every [`Event`](crate::Event) is carried in a cell layout the crate provides. Implement this, with [`Assembled`], for an event with a cell layout of its own.
///
/// A reader attached to a stream whose schema differs from this type's is refused with `ConnectError::SchemaMismatch`.
pub trait Publishable: CellEvent {
    /// Every cell of one update must yield an equal header, or the update tears.
    type Header: Copy + PartialEq + 'static;
    /// The cell is written and read as the wire, then the origin (nonce u32, seq u64, horizon u64), stamp u64, index u32 and count u32, then the length-prefixed data: the event's fields must be these, in this order.
    /// An update of several cells has `CHUNK_CAPACITY` bytes of data in every cell before its last and at least one in its last, as `Lane::publish` cuts it: a reader tears an update cut otherwise.
    type Wire: SchemaWrite<DefaultConfig, Src = Self::Wire>
        + for<'de> SchemaRead<'de, DefaultConfig, Dst = Self::Wire>;
    /// A reader attaches to the stream of this name in the events directory and to no other.
    const STREAM: StreamName;
    /// An update longer than this, rounded up to whole cells, is refused at publish, and a head claiming more cells than that tears.
    /// The journal enforces `LARGEST_UPDATES_RESIDENT` times it as its budget minimum only if `JournalConfig::largest_update` is set to it.
    const MAX_PAYLOAD: usize;
    /// The size of one cell of the ring, in bytes.
    const CELL_SIZE: usize = size_of::<Self::QueueCell>();
    /// The bytes of data one cell carries: the cell less the header's wire, the tail every cell has and the length of the data.
    const CHUNK_CAPACITY: usize = {
        let (SerializedSize::Static(fixed) | SerializedSize::Dynamic(fixed)) =
            <Self as SchemaDynamic>::SERIALIZED_SIZE;
        Self::CELL_SIZE - fixed - DATA_LENGTH_PREFIX_SIZE
    };
    /// The most cells one update is cut into.
    const MAX_CHUNKS: u32 = Self::MAX_PAYLOAD.div_ceil(Self::CHUNK_CAPACITY) as u32;
    /// The longest data an update is published with, in bytes: `MAX_PAYLOAD` rounded up to whole cells.
    const LARGEST_UPDATE: usize = Self::MAX_CHUNKS as usize * Self::CHUNK_CAPACITY;
    /// The most cells sent as one batch, which is one update. Naming it for an event whose `MAX_PAYLOAD` is 0 does not compile.
    const MAX_PUBLISH_BATCH: NonZeroUsize = match NonZeroUsize::new(Self::MAX_CHUNKS as usize) {
        Some(batch) => batch,
        None => panic!("the largest update occupies at least one cell"),
    };

    /// Called for every cell of an update, both when sizing it and when writing it, so it must return the same wire each time.
    fn wire(header: &Self::Header) -> Self::Wire;
    /// The place of the update in replay order: the journal replays by the running maximum of positions.
    /// It is read from the header at publish and again from the one `unwire` rebuilds, so it must come out equal on both.
    fn position(header: &Self::Header) -> u64;

    /// The cells an update of `len` bytes of data is cut into, at least one.
    fn chunks_for(len: usize) -> usize {
        len.div_ceil(Self::CHUNK_CAPACITY).max(1)
    }
}

/// What the ring's reader needs of an event to turn its cells into journal records.
///
/// `unwire` runs on every cell and `seal` on every complete update, inline in the reader's poll, so neither may block.
pub trait Assembled: Publishable {
    /// The metadata stored in the journal with each update.
    type Meta: Meta;
    /// The most bytes `seal` may put before the data with `put_prefix`; the stored payload is prefix, data and suffix, contiguous.
    /// A longer prefix panics, because the draft reserves exactly this much, so with the default of 0 `seal` writes none.
    const PREFIX_BOUND: usize = 0;
    /// The most bytes `seal` may put after the data with `put_suffix`; writing past the draft's reservation panics, so with the default of 0 `seal` writes none.
    /// One cell of data and both bounds must fit 16 KiB, the slack a journal opened for `MAX_PAYLOAD` leaves: a reader of an event that needs more does not compile.
    const SUFFIX_BOUND: usize = 0;

    /// Called on every cell: it must return equal headers for the cells of one update, or the update tears.
    fn unwire(wire: Self::Wire) -> Self::Header;
    /// Called once per complete update, with all its data in the frame, before it is held for ordering.
    /// `published_at_ns` is the stamp the publishing lane gave every cell of the update, its monotonic clock at publish, or 0 when the cells carry none.
    /// `clock` is refreshed every 64 cells and when the ring is idle, so read the time from it and not from the system.
    fn seal(
        header: &Self::Header,
        published_at_ns: u64,
        frame: &mut FrameMut<'_>,
        clock: &SweepClock,
    ) -> Self::Meta;
    /// Whether `earlier` must be delivered before `later`: an update is withheld while an update that precedes it is still assembling on any lane, held on another lane with a tied stamp, or first in line on another lane with a later stamp.
    /// It must never answer true both ways round for two updates, and an update that precedes another on its own lane must have been published first.
    /// A true answer for unrelated updates delays `later` until `earlier` has been delivered or torn.
    fn precedes(earlier: &Self::Header, later: &Self::Header) -> bool;

    /// The room drafted for an update of `data` bytes: the data and both bounds.
    fn room(data: usize) -> Room {
        Room {
            prefix: Self::PREFIX_BOUND,
            data,
            suffix: Self::SUFFIX_BOUND,
        }
    }
}

pub(super) const DATA_LENGTH_PREFIX_SIZE: usize = size_of::<u64>();

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::ring::toy::{SMALL_TOY_MAX_PAYLOAD, SmallToy, Toy},
    };

    const RING_CELLS: usize = 1_024;

    #[test]
    fn an_event_with_small_payloads_publishes_each_update_in_a_batch_that_fits_a_small_ring() {
        let batch = SmallToy::MAX_PUBLISH_BATCH.get();
        assert_eq!(
            batch,
            SMALL_TOY_MAX_PAYLOAD.div_ceil(SmallToy::CHUNK_CAPACITY)
        );
        assert!(batch <= RING_CELLS);
        assert!(Toy::MAX_PUBLISH_BATCH.get() > RING_CELLS);
    }

    #[test]
    fn an_event_that_declares_no_bounds_reserves_exactly_its_data() {
        let room = Toy::room(7);
        assert_eq!((room.prefix, room.data, room.suffix), (0, 7, 0));
    }
}
