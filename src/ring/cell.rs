use {
    super::publishable::Assembled,
    crate::racy::atomic_copy_relaxed,
    agave_event_system::{
        subscriber::{StreamMessage, Typed},
        wincode::{
            self, ReadError, ReadResult, SchemaRead, SchemaWrite,
            config::DefaultConfig,
            io::{Reader, read_size_limit},
            len::SeqLen,
        },
    },
    std::{mem::MaybeUninit, ops::Range, slice},
};

/// Where an update comes from on its lane. [`Lane::publish`](super::Lane::publish) stamps it on every cell, and the reader counts losses by it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
pub struct Origin {
    /// A random number drawn when the lane was taken, which tells a publisher from the one that held the lane before it.
    pub nonce: u32,
    /// How many publishes the lane made before this one, the refused ones included.
    pub seq: u64,
    /// The highest position the lane has published, this update included.
    pub horizon: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
pub(super) struct CellTail {
    pub(super) origin: Origin,
    pub(super) stamp: u64,
    pub(super) index: u32,
    pub(super) count: u32,
}

impl CellTail {
    fn check(self) -> ReadResult<Self> {
        if self.index < self.count {
            return Ok(self);
        }
        Err(ReadError::InvalidValue(
            "chunk index is outside the chunk count",
        ))
    }
}

/// One cell of the ring, decoded: the header, the origin, the place of the cell in its update and its data.
///
/// The reader makes cells from its own copy of the ring's memory. It is public for the tools and tests that feed captured cells to [`Lanes`](super::Lanes).
pub struct Cell<'m, E: Assembled> {
    header: E::Header,
    tail: CellTail,
    data: &'m [u8],
}

// SAFETY: `dst` is written exactly when `Ok(())` is returned
unsafe impl<'de, E: Assembled> SchemaRead<'de, DefaultConfig> for Cell<'de, E> {
    type Dst = Self;

    fn read(reader: impl Reader<'de>, dst: &mut MaybeUninit<Self>) -> ReadResult<()> {
        Self::head(reader, |mut reader, header, tail, len| {
            let data = reader.take_borrowed(len)?;
            dst.write(Self { header, tail, data });
            Ok(())
        })
    }
}

/// A reader's own copy of one cell, on its stack, so that nothing is decoded out of memory the publisher maps.
pub(super) struct CellCopy<E: Assembled>(MaybeUninit<E::QueueCell>);

impl<E: Assembled> CellCopy<E> {
    const HEAD: usize = E::CELL_SIZE - E::CHUNK_CAPACITY;

    pub(super) fn new() -> Self {
        const {
            assert!(
                align_of::<E::QueueCell>() == 1 && size_of::<E::QueueCell>() == E::CELL_SIZE,
                "a queue cell is an array of bytes"
            )
        };
        Self(MaybeUninit::uninit())
    }

    /// # Safety
    ///
    /// `shared` is readable for `range.end` bytes, which only another process may be writing, and `range.end` is at most `CELL_SIZE`.
    unsafe fn fetch(&mut self, shared: *const u8, range: Range<usize>) {
        let own = self.0.as_mut_ptr().cast::<MaybeUninit<u8>>();
        // SAFETY: the caller keeps the range inside the shared cell and inside this one, which is `CELL_SIZE` bytes of this thread's stack and so overlaps no shared memory
        unsafe { atomic_copy_relaxed(shared.add(range.start), own.add(range.start), range.len()) };
    }

    /// # Safety
    ///
    /// Every byte of the range was fetched.
    unsafe fn fetched(&self, range: Range<usize>) -> &[u8] {
        let own = self.0.as_ptr().cast::<u8>();
        // SAFETY: the caller fetched the range, so it lies inside the cell and is initialised
        unsafe { slice::from_raw_parts(own.add(range.start), range.len()) }
    }
}

impl<'m, E: Assembled> Cell<'m, E> {
    /// Decodes a cell from `bytes`, as a cell of the ring or a record of a capture holds them. The data borrows `bytes`.
    ///
    /// # Errors
    ///
    /// A read error when the bytes are cut short, when the index is not below the count, and when the data is longer than [`Publishable::CHUNK_CAPACITY`](super::Publishable::CHUNK_CAPACITY).
    pub fn decode(bytes: &'m [u8]) -> ReadResult<Self> {
        wincode::deserialize(bytes)
    }

    /// The cell decoded borrows `copy`, never the ring.
    pub(super) fn from_message(
        message: &StreamMessage<'_, Typed<E>>,
        copy: &'m mut CellCopy<E>,
    ) -> ReadResult<Self> {
        let shared = message.payload();
        // SAFETY: the message lends `shared.len()` readable bytes of the ring for as long as it lives, and only the publisher, another process, may write them
        unsafe { Self::copied(shared.as_ptr(), shared.len(), copy) }
    }

    /// Copies what the cell uses and no more: its head first, then the data the head announces.
    ///
    /// # Safety
    ///
    /// `shared` is readable for `len` bytes, which only another process may be writing.
    unsafe fn copied(shared: *const u8, len: usize, copy: &'m mut CellCopy<E>) -> ReadResult<Self> {
        let len = len.min(E::CELL_SIZE);
        let head = CellCopy::<E>::HEAD.min(len);
        // SAFETY: `head <= len`, which the caller made readable and which is at most `CELL_SIZE`
        unsafe { copy.fetch(shared, 0..head) };
        // SAFETY: the head was just fetched
        let mut reader = unsafe { copy.fetched(0..head) };
        let parsed = Self::head(&mut reader, |_, header, tail, data| {
            Ok((header, tail, data))
        })
        .ok();
        let data_at = head - reader.len();
        let placed = parsed.and_then(|(header, tail, data)| {
            let data_end = data_at.checked_add(data).filter(|end| *end <= len)?;
            Some((header, tail, data_at..data_end))
        });
        let Some((header, tail, data)) = placed else {
            // SAFETY: `head..len` is inside the range the caller made readable
            unsafe { copy.fetch(shared, head..len) };
            // SAFETY: the head and the rest up to `len` were fetched
            return Self::decode(unsafe { (*copy).fetched(0..len) });
        };
        // SAFETY: `data.end <= len`, checked when the data was placed
        unsafe { copy.fetch(shared, head.min(data.end)..data.end) };
        // SAFETY: the head was fetched first and the bytes from there to `data.end` just now
        let data = unsafe { (*copy).fetched(data) };
        Ok(Self { header, tail, data })
    }

    /// Reads what precedes the data and hands it to `then` with the reader, left at the data, and the length of the data.
    /// The parts go on as arguments, so a caller that builds the cell where it is wanted moves the header there once.
    #[inline(always)]
    fn head<'de, R: Reader<'de>, T>(
        mut reader: R,
        then: impl FnOnce(R, E::Header, CellTail, usize) -> ReadResult<T>,
    ) -> ReadResult<T> {
        let wire = <E::Wire as SchemaRead<'de, DefaultConfig>>::get(reader.by_ref())?;
        let tail = <CellTail as SchemaRead<'de, DefaultConfig>>::get(reader.by_ref())?.check()?;
        let header = E::unwire(wire, tail.stamp);
        let len = <u64 as SeqLen<DefaultConfig>>::read(reader.by_ref())?;
        if len > E::CHUNK_CAPACITY {
            return Err(read_size_limit(len).into());
        }
        then(reader, header, tail, len)
    }

    /// The header, as [`Assembled::unwire`] rebuilt it from the cell.
    pub fn header(&self) -> &E::Header {
        &self.header
    }

    /// The origin of the update on its lane.
    pub fn origin(&self) -> Origin {
        self.tail.origin
    }

    /// When the update was published, in nanoseconds of the monotonic clock, equal on every cell of one update.
    pub fn stamp(&self) -> u64 {
        self.tail.stamp
    }

    /// The place of the cell in its update, from 0.
    pub fn index(&self) -> u32 {
        self.tail.index
    }

    /// How many cells the update has.
    pub fn count(&self) -> u32 {
        self.tail.count
    }

    /// The data this cell carries.
    pub fn data(&self) -> &'m [u8] {
        self.data
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::ring::{
            Publishable,
            chunks::ChunkView,
            encode_chunks,
            toy::{Toy, ToyHeader},
        },
        agave_event_system::{Event as CellEvent, wincode_dynamic::SchemaDynamic},
    };

    const HEADER: ToyHeader = ToyHeader { key: 3, version: 7 };
    const ORIGIN: Origin = Origin {
        nonce: 9,
        seq: 5,
        horizon: 41,
    };
    const STAMP: u64 = 77;
    const CAPACITY: usize = Toy::CHUNK_CAPACITY;
    const LENGTHS: [usize; 7] = [
        0,
        1,
        CAPACITY - 1,
        CAPACITY,
        CAPACITY + 1,
        3 * CAPACITY,
        5 * CAPACITY + 3,
    ];

    fn payload(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| index.to_le_bytes()[0] ^ 0x5a)
            .collect()
    }

    fn encode(index: u32, count: u32, data: &[u8]) -> Vec<u8> {
        wincode::serialize(&(
            HEADER.key,
            HEADER.version,
            ORIGIN.nonce,
            ORIGIN.seq,
            ORIGIN.horizon,
            STAMP,
            index,
            count,
            data.to_vec(),
        ))
        .unwrap()
    }

    #[test]
    fn view_bytes_decode_to_the_header_position_and_data_that_were_written() {
        for len in LENGTHS {
            let data = payload(len);
            let encoded = encode_chunks::<Toy>(&HEADER, &data, ORIGIN, STAMP);
            let pieces: Vec<&[u8]> = data
                .chunks(CAPACITY)
                .chain(data.is_empty().then_some(&[][..]))
                .collect();
            assert_eq!(encoded.len(), pieces.len(), "len {len}");
            for (index, (bytes, piece)) in encoded.iter().zip(pieces).enumerate() {
                let cell = Cell::<Toy>::decode(bytes).unwrap();
                assert_eq!(
                    (
                        *cell.header(),
                        cell.origin(),
                        cell.stamp(),
                        cell.index(),
                        cell.count(),
                        cell.data()
                    ),
                    (
                        HEADER,
                        ORIGIN,
                        STAMP,
                        index as u32,
                        encoded.len() as u32,
                        piece
                    ),
                    "len {len}"
                );
            }
        }
    }

    #[test]
    fn view_bytes_are_the_canonical_encoding() {
        for len in LENGTHS {
            let data = payload(len);
            for (index, (bytes, piece)) in encode_chunks::<Toy>(&HEADER, &data, ORIGIN, STAMP)
                .iter()
                .zip(
                    data.chunks(CAPACITY)
                        .chain(data.is_empty().then_some(&[][..])),
                )
                .enumerate()
            {
                let canonical = Toy {
                    key: HEADER.key,
                    version: HEADER.version,
                    lane_nonce: ORIGIN.nonce,
                    lane_seq: ORIGIN.seq,
                    lane_horizon: ORIGIN.horizon,
                    stamp: STAMP,
                    index: index as u32,
                    count: data.len().div_ceil(CAPACITY).max(1) as u32,
                    data: piece.to_vec(),
                };
                assert_eq!(bytes, &wincode::serialize(&canonical).unwrap(), "len {len}");
                let decoded: Toy = wincode::deserialize(bytes).unwrap();
                assert_eq!(wincode::serialize(&decoded).unwrap(), *bytes, "len {len}");
            }
        }
    }

    #[test]
    fn a_truncated_cell_is_an_error() {
        let bytes = encode_chunks::<Toy>(&HEADER, &payload(CAPACITY), ORIGIN, STAMP).remove(0);
        for cut in [1, 2, bytes.len() / 2, CAPACITY] {
            assert!(
                Cell::<Toy>::decode(&bytes[..bytes.len() - cut]).is_err(),
                "cut {cut}"
            );
        }
        assert!(Cell::<Toy>::decode(&[]).is_err());
    }

    #[test]
    fn an_over_long_cell_is_an_error() {
        assert!(Cell::<Toy>::decode(&encode(0, 1, &payload(CAPACITY))).is_ok());
        assert!(Cell::<Toy>::decode(&encode(0, 1, &payload(CAPACITY + 1))).is_err());
    }

    #[test]
    fn a_chunk_index_outside_its_count_is_an_error() {
        assert!(Cell::<Toy>::decode(&encode(2, 3, b"ok")).is_ok());
        assert!(Cell::<Toy>::decode(&encode(3, 3, b"no")).is_err());
        assert!(Cell::<Toy>::decode(&encode(0, 0, b"no")).is_err());
    }

    #[test]
    fn trailing_cell_padding_is_ignored() {
        let mut padded = encode_chunks::<Toy>(&HEADER, b"abc", ORIGIN, STAMP).remove(0);
        padded.resize(Toy::CELL_SIZE, 0xAA);
        assert_eq!(Cell::<Toy>::decode(&padded).unwrap().data(), b"abc");
    }

    fn copied<'m>(bytes: &[u8], copy: &'m mut CellCopy<Toy>) -> ReadResult<Cell<'m, Toy>> {
        // SAFETY: the slice is readable for its length and nothing writes it
        unsafe { Cell::copied(bytes.as_ptr(), bytes.len(), copy) }
    }

    fn parts<'m>(cell: &Cell<'m, Toy>) -> (ToyHeader, Origin, u64, u32, u32, &'m [u8]) {
        (
            *cell.header(),
            cell.origin(),
            cell.stamp(),
            cell.index(),
            cell.count(),
            cell.data(),
        )
    }

    #[test]
    fn a_cell_decoded_from_the_reader_s_copy_equals_the_cell_decoded_in_place() {
        for len in LENGTHS {
            for mut bytes in encode_chunks::<Toy>(&HEADER, &payload(len), ORIGIN, STAMP) {
                for padded in [bytes.len(), Toy::CELL_SIZE] {
                    bytes.resize(padded, 0xAA);
                    let mut copy = CellCopy::new();
                    let own = copied(&bytes, &mut copy).unwrap();
                    let in_place = Cell::<Toy>::decode(&bytes).unwrap();

                    assert_eq!(parts(&own), parts(&in_place), "len {len}");
                    let outside = !bytes.as_ptr_range().contains(&own.data().as_ptr());
                    assert!(outside || own.data().is_empty(), "len {len}");
                }
            }
        }
    }

    #[test]
    fn a_cell_copy_refuses_what_decoding_in_place_refuses() {
        let whole = encode_chunks::<Toy>(&HEADER, &payload(CAPACITY), ORIGIN, STAMP).remove(0);
        let refused = [
            encode(0, 1, &payload(CAPACITY + 1)),
            encode(3, 3, b"no"),
            whole[..whole.len() - 1].to_vec(),
            whole[..CellCopy::<Toy>::HEAD - 1].to_vec(),
            Vec::new(),
        ];
        for bytes in refused {
            let mut copy = CellCopy::new();
            assert!(Cell::<Toy>::decode(&bytes).is_err());
            assert!(copied(&bytes, &mut copy).is_err(), "{} bytes", bytes.len());
        }
    }

    #[test]
    fn a_cell_copy_reads_nothing_past_the_cell_size() {
        let mut bytes = encode_chunks::<Toy>(&HEADER, b"abc", ORIGIN, STAMP).remove(0);
        bytes.resize(Toy::CELL_SIZE, 0);
        let mut copy = CellCopy::<Toy>::new();

        // SAFETY: the claimed length is never read past the cell size, which the vector holds
        let cell = unsafe { Cell::copied(bytes.as_ptr(), usize::MAX, &mut copy) }.unwrap();

        assert_eq!(cell.data(), b"abc");
    }

    #[test]
    fn the_publisher_view_and_the_subscriber_event_share_one_schema() {
        assert_eq!(
            <ChunkView<Toy> as SchemaDynamic>::schema(),
            <Toy as SchemaDynamic>::schema()
        );
        assert_eq!(
            <ChunkView<Toy> as SchemaDynamic>::SERIALIZED_SIZE,
            <Toy as SchemaDynamic>::SERIALIZED_SIZE
        );
        assert_eq!(
            size_of::<<ChunkView<Toy> as CellEvent>::QueueCell>(),
            Toy::CELL_SIZE
        );
    }
}
