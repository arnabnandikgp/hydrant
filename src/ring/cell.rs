use {
    super::publishable::Assembled,
    agave_event_system::{
        subscriber::{StreamMessage, Typed},
        wincode::{
            self, ReadError, ReadResult, SchemaRead, SchemaWrite,
            config::DefaultConfig,
            io::{Reader, read_size_limit},
            len::SeqLen,
        },
    },
    std::mem::MaybeUninit,
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, SchemaRead, SchemaWrite)]
#[wincode(crate = "agave_event_system::wincode")]
pub struct Origin {
    pub nonce: u32,
    pub seq: u64,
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

pub struct Cell<'m, E: Assembled> {
    header: E::Header,
    tail: CellTail,
    data: &'m [u8],
}

// SAFETY: `dst` is written exactly when `Ok(())` is returned
unsafe impl<'de, E: Assembled> SchemaRead<'de, DefaultConfig> for Cell<'de, E> {
    type Dst = Self;

    fn read(mut reader: impl Reader<'de>, dst: &mut MaybeUninit<Self>) -> ReadResult<()> {
        let wire = <E::Wire as SchemaRead<'de, DefaultConfig>>::get(reader.by_ref())?;
        let tail = <CellTail as SchemaRead<'de, DefaultConfig>>::get(reader.by_ref())?.check()?;
        let header = E::unwire(wire, tail.stamp);
        let len = <u64 as SeqLen<DefaultConfig>>::read(reader.by_ref())?;
        if len > E::CHUNK_CAPACITY {
            return Err(read_size_limit(len).into());
        }
        let data = reader.take_borrowed(len)?;
        dst.write(Self { header, tail, data });
        Ok(())
    }
}

impl<'m, E: Assembled> Cell<'m, E> {
    pub fn decode(bytes: &'m [u8]) -> ReadResult<Self> {
        wincode::deserialize(bytes)
    }

    pub(super) fn from_message(message: &'m StreamMessage<'_, Typed<E>>) -> ReadResult<Self> {
        Self::decode(message.payload())
    }

    pub fn header(&self) -> &E::Header {
        &self.header
    }

    pub fn origin(&self) -> Origin {
        self.tail.origin
    }

    pub fn stamp(&self) -> u64 {
        self.tail.stamp
    }

    pub fn index(&self) -> u32 {
        self.tail.index
    }

    pub fn count(&self) -> u32 {
        self.tail.count
    }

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
