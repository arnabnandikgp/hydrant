use {
    super::{
        cell::{CellTail, Origin},
        publishable::Publishable,
    },
    agave_event_system::{
        Event,
        wincode::{SchemaWrite, WriteResult, config::DefaultConfig, io::Writer, len::SeqLen},
        wincode_dynamic::{RootSchema, SchemaDynamic, SerializedSize},
    },
};

pub struct ChunkView<E: Publishable> {
    header: *const E::Header,
    data: *const [u8],
    tail: CellTail,
}

// SAFETY: views are dereferenced only inside the `Lane::publish` call that created them
unsafe impl<E: Publishable> Send for ChunkView<E> {}

impl<E: Publishable> ChunkView<E> {
    pub(super) fn split<'a>(
        header: &'a E::Header,
        data: &'a [u8],
        origin: Origin,
        stamp: u64,
    ) -> impl Iterator<Item = Self> + 'a {
        let capacity = E::CHUNK_CAPACITY;
        let count = u32::try_from(E::chunks_for(data.len()))
            .expect("payload is bounded by the ring capacity");
        data.chunks(capacity)
            .chain(data.is_empty().then_some(&[][..]))
            .zip(0..)
            .map(move |(piece, index)| Self {
                header,
                data: piece,
                tail: CellTail {
                    origin,
                    stamp,
                    index,
                    count,
                },
            })
    }

    fn parts(&self) -> (E::Wire, &[u8]) {
        // SAFETY: `split` borrows from `publish` arguments that outlive every view it hands out
        let (header, data) = unsafe { (&*self.header, &*self.data) };
        (E::wire(header), data)
    }
}

/// The cells [`Lane::publish`](super::Lane::publish) would send for this update, each as the bytes the ring holds, for capture files and tests.
pub fn encode_chunks<E: Publishable>(
    header: &E::Header,
    data: &[u8],
    origin: Origin,
    stamp: u64,
) -> Vec<Vec<u8>> {
    ChunkView::<E>::split(header, data, origin, stamp)
        .map(|view| agave_event_system::wincode::serialize(&view).expect("chunk fits its cell"))
        .collect()
}

impl<E: Publishable> SchemaDynamic for ChunkView<E> {
    const SERIALIZED_SIZE: SerializedSize = E::SERIALIZED_SIZE;

    fn schema() -> RootSchema {
        E::schema()
    }
}

// SAFETY: `size_of` sums exactly the byte counts that `write` emits, field by field
unsafe impl<E: Publishable> SchemaWrite<DefaultConfig> for ChunkView<E> {
    type Src = Self;

    fn size_of(src: &Self) -> WriteResult<usize> {
        let (wire, data) = src.parts();
        Ok(<E::Wire as SchemaWrite<DefaultConfig>>::size_of(&wire)?
            + <CellTail as SchemaWrite<DefaultConfig>>::size_of(&src.tail)?
            + <u64 as SeqLen<DefaultConfig>>::write_bytes_needed(data.len())?
            + data.len())
    }

    fn write(mut writer: impl Writer, src: &Self) -> WriteResult<()> {
        let (wire, data) = src.parts();
        <E::Wire as SchemaWrite<DefaultConfig>>::write(writer.by_ref(), &wire)?;
        <CellTail as SchemaWrite<DefaultConfig>>::write(writer.by_ref(), &src.tail)?;
        <u64 as SeqLen<DefaultConfig>>::write(writer.by_ref(), data.len())?;
        writer.write(data)?;
        Ok(())
    }
}

impl<E: Publishable> Event for ChunkView<E> {
    type QueueCell = E::QueueCell;
}
