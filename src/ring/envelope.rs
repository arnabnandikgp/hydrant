use {
    super::{
        Assembled, Publishable, SweepClock, cell::CellTail, publishable::DATA_LENGTH_PREFIX_SIZE,
    },
    crate::{Event, journal::FrameMut},
    agave_event_system::{
        Event as CellEvent, stream_name,
        stream_name::StreamName,
        wincode::{SchemaWrite, TypeMeta, WriteResult, config::DefaultConfig, io::Writer},
        wincode_dynamic::{
            FieldDef, PrimitiveTy, RootSchema, Schema, SchemaDynamic, SerializedSize, Ty,
        },
    },
    std::{any::type_name, convert::Infallible, marker::PhantomData},
};

pub(crate) const CELL_BYTES: usize = 512;
const HEADER_FIELD: &str = "header";
const DATA_FIELD: &str = "data";
const TAIL_FIELDS: [(&str, PrimitiveTy); 6] = [
    ("lane_nonce", PrimitiveTy::U32),
    ("lane_seq", PrimitiveTy::U64),
    ("lane_horizon", PrimitiveTy::U64),
    ("stamp", PrimitiveTy::U64),
    ("index", PrimitiveTy::U32),
    ("count", PrimitiveTy::U32),
];

pub struct Envelope<E>(Infallible, PhantomData<E>);

const fn static_size(meta: TypeMeta) -> usize {
    match meta {
        TypeMeta::Static { size, .. } => size,
        TypeMeta::Dynamic => panic!("an event header must have a fixed wincode size"),
    }
}

const fn header_size<E: Event>() -> usize {
    static_size(<E as SchemaWrite<DefaultConfig>>::TYPE_META)
}

const fn fixed_size<E: Event>() -> usize {
    let fixed =
        header_size::<E>() + static_size(<CellTail as SchemaWrite<DefaultConfig>>::TYPE_META);
    assert!(
        fixed + DATA_LENGTH_PREFIX_SIZE < CELL_BYTES,
        "an event header must leave room for data in a cell"
    );
    fixed
}

fn field(name: &str, ty: Ty) -> FieldDef {
    FieldDef::new(name, ty, ty.size())
}

impl<E: Event> SchemaDynamic for Envelope<E> {
    const SERIALIZED_SIZE: SerializedSize = SerializedSize::Dynamic(fixed_size::<E>());

    fn schema() -> RootSchema {
        let header = Ty::Array {
            ty: PrimitiveTy::U8,
            len: header_size::<E>(),
        };
        let fields = [field(HEADER_FIELD, header)]
            .into_iter()
            .chain(TAIL_FIELDS.map(|(name, ty)| field(name, Ty::PrimitiveTy(ty))))
            .chain([field(DATA_FIELD, Ty::Vec(PrimitiveTy::U8))])
            .collect();
        RootSchema::Struct(Schema::new(type_name::<E>(), fields, None))
    }
}

// SAFETY: an envelope holds `Infallible`, so it is never constructed and neither function can run
unsafe impl<E: 'static> SchemaWrite<DefaultConfig> for Envelope<E> {
    type Src = Self;

    fn size_of(src: &Self) -> WriteResult<usize> {
        match src.0 {}
    }

    fn write(_: impl Writer, src: &Self) -> WriteResult<()> {
        match src.0 {}
    }
}

impl<E: Event> CellEvent for Envelope<E> {
    type QueueCell = [u8; CELL_BYTES];
}

impl<E: Event> Publishable for Envelope<E> {
    type Header = E;
    type Wire = E;
    const STREAM: StreamName = stream_name!(E::STREAM);
    const MAX_PAYLOAD: usize = E::MAX_PAYLOAD;

    fn wire(header: &E) -> E {
        *header
    }

    fn position(header: &E) -> u64 {
        header.position()
    }
}

impl<E: Event> Assembled for Envelope<E> {
    type Meta = E;

    fn unwire(wire: E) -> E {
        wire
    }

    fn seal(header: &E, _: u64, _: &mut FrameMut<'_>, _: &SweepClock) -> E {
        *header
    }

    fn precedes(_: &E, _: &E) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::ring::{
            Cell, Origin, encode_chunks,
            toy::{NOTE_MAX_PAYLOAD, Note},
        },
        agave_event_system::wincode_dynamic::Value,
    };

    const NOTE: Note = Note { id: 7, lane: 1 };
    const CAPACITY: usize = Envelope::<Note>::CHUNK_CAPACITY;

    fn cells(data: &[u8]) -> Vec<Vec<u8>> {
        encode_chunks::<Envelope<Note>>(&NOTE, data, Origin::default(), 0)
    }

    #[test]
    fn a_payload_of_one_chunk_capacity_fills_exactly_one_cell() {
        let full = cells(&[0; CAPACITY]);
        assert_eq!(full.len(), 1);
        assert_eq!(full[0].len(), CELL_BYTES);
        assert_eq!(cells(&[0; CAPACITY + 1]).len(), 2);
    }

    #[test]
    fn an_envelope_carries_its_header_and_data_through_a_cell() {
        let data = [9; NOTE_MAX_PAYLOAD];
        let encoded = cells(&data);
        let cell = Cell::<Envelope<Note>>::decode(&encoded[0]).unwrap();
        assert_eq!((*cell.header(), cell.data()), (NOTE, &data[..]));
    }

    #[test]
    fn the_schema_of_an_envelope_decodes_its_cells_field_by_field() {
        let encoded = cells(b"data");
        let schema = Envelope::<Note>::schema();
        let fields: Vec<_> = schema
            .decoder()
            .fields(&encoded[0][..])
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let names: Vec<_> = fields.iter().map(|field| field.name()).collect();
        let tail = TAIL_FIELDS.map(|(name, _)| name);
        assert_eq!(names[0], HEADER_FIELD);
        assert_eq!(names[1..=tail.len()], tail);
        assert_eq!(names.last(), Some(&DATA_FIELD));
        assert!(
            matches!(fields.last().unwrap().value(), Value::Bytes(bytes) if bytes[..] == b"data"[..])
        );
    }
}
