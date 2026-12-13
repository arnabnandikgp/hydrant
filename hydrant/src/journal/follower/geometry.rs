use {
    super::{
        AttachError, Why,
        transport::{Transport, Width},
    },
    crate::journal::{
        header::{self, MAGIC, VERSION},
        large::SMALLEST_CLASS,
        region::{CONTROL_BYTES, SegmentHead},
    },
    std::{
        mem::{offset_of, size_of},
        ops::Range,
        sync::atomic::{AtomicU32, AtomicU64},
    },
};

pub(super) const MAGIC_AT: usize = offset_of!(header::Header, magic);
pub(super) const VERSION_AT: usize = offset_of!(header::Header, version);
pub(super) const RECORD_BYTES_AT: usize = offset_of!(header::Header, record_bytes);
pub(super) const SCHEMA_AT: usize = offset_of!(header::Header, schema);
pub(super) const SHIFT_AT: usize = offset_of!(header::Header, shift);
pub(super) const POOL_AT: usize = offset_of!(header::Header, pool);
pub(super) const TABLE_LEN_AT: usize = offset_of!(header::Header, table_len);
pub(super) const SEGMENT_BYTES_AT: usize = offset_of!(header::Header, segment_bytes);
pub(super) const CONTROL_LEN_AT: usize = offset_of!(header::Header, control_len);
pub(super) const FILE_LEN_AT: usize = offset_of!(header::Header, file_len);
pub(super) const TABLE_AT_AT: usize = offset_of!(header::Header, table_at);
pub(super) const HORIZONS_AT_AT: usize = offset_of!(header::Header, horizons_at);
pub(super) const HEADS_AT_AT: usize = offset_of!(header::Header, heads_at);
pub(super) const SEGMENTS_AT_AT: usize = offset_of!(header::Header, segments_at);
pub(super) const LARGE_AT_AT: usize = offset_of!(header::Header, large_at);
pub(super) const OCTAVES_AT: usize = offset_of!(header::Header, octaves);
pub(super) const GENERATION_AT: usize = offset_of!(header::Header, generation);
pub(super) const HEAD_AT: usize = offset_of!(header::Header, head);
pub(super) const TAIL_AT: usize = offset_of!(header::Header, tail);
pub(super) const COMPLETE_FROM_AT: usize = offset_of!(header::Header, complete_from);
pub(super) const ENDED_AT: usize = offset_of!(header::Header, ended);
pub(super) const TABLE_ENTRY_BYTES: usize = size_of::<AtomicU32>();
pub(super) const HORIZON_ENTRY_BYTES: usize = size_of::<AtomicU64>();
pub(super) const HEAD_ENTRY_BYTES: usize = size_of::<SegmentHead>();
pub(super) const NUMBER_IN_HEAD: usize = offset_of!(SegmentHead, number);
pub(super) const SEALED_IN_HEAD: usize = offset_of!(SegmentHead, sealed);
const MAX_SHIFT: u32 = 31;

pub(super) struct Geometry {
    pub(super) shift: u32,
    pub(super) pool: usize,
    pub(super) table_len: u64,
    pub(super) segment_bytes: u64,
    pub(super) record_bytes: u64,
    pub(super) table_at: usize,
    pub(super) horizons_at: usize,
    pub(super) heads_at: usize,
    pub(super) segments_at: u64,
    pub(super) large: Option<Range<u64>>,
    pub(super) large_slot: u64,
    pub(super) generation: u64,
}

struct Header<'t, T> {
    transport: &'t T,
}

impl<T: Transport> Header<'_, T> {
    fn whole(&self, at: usize) -> u64 {
        self.transport.load(at, Width::Whole)
    }

    fn half(&self, at: usize) -> u64 {
        self.transport.load(at, Width::Half)
    }
}

fn array_at(at: u64, entries: u64, entry_bytes: usize, bound: u64) -> Option<usize> {
    let end = at.checked_add(entries.checked_mul(entry_bytes as u64)?)?;
    (at.is_multiple_of(entry_bytes as u64) && end <= bound).then_some(at as usize)
}

impl Geometry {
    pub(super) fn read<T: Transport>(
        transport: &T,
        schema: u64,
        record_bytes: usize,
    ) -> Result<Self, AttachError> {
        let header = Header { transport };
        let checks = [
            (header.whole(MAGIC_AT) == MAGIC, Why::Magic),
            (header.half(VERSION_AT) == u64::from(VERSION), Why::Version),
            (header.whole(SCHEMA_AT) == schema, Why::Schema),
            (
                header.half(RECORD_BYTES_AT) == record_bytes as u64,
                Why::RecordSize,
            ),
        ];
        if let Some((_, why)) = checks.iter().find(|(held, _)| !held) {
            return Err(AttachError::Mismatch(*why));
        }
        Self::shaped(&header, record_bytes as u64).ok_or(AttachError::Mismatch(Why::Layout))
    }

    fn shaped<T: Transport>(header: &Header<'_, T>, record_bytes: u64) -> Option<Self> {
        let shift = u32::try_from(header.half(SHIFT_AT)).ok()?;
        let (pool, table_len) = (header.half(POOL_AT), header.half(TABLE_LEN_AT));
        let (segment_bytes, file_len) = (header.whole(SEGMENT_BYTES_AT), header.whole(FILE_LEN_AT));
        let control_len = header.whole(CONTROL_LEN_AT);
        let segments_at = header.whole(SEGMENTS_AT_AT);
        let roomy = shift <= MAX_SHIFT && record_bytes.checked_shl(shift)? <= segment_bytes;
        let counted =
            pool > 0 && table_len.is_power_of_two() && control_len <= CONTROL_BYTES as u64;
        let segments_end = segments_at.checked_add(pool.checked_mul(segment_bytes)?)?;
        let placed = segments_at >= control_len && segments_end <= file_len;
        if !(roomy && counted && placed) {
            return None;
        }
        Some(Self {
            shift,
            pool: usize::try_from(pool).ok()?,
            table_len,
            segment_bytes,
            record_bytes,
            table_at: array_at(
                header.whole(TABLE_AT_AT),
                table_len,
                TABLE_ENTRY_BYTES,
                control_len,
            )?,
            horizons_at: array_at(
                header.whole(HORIZONS_AT_AT),
                table_len,
                HORIZON_ENTRY_BYTES,
                control_len,
            )?,
            heads_at: array_at(
                header.whole(HEADS_AT_AT),
                pool,
                HEAD_ENTRY_BYTES,
                control_len,
            )?,
            segments_at,
            large: Self::large_area(header, segments_end, file_len),
            large_slot: Self::largest_slot(header),
            generation: header.whole(GENERATION_AT),
        })
    }

    fn large_area<T: Transport>(
        header: &Header<'_, T>,
        segments_end: u64,
        file_len: u64,
    ) -> Option<Range<u64>> {
        let large_at = header.whole(LARGE_AT_AT);
        let present = header.half(OCTAVES_AT) > 0 && (segments_end..file_len).contains(&large_at);
        present.then_some(large_at..file_len)
    }

    fn largest_slot<T: Transport>(header: &Header<'_, T>) -> u64 {
        let octaves = header.half(OCTAVES_AT).saturating_sub(1);
        u32::try_from(octaves)
            .ok()
            .and_then(|octave| (SMALLEST_CLASS as u64).checked_shl(octave))
            .unwrap_or(0)
    }

    pub(super) fn mask(&self) -> u64 {
        (1u64 << self.shift) - 1
    }

    pub(super) fn capacity(&self) -> u64 {
        1 << self.shift
    }

    pub(super) fn segment_at(&self, slot: usize) -> u64 {
        self.segments_at + slot as u64 * self.segment_bytes
    }

    pub(super) fn table_entry(&self, number: u64) -> usize {
        self.table_at + (number % self.table_len) as usize * TABLE_ENTRY_BYTES
    }

    pub(super) fn horizon_entry(&self, number: u64) -> usize {
        self.horizons_at + (number % self.table_len) as usize * HORIZON_ENTRY_BYTES
    }

    pub(super) fn head_of(&self, slot: usize) -> usize {
        self.heads_at + slot * HEAD_ENTRY_BYTES
    }
}
