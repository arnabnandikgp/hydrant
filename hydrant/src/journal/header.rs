use {
    super::{
        record::Ended,
        region::{CONTROL_BYTES, HEADER_BYTES, Plan, Region},
    },
    std::{
        collections::hash_map::RandomState,
        hash::BuildHasher,
        mem::{align_of, offset_of, size_of},
        ops::Deref,
        process, ptr,
        ptr::NonNull,
        sync::atomic::{
            AtomicU32, AtomicU64,
            Ordering::{Acquire, Relaxed},
        },
    },
};

pub(super) const MAGIC: u64 = u64::from_le_bytes(*b"HYDRJRNL");
pub(super) const VERSION: u32 = 3;
pub(super) const SOURCE_EXHAUSTED: u32 = 0;
pub(super) const SHUTDOWN: u32 = 1;
const GENERATION_PAD: usize = 4;
const HEAD_LINE_PAD: usize = 56;
const FLOOR_PAD: usize = 36;
const EXTENSION_BYTES: usize = 256;
const REST_BYTES: usize = 4096 - 0x200;

#[repr(C, align(4096))]
pub(crate) struct Header {
    pub(super) magic: u64,
    pub(super) version: u32,
    pub(super) record_bytes: u32,
    pub(super) schema: u64,
    pub(super) shift: u32,
    pub(super) pool: u32,
    pub(super) table_len: u32,
    pid: u32,
    pub(super) segment_bytes: u64,
    pub(super) control_len: u64,
    pub(super) file_len: u64,
    pub(super) table_at: u64,
    pub(super) horizons_at: u64,
    pub(super) heads_at: u64,
    pub(super) segments_at: u64,
    pub(super) large_at: u64,
    octave_bytes: u64,
    pub(super) octaves: u32,
    pad_to_generation: [u8; GENERATION_PAD],
    /// What tells this journal from every other one, of this process or another: drawn once, never zero, and carried by the bell made for it.
    pub(super) generation: u64,
    pub(super) head: AtomicU64,
    pad_to_tail: [u8; HEAD_LINE_PAD],
    pub(super) tail: AtomicU64,
    pub(super) complete_from: AtomicU64,
    reserved_resume: u64,
    pub(super) ended: AtomicU32,
    pad_to_extension: [u8; FLOOR_PAD],
    extension: [u8; EXTENSION_BYTES],
    rest: [u8; REST_BYTES],
}

#[derive(Clone, Copy)]
pub(crate) struct Control(NonNull<Header>);

// SAFETY: the header holds atomics and words written once before the journal is shared
unsafe impl Send for Control {}
// SAFETY: the header holds atomics and words written once before the journal is shared
unsafe impl Sync for Control {}

impl Header {
    pub(super) fn new(plan: &Plan, shift: u32, record_bytes: usize, schema: u64) -> Self {
        static DRAWN: AtomicU64 = AtomicU64::new(0);
        let drawn = (process::id(), DRAWN.fetch_add(1, Relaxed));
        Self {
            magic: MAGIC,
            version: VERSION,
            record_bytes: record_bytes as u32,
            schema,
            shift,
            pool: plan.pool as u32,
            table_len: plan.table_len as u32,
            pid: process::id(),
            segment_bytes: plan.segment_bytes as u64,
            control_len: CONTROL_BYTES as u64,
            file_len: plan.file_len as u64,
            table_at: plan.table_at as u64,
            horizons_at: plan.horizons_at as u64,
            heads_at: plan.heads_at as u64,
            segments_at: plan.segments_at as u64,
            large_at: plan.octaves.map_or(0, |_| plan.large_at as u64),
            octave_bytes: plan.octaves.map_or(0, |octaves| octaves.bytes as u64),
            octaves: plan.octaves.map_or(0, |octaves| octaves.count as u32),
            pad_to_generation: [0; GENERATION_PAD],
            generation: RandomState::new().hash_one(drawn).max(1),
            head: AtomicU64::new(0),
            pad_to_tail: [0; HEAD_LINE_PAD],
            tail: AtomicU64::new(0),
            complete_from: AtomicU64::new(0),
            reserved_resume: 0,
            ended: AtomicU32::new(SOURCE_EXHAUSTED),
            pad_to_extension: [0; FLOOR_PAD],
            extension: [0; EXTENSION_BYTES],
            rest: [0; REST_BYTES],
        }
    }

    #[inline]
    pub(super) fn complete_from(&self) -> Option<u64> {
        match self.complete_from.load(Acquire) {
            0 => None,
            complete_from => Some(complete_from),
        }
    }

    #[inline]
    pub(super) fn ended(&self) -> Ended {
        match self.ended.load(Relaxed) {
            SHUTDOWN => Ended::Shutdown,
            _ => Ended::SourceExhausted,
        }
    }

    pub(super) fn set_ended(&self, ended: Ended) {
        let code = match ended {
            Ended::SourceExhausted => SOURCE_EXHAUSTED,
            Ended::Shutdown => SHUTDOWN,
        };
        self.ended.store(code, Relaxed);
    }
}

impl Control {
    pub(super) fn init(region: &Region, header: Header) -> Self {
        let at = region.at(0).cast::<Header>();
        // SAFETY: the region is fresh, page aligned and at least a header long, and nothing else refers to it yet
        unsafe { ptr::write(at.as_ptr(), header) };
        Self(at)
    }
}

impl Deref for Control {
    type Target = Header;

    fn deref(&self) -> &Header {
        // SAFETY: `init` wrote the header, and the region holding it outlives the journal that owns this control
        unsafe { self.0.as_ref() }
    }
}

const _: () = {
    assert!(size_of::<Header>() == 4096 && align_of::<Header>() == 4096);
    assert!(offset_of!(Header, magic) == 0x000);
    assert!(offset_of!(Header, version) == 0x008);
    assert!(offset_of!(Header, record_bytes) == 0x00C);
    assert!(offset_of!(Header, schema) == 0x010);
    assert!(offset_of!(Header, shift) == 0x018);
    assert!(offset_of!(Header, pool) == 0x01C);
    assert!(offset_of!(Header, table_len) == 0x020);
    assert!(offset_of!(Header, pid) == 0x024);
    assert!(offset_of!(Header, segment_bytes) == 0x028);
    assert!(offset_of!(Header, control_len) == 0x030);
    assert!(offset_of!(Header, file_len) == 0x038);
    assert!(offset_of!(Header, table_at) == 0x040);
    assert!(offset_of!(Header, horizons_at) == 0x048);
    assert!(offset_of!(Header, heads_at) == 0x050);
    assert!(offset_of!(Header, segments_at) == 0x058);
    assert!(offset_of!(Header, large_at) == 0x060);
    assert!(offset_of!(Header, octave_bytes) == 0x068);
    assert!(offset_of!(Header, octaves) == 0x070);
    assert!(offset_of!(Header, generation) == 0x078);
    assert!(offset_of!(Header, head) == 0x080);
    assert!(offset_of!(Header, tail) == 0x0C0);
    assert!(offset_of!(Header, complete_from) == 0x0C8);
    assert!(offset_of!(Header, reserved_resume) == 0x0D0);
    assert!(offset_of!(Header, ended) == 0x0D8);
    assert!(offset_of!(Header, extension) == 0x100);
    assert!(offset_of!(Header, extension) + EXTENSION_BYTES == 0x200);
    assert!(offset_of!(Header, rest) == 0x200);
    assert!(HEADER_BYTES == size_of::<Header>());
};

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::journal::{Opened, open_tiny},
    };

    const SEGMENT: usize = 4096;
    const POOL: usize = 6;

    fn bytes_of(header: &Header) -> &[u8] {
        // SAFETY: the header is initialised, and every byte of it is a field or an explicit pad, as the size assertion pins
        unsafe { std::slice::from_raw_parts(ptr::from_ref(header).cast(), size_of::<Header>()) }
    }

    fn word(bytes: &[u8], at: usize) -> u64 {
        u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
    }

    #[test]
    fn a_fresh_journal_has_the_documented_header_bytes_and_zero_everywhere_else() {
        let Opened {
            observer,
            writer: _writer,
            ports: _ports,
        } = open_tiny::<[u64; 10]>(SEGMENT, POOL, 1);
        let header = &*observer.journal.control;
        let bytes = bytes_of(header);

        assert_eq!(&bytes[..8], b"HYDRJRNL");
        assert_eq!(word(bytes, 0x00C) & u64::from(u32::MAX), 128);
        assert_eq!(word(bytes, 0x01C) & u64::from(u32::MAX), POOL as u64);
        assert_eq!(word(bytes, 0x030), CONTROL_BYTES as u64);
        assert_eq!(word(bytes, 0x038), (CONTROL_BYTES + POOL * SEGMENT) as u64);
        assert_eq!(word(bytes, 0x058), CONTROL_BYTES as u64);
        for zero in [
            0x010, 0x060, 0x068, 0x070, 0x080, 0x0C0, 0x0C8, 0x0D0, 0x0D8,
        ] {
            assert_eq!(word(bytes, zero) & u64::from(u32::MAX), 0, "{zero:#x}");
        }
        assert_eq!(word(bytes, 0x074) & u64::from(u32::MAX), 0);
        assert_ne!(word(bytes, 0x078), 0);
        assert!(bytes[0x100..].iter().all(|byte| *byte == 0));
        assert!(bytes[0x0DC..0x100].iter().all(|byte| *byte == 0));
    }
}
