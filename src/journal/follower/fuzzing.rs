//! Images of small journals for the `journal_follower` fuzz target, which corrupts them under a follower. It is built only with the `fuzzing` feature and is no part of the library's interface.

use {
    super::{
        AttachError, Follower, Parked,
        geometry::{
            FILE_LEN_AT, HEAD_ENTRY_BYTES, HEADS_AT_AT, HORIZON_ENTRY_BYTES, HORIZONS_AT_AT,
            LARGE_AT_AT, OCTAVES_AT, POOL_AT, SEGMENT_BYTES_AT, SEGMENTS_AT_AT, TABLE_AT_AT,
            TABLE_ENTRY_BYTES, TABLE_LEN_AT,
        },
        transport::{Spare, Transport, Width},
    },
    crate::{
        journal::{
            Cause, Ended, Lost, Observer, Opened, SweepStats, Writer, open_tiny,
            record::{LARGE, Payload, Record},
            region::CONTROL_BYTES,
        },
        racy::atomic_copy_relaxed,
    },
    std::{
        cell::{Cell, RefCell},
        io,
        mem::offset_of,
        ops::Range,
        rc::Rc,
    },
};

/// The schema tag the images are shared under.
pub const SCHEMA: u64 = 0;
/// The length in bytes of the large payload of [`Shape::Large`].
pub const LARGE_LEN: usize = 5000;
const SEGMENT: usize = 4096;
const POOL: usize = 8;
const PORTS: usize = 1;
const HEADER_WORDS: usize = 0x100;
const LARGE_AREA: usize = 4 * LARGE_LEN;
const FEW: [usize; 6] = [0, 20, 20, 300, 1500, 20];
const AFTER_THE_GAP: [usize; 2] = [20, 700];
const FLOOD: usize = 16 * SEGMENT / 128;
const AFTER_THE_FLOOD: [usize; 3] = [20, 300, 20];
const DROPPED: Cause = Cause::Dropped { lane: 1, events: 2 };
const WHOLE: usize = size_of::<u64>();
const HALF: usize = size_of::<u32>();
const PAYLOAD_AT: usize = offset_of!(Record<u64>, payload);
const PAYLOAD_TAG_AT: usize = PAYLOAD_AT + offset_of!(Payload, tag);
const PAYLOAD_LEN_AT: usize = PAYLOAD_AT + offset_of!(Payload, len);
const PAYLOAD_PLACE_AT: usize = PAYLOAD_AT + offset_of!(Payload, at);

/// What the journal behind an image held when its bytes were taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    /// A few events of several lengths around one gap, all still kept.
    Few,
    /// More small events than the journal keeps, so its first segments were evicted and reused.
    Wrapped,
    /// As `Few`, closed by its writer.
    Closed,
    /// As `Few`, with the payload of the first record moved to a large area appended to the file.
    Large,
}

impl Shape {
    /// Every shape.
    pub const ALL: [Self; 4] = [Self::Few, Self::Wrapped, Self::Closed, Self::Large];
}

/// The byte every payload of the event with this meta is filled with.
pub fn fill(id: u64) -> u8 {
    (id % 251) as u8 + 1
}

#[derive(Clone, Copy)]
struct Patch {
    at: usize,
    bytes: [u8; WHOLE],
    len: usize,
}

struct Armed {
    after: u32,
    patch: Patch,
}

struct State {
    bytes: RefCell<Vec<u8>>,
    undo: RefCell<Vec<Patch>>,
    armed: RefCell<Vec<Armed>>,
    bound: Cell<u64>,
    areas: Vec<Range<usize>>,
}

/// The bytes of a small journal's file, served to a follower through a transport that checks every access against the contract and that the caller corrupts at will.
#[derive(Clone)]
pub struct Image(Rc<State>);

struct Filler {
    writer: Writer<u64>,
    next: u64,
}

impl Filler {
    fn put(&mut self, lens: &[usize]) {
        for len in lens {
            let id = self.next;
            self.next += 1;
            self.writer.put(&vec![fill(id); *len], id, id + 1);
        }
    }

    fn publish(&mut self) {
        self.writer.end_sweep(SweepStats::default());
    }

    fn few(&mut self) {
        self.put(&FEW);
        self.writer.gap(DROPPED, Lost::AtMost(self.next));
        self.put(&AFTER_THE_GAP);
        self.publish();
    }

    fn wrapped(&mut self) {
        for _ in 0..FLOOD {
            self.put(&[0]);
        }
        self.put(&AFTER_THE_FLOOD);
        self.publish();
    }
}

fn snapshot(observer: &Observer<u64>) -> Vec<u8> {
    let region = &observer.journal.layout.region;
    // SAFETY: the header starts the region, and its length word is aligned and was written once when the region was laid out
    let len = unsafe { region.at(FILE_LEN_AT).cast::<u64>().read() } as usize;
    let mut bytes = Vec::<u8>::with_capacity(len);
    // SAFETY: the region is one mapping of `len` bytes, its only writer is on this thread and is not writing, and the vector has room for `len` bytes and is no part of the region
    unsafe { atomic_copy_relaxed(region.at(0).as_ptr(), bytes.as_mut_ptr().cast(), len) };
    // SAFETY: the copy wrote the first `len` bytes, each one loaded in assembly: a load gives a value even for the padding of a record, which the writer left unwritten and a slice of bytes could not be made over
    unsafe { bytes.set_len(len) };
    bytes
}

fn whole(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + WHOLE].try_into().unwrap_or_default())
}

fn half(bytes: &[u8], at: usize) -> u64 {
    u64::from(u32::from_le_bytes(
        bytes[at..at + HALF].try_into().unwrap_or_default(),
    ))
}

fn with_a_large_payload(bytes: &mut Vec<u8>) {
    let end = bytes.len();
    bytes[LARGE_AT_AT..LARGE_AT_AT + WHOLE].copy_from_slice(&(end as u64).to_le_bytes());
    bytes[OCTAVES_AT..OCTAVES_AT + HALF].copy_from_slice(&1u32.to_le_bytes());
    bytes[FILE_LEN_AT..FILE_LEN_AT + WHOLE]
        .copy_from_slice(&((end + LARGE_AREA) as u64).to_le_bytes());
    bytes.resize(end + LARGE_AREA, 0);
    bytes[end..end + LARGE_LEN].fill(fill(0));
    let slot = half(bytes, whole(bytes, TABLE_AT_AT) as usize) as usize;
    let record = whole(bytes, SEGMENTS_AT_AT) as usize + slot * SEGMENT;
    bytes[record + PAYLOAD_TAG_AT..][..HALF].copy_from_slice(&LARGE.to_le_bytes());
    bytes[record + PAYLOAD_LEN_AT..][..HALF].copy_from_slice(&(LARGE_LEN as u32).to_le_bytes());
    bytes[record + PAYLOAD_PLACE_AT..][..WHOLE].copy_from_slice(&(end as u64).to_le_bytes());
}

fn areas(bytes: &[u8]) -> Vec<Range<usize>> {
    let at = |word: usize| whole(bytes, word) as usize;
    let (pool, table_len) = (
        half(bytes, POOL_AT) as usize,
        half(bytes, TABLE_LEN_AT) as usize,
    );
    let (table, horizons, heads) = (at(TABLE_AT_AT), at(HORIZONS_AT_AT), at(HEADS_AT_AT));
    let segments = at(SEGMENTS_AT_AT);
    let segments_end = segments + pool * at(SEGMENT_BYTES_AT);
    let mut areas = vec![
        0..HEADER_WORDS,
        table..table + table_len * TABLE_ENTRY_BYTES,
        horizons..horizons + table_len * HORIZON_ENTRY_BYTES,
        heads..heads + pool * HEAD_ENTRY_BYTES,
        segments..segments_end,
    ];
    if bytes.len() > segments_end {
        areas.push(segments_end..bytes.len());
    }
    areas
}

impl Image {
    /// The file of a journal of the shape, as its writer left it.
    pub fn written(shape: Shape) -> Self {
        let Opened {
            writer,
            observer,
            ports: _ports,
        } = open_tiny::<u64>(SEGMENT, POOL, PORTS);
        let mut filler = Filler { writer, next: 0 };
        match shape {
            Shape::Wrapped => filler.wrapped(),
            Shape::Few | Shape::Closed | Shape::Large => filler.few(),
        }
        if shape == Shape::Closed {
            filler.writer.close(Ended::Shutdown);
        }
        let mut bytes = snapshot(&observer);
        if shape == Shape::Large {
            with_a_large_payload(&mut bytes);
        }
        Self(Rc::new(State {
            areas: areas(&bytes),
            bytes: RefCell::new(bytes),
            undo: RefCell::default(),
            armed: RefCell::default(),
            bound: Cell::new(0),
        }))
    }

    /// A follower of the image as it is now, at its head or at the cursor given.
    pub fn follow(&self, cursor: Option<u64>) -> Result<Follower<u64, Self>, AttachError> {
        let mut follower = Follower::over(self.clone(), SCHEMA)?;
        if let Some(cursor) = cursor {
            follower.cursor = cursor;
        }
        Ok(follower)
    }

    /// Overwrites up to eight bytes of one area of the file: the header, the table, the horizons, the segment heads, the segments, then the large area when there is one.
    pub fn patch(&self, area: usize, offset: usize, bytes: &[u8]) {
        self.0.apply(self.0.patch_of(area, offset, bytes));
    }

    /// As `patch`, once the follower has made that many more loads and copies.
    pub fn patch_after(&self, operations: u32, area: usize, offset: usize, bytes: &[u8]) {
        let patch = self.0.patch_of(area, offset, bytes);
        self.0.armed.borrow_mut().push(Armed {
            after: operations,
            patch,
        });
    }

    /// Undoes every patch, applied or pending.
    pub fn restore(&self) {
        self.0.armed.borrow_mut().clear();
        let mut bytes = self.0.bytes.borrow_mut();
        for patch in self.0.undo.borrow_mut().drain(..).rev() {
            bytes[patch.at..patch.at + patch.len].copy_from_slice(&patch.bytes[..patch.len]);
        }
    }
}

impl State {
    fn patch_of(&self, area: usize, offset: usize, bytes: &[u8]) -> Patch {
        let area = &self.areas[area % self.areas.len()];
        let at = area.start + offset % area.len();
        let len = bytes.len().min(WHOLE).min(area.end - at);
        let mut patch = Patch {
            at,
            bytes: [0; WHOLE],
            len,
        };
        patch.bytes[..len].copy_from_slice(&bytes[..len]);
        patch
    }

    fn apply(&self, patch: Patch) {
        let mut bytes = self.bytes.borrow_mut();
        let target = &mut bytes[patch.at..patch.at + patch.len];
        let mut old = patch;
        old.bytes[..patch.len].copy_from_slice(target);
        target.copy_from_slice(&patch.bytes[..patch.len]);
        self.undo.borrow_mut().push(old);
    }

    fn done(&self) {
        let mut armed = self.armed.borrow_mut();
        let mut index = 0;
        while index < armed.len() {
            match armed[index].after {
                0 => self.apply(armed.swap_remove(index).patch),
                _ => {
                    armed[index].after -= 1;
                    index += 1;
                }
            }
        }
    }
}

impl Transport for Image {
    fn load(&self, at: usize, width: Width) -> u64 {
        let len = match width {
            Width::Half => HALF,
            Width::Whole => WHOLE,
        };
        assert!(
            at.is_multiple_of(len) && at + len <= CONTROL_BYTES,
            "a load at {at} is not a word of the control region"
        );
        let bytes = self.0.bytes.borrow();
        let value = match width {
            Width::Half => half(&bytes, at),
            Width::Whole => whole(&bytes, at),
        };
        drop(bytes);
        if at == FILE_LEN_AT {
            self.0.bound.set(value);
        }
        self.0.done();
        value
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        let len = out.remaining();
        let end = at.checked_add(len as u64);
        assert!(
            end.is_some_and(|end| end <= self.0.bound.get()),
            "a copy of {len} bytes at {at} leaves the file the header described"
        );
        let bytes = self.0.bytes.borrow();
        let source = usize::try_from(at)
            .ok()
            .and_then(|at| bytes.get(at..)?.get(..len))
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        out.write(source)?;
        drop(bytes);
        self.0.done();
        Ok(())
    }

    fn park(&self, _seen: u64) -> Parked {
        Parked::TimedOut
    }
}
