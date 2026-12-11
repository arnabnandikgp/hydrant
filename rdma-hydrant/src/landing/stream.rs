use {
    super::{
        Key, Shape,
        frame::{self, BODY_AT, HEADER_AT, Header, Kind, LINE, TRAILER, WORD, frame_bytes},
        sum::{Seed, Sum, words},
    },
    std::{
        collections::VecDeque,
        ops::{DerefMut, Range},
    },
};

const FIRST_SEQ: u64 = 1;
const WARMED_PER_CALL: u64 = 8 * LINE as u64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Mark {
    pub(super) at: u64,
    pub(super) seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Restart {
    pub(super) mark: Mark,
    pub(super) position: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Room {
    pub(super) to_end: u64,
    pub(super) free: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Run {
    Idle,
    Blocked,
    Jump { next_seq: u64 },
    Write(Range<u64>),
}

#[derive(Clone, Copy)]
struct Staged {
    at: u64,
    bytes: u64,
    seq: u64,
    kind: Kind,
    position: u64,
}

impl Staged {
    fn end(&self) -> u64 {
        self.at + self.bytes
    }

    fn restart(&self) -> Restart {
        Restart {
            mark: Mark {
                at: self.at,
                seq: self.seq,
            },
            position: self.position,
        }
    }
}

pub(super) struct Stream<B> {
    slab: B,
    key: Key,
    seed: Seed,
    sum: Sum,
    summed: u64,
    capacity: u64,
    frames: VecDeque<Staged>,
    head: u64,
    ready: u64,
    floor: u64,
    seq: u64,
    entry: Mark,
    horizon: u64,
    warmed: u64,
    longest_write: u64,
}

impl<B: DerefMut<Target = [u8]>> Stream<B> {
    pub(super) fn new(slab: B, shape: Shape, key: Key) -> Self {
        assert!(slab.len() >= shape.capacity());
        let seed = Seed::of(key);
        Self {
            slab,
            key,
            seed,
            sum: seed.sum(),
            summed: 0,
            capacity: shape.capacity() as u64,
            frames: VecDeque::new(),
            head: 0,
            ready: 0,
            floor: 0,
            seq: FIRST_SEQ,
            entry: Mark {
                at: 0,
                seq: FIRST_SEQ,
            },
            horizon: 0,
            warmed: 0,
            longest_write: u64::MAX,
        }
    }

    /// No run handed out from now on is longer than the whole lines that fit in `longest`.
    pub(super) fn bound_writes(&mut self, longest: usize) {
        let lines = (longest - longest % LINE).max(LINE);
        self.longest_write = self.longest_write.min(lines as u64);
    }

    pub(super) fn key(&self) -> Key {
        self.key
    }

    pub(super) fn capacity(&self) -> u64 {
        self.capacity
    }

    pub(super) fn head(&self) -> u64 {
        self.head
    }

    pub(super) fn entry(&self) -> Mark {
        self.entry
    }

    pub(super) fn horizon(&self) -> u64 {
        self.horizon
    }

    pub(super) fn next_seq(&self) -> u64 {
        self.seq
    }

    pub(super) fn ready(&self) -> u64 {
        self.ready
    }

    pub(super) fn slab(&self) -> &B {
        &self.slab
    }

    pub(super) fn shortfall(&self, bytes: usize) -> Option<u64> {
        let end = self.placed(bytes as u64) + bytes as u64;
        (end - self.floor > self.capacity).then(|| end - self.capacity)
    }

    pub(super) fn reclaim(&mut self, floor: u64) {
        self.floor = self.floor.max(floor);
        while self
            .frames
            .front()
            .is_some_and(|frame| frame.end() <= self.floor)
        {
            self.frames.pop_front();
        }
    }

    pub(super) fn open(&mut self, kind: Kind, body: usize, position: u64) -> &mut [u8] {
        let bytes = frame_bytes(body);
        let at = self.placed(bytes as u64);
        let seq = self.seq;
        self.seq += 1;
        self.frames.push_back(Staged {
            at,
            bytes: bytes as u64,
            seq,
            kind,
            position,
        });
        self.head = at + bytes as u64;
        self.ready = at;
        self.sum = self.seed.sum();
        self.summed = at;
        let (key, offset) = (self.key, self.offset(at));
        let frame = &mut self.slab[offset..][..bytes];
        frame::seal(frame, key, seq, kind, body);
        &mut frame[BODY_AT..][..body]
    }

    pub(super) fn body(&mut self, body: usize) -> &mut [u8] {
        let at = self.offset(self.last().at) + BODY_AT;
        &mut self.slab[at..][..body]
    }

    pub(super) fn note_horizon(&mut self, horizon: u64) {
        self.horizon = horizon;
    }

    /// Lets the whole lines in the last frame's first `through` bytes be sent, which stop short of its last line and are final from here on.
    ///
    /// A frame starts on a line, so what is ready always ends on one, and every write is a whole number of lines.
    pub(super) fn publish(&mut self, through: usize) {
        self.ready = self.last().at + (through - through % LINE) as u64;
        self.sum_lines(self.ready);
    }

    pub(super) fn published(&self) -> bool {
        self.ready > self.last().at
    }

    pub(super) fn commit(&mut self) {
        self.sum_last();
        self.pass_last();
    }

    pub(super) fn commit_last(&mut self) {
        self.sum_last();
        let last = self.last();
        self.ready = self.head;
        self.entry = Mark {
            at: last.at,
            seq: last.seq,
        };
    }

    pub(super) fn abandon(&mut self) {
        let last = self.last();
        self.frames.pop_back();
        self.head = last.at;
        self.ready = last.at;
        self.seq = last.seq;
    }

    pub(super) fn tear(&mut self) -> u64 {
        let at = self.offset(self.last().at) + HEADER_AT;
        let word = self.slab[at..][..WORD].try_into().unwrap_or_default();
        let body = Header::of(u64::from_le_bytes(word)).body;
        self.slab[at..][..WORD].copy_from_slice(&Header::word(Kind::Skip, body).to_le_bytes());
        if let Some(last) = self.frames.back_mut() {
            last.kind = Kind::Skip;
        }
        self.pass_last();
        self.last().at
    }

    pub(super) fn line_at(&self, at: u64) -> [u8; LINE] {
        let mut line = [0; LINE];
        let at = self.offset(at);
        line.copy_from_slice(&self.slab[at..][..LINE]);
        line
    }

    pub(super) fn run(&self, sent: u64, room: Room) -> Run {
        if sent >= self.ready {
            return Run::Idle;
        }
        let from = self.frames.partition_point(|frame| frame.end() <= sent);
        let Some(first) = self.frames.get(from) else {
            return Run::Idle;
        };
        let start = sent.max(first.at);
        if start >= self.ready {
            return Run::Idle;
        }
        if start == first.at && first.bytes > room.to_end {
            return match room.to_end + first.bytes <= room.free {
                true => Run::Jump {
                    next_seq: first.seq,
                },
                false => Run::Blocked,
            };
        }
        let end = self.run_end(from, start, room);
        match end > start {
            true => Run::Write(start..end),
            false => Run::Blocked,
        }
    }

    pub(super) fn boundary(&self, sent: u64) -> Mark {
        let from = self.frames.partition_point(|frame| frame.end() <= sent);
        match self.frames.get(from) {
            Some(frame) => Mark {
                at: frame.at.min(sent),
                seq: frame.seq,
            },
            None => Mark {
                at: sent,
                seq: self.seq,
            },
        }
    }

    pub(super) fn latest(&self) -> Option<Restart> {
        self.frames
            .iter()
            .rev()
            .skip_while(|frame| frame.end() > self.ready)
            .take_while(|frame| frame.at >= self.floor)
            .find(|frame| frame.kind != Kind::Skip)
            .map(Staged::restart)
    }

    pub(super) fn settled(&self, sent: u64) -> bool {
        self.ready == self.head && sent >= self.head
    }

    pub(super) fn warm(&mut self, ahead: usize) {
        let from = self.warmed.max(self.head.next_multiple_of(LINE as u64));
        let to = (self.head + ahead as u64).min(from + WARMED_PER_CALL);
        for at in (from..to).step_by(LINE) {
            prefetch_for_write(&self.slab[self.offset(at)]);
        }
        self.warmed = self.warmed.max(to);
    }

    pub(super) fn slab_range(&self, range: Range<u64>) -> Range<usize> {
        let start = self.offset(range.start);
        start..start + (range.end - range.start) as usize
    }

    fn run_end(&self, from: usize, start: u64, room: Room) -> u64 {
        let (mut end, mut to_end, mut free) = (start, room.to_end, room.free);
        let limit = start.saturating_add(self.longest_write);
        for frame in self.frames.range(from..) {
            let rest = frame.end() - end.max(frame.at);
            let placed = frame.at < end || frame.bytes <= to_end;
            let joined = frame.at <= end && (end == start || !end.is_multiple_of(self.capacity));
            if !(joined && placed && rest <= free) {
                break;
            }
            to_end -= rest;
            free -= rest;
            end = frame.end().min(self.ready).min(limit);
            if end < frame.end() {
                break;
            }
        }
        end
    }

    fn pass_last(&mut self) {
        self.ready = self.head;
        self.entry = Mark {
            at: self.head,
            seq: self.seq,
        };
    }

    fn sum_lines(&mut self, through: u64) {
        for at in (self.summed..through).step_by(LINE) {
            let line = self.slab[self.offset(at)..].first_chunk::<LINE>();
            self.sum.line(line.map(words).unwrap_or_default());
        }
        self.summed = self.summed.max(through);
    }

    fn sum_last(&mut self) {
        let last_line = self.last().end() - LINE as u64;
        self.sum_lines(last_line);
        let at = self.offset(last_line);
        let line = self.slab[at..].first_chunk::<LINE>().map(words);
        let sum = self.sum.close(line.unwrap_or_default());
        self.slab[at + LINE - TRAILER..][..WORD].copy_from_slice(&sum.to_le_bytes());
    }

    fn placed(&self, bytes: u64) -> u64 {
        match self.capacity - self.head % self.capacity >= bytes {
            true => self.head,
            false => self.head.next_multiple_of(self.capacity),
        }
    }

    fn offset(&self, at: u64) -> usize {
        (at % self.capacity) as usize
    }

    fn last(&self) -> Staged {
        *self.frames.back().expect("a staged frame")
    }
}

#[cfg(all(target_arch = "x86_64", not(miri)))]
fn prefetch_for_write(byte: &u8) {
    // SAFETY: a prefetch reads nothing into the program and never faults or writes
    unsafe {
        std::arch::asm!("prefetchw [{}]", in(reg) std::ptr::from_ref(byte), options(nostack, preserves_flags, readonly));
    }
}

#[cfg(any(not(target_arch = "x86_64"), miri))]
fn prefetch_for_write(_byte: &u8) {}
