use {
    super::{
        Key, Liveness, PARK_FOR, Shape,
        frame::{
            ADVANCE_AT, CAUSE_AT, CauseWords, EVENTS_AT, FINISH_AT, Finish, HEADER_AT, HORIZON_AT,
            Header, Kind, LANE_AT, LINE, META_AT, NEXT_SEQ_AT, NO_FLOOR, POSITION_AT, RESUME_AT,
            SEAL_AT, SEQ_AT, TRAILER, WORD, event_body,
        },
        region::Region,
        sum::Seed,
    },
    hydrant::journal::{Copied, Followed, Incomplete, Next, Parked, Plain, Source},
    std::{
        io,
        ops::Range,
        ptr::NonNull,
        time::{Duration, Instant},
    },
};

pub(super) const EMPTY_POLLS_PER_LIVENESS_CHECK: u32 = if cfg!(miri) { 1 << 8 } else { 1 << 16 };
const CLEARED_PER_IDLE: u64 = 4096;
const UNCLEARED_SHARE: u64 = 4;
pub(super) const STEPS_PER_NEXT: usize = 64;
/// How long a frame may show both seals and a sum that does not match before the stream counts as malformed.
///
/// The exporter posts a frame's last line only after everything before it, so a matching tail seal means every earlier byte was sent; what has not landed is in flight, or lost and waiting for the transport to send it again. In flight is microseconds. A resend waits one acknowledgement timeout, which the two ends set to sixteen round trips, and the queue pair fails after seven of them, so a second covers every retry on a path whose round trip is under 9 ms and several on any longer one. A stream that is truly corrupt never delivers a byte either way; it only ends this much later.
pub(super) const UNSETTLED_FOR: Duration = Duration::from_secs(1);
/// How long a frame that failed its sum is left alone before it is summed again: several times what summing it costs, so a reader that waits on a frame spends most of the wait not reading it.
pub(super) const RECHECK_PER_LINE: Duration = Duration::from_nanos(16);
pub(super) const RECHECK_AT_LEAST: Duration = Duration::from_micros(10);

/// Where a [`LandingReader`] lends payloads from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Payloads {
    /// From the reader's own copy of the frame, taken and summed in one pass and checked there. A later write to the ring cannot change what was delivered.
    Copied,
    /// From the ring itself, with no copy. It is sound only while nothing writes a delivered frame before the reader is next borrowed mutably, which the caller of [`Dialing::trusting`](crate::Dialing::trusting) promises.
    Lent,
}

/// Reads the frames a wire writes into a ring it owns: the [`Source`] inside a `Remote`, over any [`Liveness`].
///
/// It trusts nothing in the ring before both seals and the checksum of a frame match. Bytes that never make such a frame are never delivered. A frame that is sealed and of an unknown kind or a wrong length, or whose checksum still fails one second after its seals matched, ends the stream as [`Next::Gone`], and so does an exporter that [`Liveness`] says has gone once the ring holds no sealed frame.
///
/// `next` never blocks. `park` spins for up to 20 ms. `seek` always fails with `Incomplete`: a ring cannot be moved, and its owner connects a new one instead.
pub struct LandingReader<M: Plain, L: Liveness> {
    region: Region,
    payloads: Payloads,
    key: Key,
    seed: Seed,
    largest_frame: usize,
    /// A copying reader's own copy of the frame it last checked, from the buffer's start: the bytes its sum was taken over, and the only bytes it delivers.
    own: Box<[u8]>,
    seq: u64,
    position: u64,
    cleared: u64,
    unsettled: Option<Unsettled>,
    held: Option<Held<M>>,
    finished: Option<Finish>,
    liveness: L,
    empty_polls: u32,
    /// The clock a frame that failed its sum is timed by, read only while one waits.
    now: fn() -> Instant,
}

impl<M: Plain, L: Liveness> LandingReader<M, L> {
    /// A reader of a new zeroed ring of `shape.capacity()` bytes, which expects frames under `key` from sequence zero. A [`Payloads::Copied`] reader also allocates `shape.largest_frame()` bytes for its copy. On Linux the ring is kept out of child processes.
    ///
    /// # Errors
    ///
    /// The error of mapping the ring.
    pub fn new(shape: Shape, key: Key, liveness: L, payloads: Payloads) -> io::Result<Self> {
        let own = match payloads {
            Payloads::Copied => shape.largest_frame(),
            Payloads::Lent => 0,
        };
        Ok(Self {
            region: Region::zeroed(shape.capacity())?,
            payloads,
            key,
            seed: Seed::of(key),
            largest_frame: shape.largest_frame(),
            own: vec![0; own].into_boxed_slice(),
            seq: 0,
            position: 0,
            cleared: 0,
            unsettled: None,
            held: None,
            finished: None,
            liveness,
            empty_polls: 0,
            now: Instant::now,
        })
    }

    /// Times the frames that fail their sum by `now` instead of the machine's clock.
    #[cfg(test)]
    pub(super) fn time_by(&mut self, now: fn() -> Instant) {
        self.now = now;
    }

    /// Where the control area starts: [`CONTROL_BYTES`](super::CONTROL_BYTES) bytes that hold the consumed count, for the exporter to read. Valid for as long as the reader lives.
    pub fn control_at(&self) -> NonNull<u8> {
        self.region.control_at()
    }

    /// Where the ring starts: [`LandingReader::capacity`] bytes for the exporter to write. Valid for as long as the reader lives.
    pub fn ring_at(&self) -> NonNull<u8> {
        self.region.ring_at()
    }

    /// The size of the ring in bytes.
    pub fn capacity(&self) -> usize {
        self.region.capacity()
    }

    /// Where this reader lends payloads from.
    pub fn payloads(&self) -> Payloads {
        self.payloads
    }

    /// Ends the stream as gone: every later `next` returns [`Next::Gone`].
    pub fn close(&mut self) {
        self.finished = Some(Finish::Gone);
    }

    fn release(&mut self) {
        self.held = None;
        let capacity = self.capacity() as u64;
        if self.position - self.cleared > capacity / UNCLEARED_SHARE {
            self.clear_through(self.position);
        }
    }

    fn clear_while_idle(&mut self) {
        self.clear_through(self.position.min(self.cleared + CLEARED_PER_IDLE));
    }

    fn clear_through(&mut self, through: u64) {
        if through == self.cleared {
            return;
        }
        let capacity = self.capacity() as u64;
        let from = self.cleared.max(through.saturating_sub(capacity));
        for at in (from..through).step_by(LINE) {
            self.region.clear((at % capacity) as usize);
        }
        self.cleared = through;
        self.region.store_consumed(through);
    }

    /// Where the ring holds a frame under both of the seals the reader expects next, and the header between them.
    fn ahead(&self) -> Option<(usize, Header)> {
        let at = self.offset();
        let seal = self.key.seal(self.seq);
        if self.region.word(at + SEAL_AT) != seal {
            return None;
        }
        let header = Header::of(self.region.word(at + HEADER_AT));
        if header.bytes() > self.largest_frame.min(self.room_to_end()) {
            return None;
        }
        let sealed = self.region.word(at + header.bytes() - WORD) == seal;
        let unchanged = Header::of(self.region.word(at + HEADER_AT)) == header;
        (sealed && unchanged).then_some((at, header))
    }

    fn landed(&mut self) -> Landed {
        match self.ahead() {
            Some((at, header)) => self.sealed(at, header),
            None => Landed::Pending,
        }
    }

    fn sealed(&mut self, ring_at: usize, header: Header) -> Landed {
        if header.kind == Some(Kind::Skip) {
            return Landed::Skip(header.bytes());
        }
        if self.settling() {
            return Landed::Pending;
        }
        let at = match self.payloads {
            Payloads::Copied => match self.own_copy(ring_at, header) {
                Checked::Whole => 0,
                Checked::Changed => return Landed::Pending,
                Checked::Unsettled => return self.unsettled(header.bytes()),
            },
            Payloads::Lent => match self.sum_in_place(ring_at, header.bytes()) {
                true => ring_at,
                false => return self.unsettled(header.bytes()),
            },
        };
        self.unsettled = None;
        let kind = header.kind.filter(|kind| kind.fits::<M>(header.body));
        let frame = |carries| {
            Landed::Sealed(Frame {
                carries,
                at,
                body: header.body,
                bytes: header.bytes(),
            })
        };
        match kind {
            Some(Kind::Event) => frame(Carries::Event),
            Some(Kind::Gap) => frame(Carries::Gap),
            Some(Kind::Lapped) => frame(Carries::Lapped),
            Some(Kind::Ended) => frame(Carries::Ended),
            Some(Kind::Jump) => Landed::Jump {
                advance: self.field(at + ADVANCE_AT),
                next_seq: self.field(at + NEXT_SEQ_AT),
            },
            Some(Kind::Skip) | None => Landed::Malformed,
        }
    }

    /// Copies the frame out of the ring and sums it in one pass, then checks the copy, so what is checked is what is delivered whatever the ring holds afterwards.
    fn own_copy(&mut self, ring_at: usize, header: Header) -> Checked {
        let bytes = header.bytes();
        let own = &mut self.own[..bytes];
        let sum = self.region.copy_summed(ring_at, own, self.seed.sum());
        let seal = self.key.seal(self.seq);
        let sealed = self.field(SEAL_AT) == seal && self.field(bytes - WORD) == seal;
        if !sealed || Header::of(self.field(HEADER_AT)) != header {
            return Checked::Changed;
        }
        match sum == self.field(bytes - TRAILER) {
            true => Checked::Whole,
            false => Checked::Unsettled,
        }
    }

    /// Sums the frame where it lies, for a lending reader, whose caller promised the exporter leaves a frame alone from its tail seal until the reader releases it.
    fn sum_in_place(&self, at: usize, bytes: usize) -> bool {
        let last = at + bytes - LINE;
        let mut sum = self.seed.sum();
        for line in (at..last).step_by(LINE) {
            sum.line(self.region.line(line));
        }
        sum.close(self.region.line(last)) == self.region.word(at + bytes - TRAILER)
    }

    fn field(&self, at: usize) -> u64 {
        u64::from_le(self.read(at))
    }

    fn half(&self, at: usize) -> u32 {
        u32::from_le(self.read(at))
    }

    /// Reads from the frame last checked: a copying reader's own copy, in which the frame starts at zero, or the ring of a lending one.
    fn read<T: Plain>(&self, at: usize) -> T {
        match self.payloads {
            Payloads::Copied => {
                let bytes = &self.own[at..][..size_of::<T>()];
                // SAFETY: `bytes` is `size_of::<T>()` initialised bytes, read unaligned, and `Plain` makes any bytes a valid `T`
                unsafe { bytes.as_ptr().cast::<T>().read_unaligned() }
            }
            Payloads::Lent => self.region.read(at),
        }
    }

    /// A frame at this position failed its sum a moment ago and is not due another look yet.
    fn settling(&self) -> bool {
        self.unsettled.is_some_and(|unsettled| {
            unsettled.position == self.position && (self.now)() < unsettled.again
        })
    }

    fn unsettled(&mut self, bytes: usize) -> Landed {
        let now = (self.now)();
        let since = match self.unsettled {
            Some(unsettled) if unsettled.position == self.position => unsettled.since,
            _ => now,
        };
        let lines = (bytes / LINE) as u32;
        let unsettled = Unsettled {
            position: self.position,
            since,
            again: now + (RECHECK_PER_LINE * lines).max(RECHECK_AT_LEAST),
        };
        self.unsettled = Some(unsettled);
        match now.saturating_duration_since(unsettled.since) < UNSETTLED_FOR {
            true => Landed::Pending,
            false => Landed::Malformed,
        }
    }

    fn take(&mut self, frame: Frame) -> Next<'_, M> {
        self.position += frame.bytes as u64;
        match frame.carries {
            Carries::Event => self.counted().event(frame),
            Carries::Gap => self.counted().gap(frame.at),
            Carries::Lapped => self.lapped(frame.at),
            Carries::Ended => self.counted().finish(frame.at),
        }
    }

    fn counted(&mut self) -> &mut Self {
        self.seq = self.seq.wrapping_add(1);
        self
    }

    fn lapped(&mut self, at: usize) -> Next<'_, M> {
        let next_seq = self.field(at + NEXT_SEQ_AT);
        if next_seq < self.seq {
            return self.end(Finish::Gone);
        }
        self.seq = next_seq;
        // the word is the journal's replay floor, 0 while it names none, or for a lap of this ring the position of the next event, which reads as naming none only for an event at position 0
        Next::Lapped {
            resume: Some(self.field(at + RESUME_AT)).filter(|floor| *floor != NO_FLOOR),
        }
    }

    fn event(&mut self, frame: Frame) -> Next<'_, M> {
        let at = frame.at;
        let held = self.held.insert(Held {
            seq: self.field(at + SEQ_AT),
            horizon: self.field(at + HORIZON_AT),
            position: self.field(at + POSITION_AT),
            meta: self.read(at + META_AT),
            payload_at: at + META_AT + size_of::<M>(),
            len: frame.body - event_body::<M>(0),
        });
        Next::Event(Followed {
            seq: held.seq,
            horizon: held.horizon,
            position: held.position,
            meta: &held.meta,
            len: held.len,
        })
    }

    fn gap(&mut self, at: usize) -> Next<'_, M> {
        let words = CauseWords {
            index: self.half(at + CAUSE_AT),
            lane: self.half(at + LANE_AT),
            events: self.field(at + EVENTS_AT),
        };
        match words.cause() {
            Some(cause) => Next::Gap {
                cause,
                resume: self.field(at + RESUME_AT),
            },
            None => self.end(Finish::Gone),
        }
    }

    fn finish(&mut self, at: usize) -> Next<'_, M> {
        let finish = Finish::of(self.half(at + FINISH_AT)).unwrap_or(Finish::Gone);
        self.end(finish)
    }

    fn end(&mut self, finish: Finish) -> Next<'_, M> {
        self.finished = Some(finish);
        finish.next()
    }

    fn jump(&mut self, advance: u64, next_seq: u64) -> Stepped {
        let line = LINE as u64;
        let fits =
            advance.is_multiple_of(line) && (line..=self.room_to_end() as u64).contains(&advance);
        if !fits || next_seq < self.seq {
            return Stepped::Malformed;
        }
        self.seq = next_seq;
        self.position += advance;
        Stepped::Over
    }

    fn skip(&mut self, bytes: usize) {
        self.counted().position += bytes as u64;
    }

    fn idle(&mut self) -> Next<'_, M> {
        self.clear_while_idle();
        self.empty_polls += 1;
        if self.empty_polls < EMPTY_POLLS_PER_LIVENESS_CHECK {
            return Next::Idle;
        }
        self.empty_polls = 0;
        match self.departed() {
            true => self.end(Finish::Gone),
            false => Next::Idle,
        }
    }

    /// The exporter is gone and left no frame under both seals; one it did leave is for `next` to deliver or to give up on.
    fn departed(&mut self) -> bool {
        self.liveness.gone() && self.ahead().is_none()
    }

    fn offset(&self) -> usize {
        (self.position % self.capacity() as u64) as usize
    }

    fn room_to_end(&self) -> usize {
        self.capacity() - self.offset()
    }

    fn reach(&self, range: &Range<usize>) -> Option<usize> {
        let held = self.held.as_ref()?;
        let inside = range.start <= range.end && range.end <= held.len;
        inside.then_some(held.payload_at + range.start)
    }
}

impl<M: Plain, L: Liveness> Source<M> for LandingReader<M, L> {
    fn next(&mut self) -> Next<'_, M> {
        self.release();
        if let Some(finish) = self.finished {
            return finish.next();
        }
        for _ in 0..STEPS_PER_NEXT {
            match self.landed() {
                Landed::Pending => break,
                Landed::Malformed => return self.end(Finish::Gone),
                Landed::Jump { advance, next_seq } => {
                    if self.jump(advance, next_seq) == Stepped::Malformed {
                        return self.end(Finish::Gone);
                    }
                }
                Landed::Skip(bytes) => self.skip(bytes),
                Landed::Sealed(frame) => {
                    self.empty_polls = 0;
                    return self.take(frame);
                }
            }
        }
        self.idle()
    }

    fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied {
        match self.reach(&range).filter(|_| out.len() == range.len()) {
            Some(at) => {
                match self.payloads {
                    Payloads::Copied => out.copy_from_slice(&self.own[at..][..range.len()]),
                    Payloads::Lent => self.region.copy(at, out),
                }
                Copied::Whole
            }
            None => Copied::Refused,
        }
    }

    fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
        match self.reach(&range) {
            Some(at) => {
                match self.payloads {
                    Payloads::Copied => {
                        out.clear();
                        out.extend_from_slice(&self.own[at..][..range.len()]);
                    }
                    Payloads::Lent => self.region.copy_into(at, range.len(), out),
                }
                Copied::Whole
            }
            None => Copied::Refused,
        }
    }

    fn lend(&self, range: Range<usize>) -> Option<&[u8]> {
        match self.payloads {
            Payloads::Copied => Some(&self.own[self.reach(&range)?..][..range.len()]),
            Payloads::Lent => Some(self.region.bytes(self.reach(&range)?, range.len())),
        }
    }

    fn park(&mut self) -> Parked {
        match self.finished {
            Some(Finish::Gone) => return Parked::Gone,
            Some(Finish::Ended(_)) => return Parked::Woken,
            None => {}
        }
        let started = Instant::now();
        while started.elapsed() < PARK_FOR {
            if self.region.word(self.offset() + SEAL_AT) == self.key.seal(self.seq) {
                return Parked::Woken;
            }
            if self.held.is_none() {
                self.clear_while_idle();
            }
            std::hint::spin_loop();
        }
        match self.departed() {
            true => {
                self.finished = Some(Finish::Gone);
                Parked::Gone
            }
            false => Parked::TimedOut,
        }
    }

    fn seek(&mut self, _slot: u64) -> Result<(), Incomplete> {
        Err(Incomplete {
            complete_from: None,
        })
    }
}

impl Finish {
    fn next<'f, M>(self) -> Next<'f, M> {
        match self {
            Self::Ended(ended) => Next::Ended(ended),
            Self::Gone => Next::Gone,
        }
    }
}

#[derive(Clone, Copy)]
enum Carries {
    Event,
    Gap,
    Lapped,
    Ended,
}

#[derive(Clone, Copy)]
struct Frame {
    carries: Carries,
    at: usize,
    body: usize,
    bytes: usize,
}

enum Checked {
    Whole,
    Changed,
    Unsettled,
}

enum Landed {
    Pending,
    Sealed(Frame),
    Jump { advance: u64, next_seq: u64 },
    Skip(usize),
    Malformed,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stepped {
    Over,
    Malformed,
}

#[derive(Clone, Copy)]
struct Unsettled {
    position: u64,
    since: Instant,
    again: Instant,
}

struct Held<M> {
    seq: u64,
    horizon: u64,
    position: u64,
    meta: M,
    payload_at: usize,
    len: usize,
}
