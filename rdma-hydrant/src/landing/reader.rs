use {
    super::{
        Key, Liveness, PARK_FOR, Shape,
        frame::{
            ADVANCE_AT, CAUSE_AT, CauseWords, EVENTS_AT, FINISH_AT, Finish, HEADER_AT, HORIZON_AT,
            Header, Kind, LANE_AT, LINE, META_AT, NEXT_SEQ_AT, POSITION_AT, RESUME_AT, SEAL_AT,
            SEQ_AT, TRAILER, WORD, event_body,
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

pub(super) const EMPTY_POLLS_PER_LIVENESS_CHECK: u32 = 1 << 16;
const CLEARED_PER_IDLE: u64 = 4096;
const UNCLEARED_SHARE: u64 = 4;
pub(super) const STEPS_PER_NEXT: usize = 64;
/// How long a frame may show both seals and a sum that does not match before the stream counts as malformed.
///
/// The exporter posts a frame's last line only after everything before it, so a matching tail seal means every earlier byte was sent; what has not landed is in flight, or lost and waiting for the transport to send it again. In flight is microseconds. A resend waits one acknowledgement timeout, which the two ends set to sixteen round trips, and the queue pair fails after seven of them, so a second covers every retry on a path whose round trip is under 9 ms and several on any longer one. A stream that is truly corrupt never delivers a byte either way; it only ends this much later.
pub(super) const UNSETTLED_FOR: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Payloads {
    Copied,
    Lent,
}

pub struct LandingReader<M: Plain, L: Liveness> {
    region: Region,
    payloads: Payloads,
    key: Key,
    seed: Seed,
    largest_frame: usize,
    seq: u64,
    position: u64,
    cleared: u64,
    unsettled: Option<Unsettled>,
    held: Option<Held<M>>,
    finished: Option<Finish>,
    liveness: L,
    empty_polls: u32,
}

impl<M: Plain, L: Liveness> LandingReader<M, L> {
    pub fn new(shape: Shape, key: Key, liveness: L, payloads: Payloads) -> io::Result<Self> {
        Ok(Self {
            region: Region::zeroed(shape.capacity())?,
            payloads,
            key,
            seed: Seed::of(key),
            largest_frame: shape.largest_frame(),
            seq: 0,
            position: 0,
            cleared: 0,
            unsettled: None,
            held: None,
            finished: None,
            liveness,
            empty_polls: 0,
        })
    }

    pub fn control_at(&self) -> NonNull<u8> {
        self.region.control_at()
    }

    pub fn ring_at(&self) -> NonNull<u8> {
        self.region.ring_at()
    }

    pub fn capacity(&self) -> usize {
        self.region.capacity()
    }

    pub fn payloads(&self) -> Payloads {
        self.payloads
    }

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

    fn landed(&mut self) -> Landed {
        let at = self.offset();
        let seal = self.key.seal(self.seq);
        if self.region.word(at + SEAL_AT) != seal {
            return Landed::Pending;
        }
        let header = Header::of(self.region.word(at + HEADER_AT));
        if header.body > self.largest_frame || header.bytes() > self.room_to_end() {
            return Landed::Pending;
        }
        if self.region.word(at + header.bytes() - WORD) != seal {
            return Landed::Pending;
        }
        self.sealed(at, header)
    }

    fn sealed(&mut self, at: usize, seen: Header) -> Landed {
        let header = Header::of(self.region.word(at + HEADER_AT));
        if header != seen {
            return Landed::Pending;
        }
        if header.kind == Some(Kind::Skip) {
            return Landed::Skip(header.bytes());
        }
        if self.sum(at, header.bytes()) != self.region.word(at + header.bytes() - TRAILER) {
            return self.unsettled();
        }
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
                advance: self.region.field(at + ADVANCE_AT),
                next_seq: self.region.field(at + NEXT_SEQ_AT),
            },
            Some(Kind::Skip) | None => Landed::Malformed,
        }
    }

    fn sum(&self, at: usize, bytes: usize) -> u64 {
        let last = at + bytes - LINE;
        let mut sum = self.seed.sum();
        for line in (at..last).step_by(LINE) {
            sum.line(self.region.line(line));
        }
        sum.close(self.region.line(last))
    }

    fn unsettled(&mut self) -> Landed {
        let now = Instant::now();
        let fresh = Unsettled {
            position: self.position,
            since: now,
        };
        let unsettled = match self.unsettled {
            Some(unsettled) if unsettled.position == self.position => unsettled,
            _ => fresh,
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
        let next_seq = self.region.field(at + NEXT_SEQ_AT);
        if next_seq < self.seq {
            return self.end(Finish::Gone);
        }
        self.seq = next_seq;
        Next::Lapped {
            resume: self.region.field(at + RESUME_AT),
        }
    }

    fn event(&mut self, frame: Frame) -> Next<'_, M> {
        let at = frame.at;
        let held = self.held.insert(Held {
            seq: self.region.field(at + SEQ_AT),
            horizon: self.region.field(at + HORIZON_AT),
            position: self.region.field(at + POSITION_AT),
            meta: self.region.read(at + META_AT),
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
            index: self.region.half(at + CAUSE_AT),
            lane: self.region.half(at + LANE_AT),
            events: self.region.field(at + EVENTS_AT),
        };
        match words.cause() {
            Some(cause) => Next::Gap {
                cause,
                resume: self.region.field(at + RESUME_AT),
            },
            None => self.end(Finish::Gone),
        }
    }

    fn finish(&mut self, at: usize) -> Next<'_, M> {
        let finish = Finish::of(self.region.half(at + FINISH_AT)).unwrap_or(Finish::Gone);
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

    fn departed(&mut self) -> bool {
        self.liveness.gone() && matches!(self.landed(), Landed::Pending)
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
                self.region.copy(at, out);
                Copied::Whole
            }
            None => Copied::Refused,
        }
    }

    fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
        match self.reach(&range) {
            Some(at) => {
                self.region.copy_into(at, range.len(), out);
                Copied::Whole
            }
            None => Copied::Refused,
        }
    }

    fn lend(&self, range: Range<usize>) -> Option<&[u8]> {
        match self.payloads {
            Payloads::Copied => None,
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
}

struct Held<M> {
    seq: u64,
    horizon: u64,
    position: u64,
    meta: M,
    payload_at: usize,
    len: usize,
}
