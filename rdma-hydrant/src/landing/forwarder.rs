use {
    super::{
        Key, Shape, Wire,
        frame::{
            BODY_AT, CAUSE_AT, CauseWords, EVENTS_AT, FINISH_AT, FINISH_BODY, Finish, GAP_BODY,
            HORIZON_AT, Kind, LANE_AT, LAPPED_BODY, META_AT, POSITION_AT, RESUME_AT, SEQ_AT,
            event_body, frame_bytes,
        },
        writer::{LandingWriter, Room},
    },
    hydrant::journal::{Cause, Copied, Next, Parked, Plain, Source},
    std::{io, marker::PhantomData, ops::Range, ptr},
};

pub(super) const CHUNK: usize = 64 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Forwarded {
    Moved,
    Idle,
    Withheld,
    Ended,
}

pub struct Forwarder<M: Plain, S: Source<M>, W: Wire> {
    source: S,
    writer: LandingWriter<W>,
    flow: Flow,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain, S: Source<M>, W: Wire> Forwarder<M, S, W> {
    pub fn new(source: S, wire: W, shape: Shape, key: Key) -> io::Result<Self> {
        Ok(Self {
            source,
            writer: LandingWriter::new(wire, shape, key)?,
            flow: Flow::Open,
            meta: PhantomData,
        })
    }

    pub fn forward(&mut self) -> io::Result<Forwarded> {
        let mut forwarded = Forwarded::Idle;
        while self.flow == Flow::Open {
            if self.writer.reserve()? == Room::Full {
                forwarded = forwarded.or(Forwarded::Withheld);
                break;
            }
            match self.stage_next()? {
                Staged::Moved => forwarded = Forwarded::Moved,
                Staged::Idle => break,
            }
            self.writer.flush()?;
        }
        self.writer.flush()?;
        Ok(match self.flow {
            Flow::Open => forwarded,
            Flow::Ended => Forwarded::Ended,
        })
    }

    pub fn park(&mut self) -> Parked {
        self.source.park()
    }

    fn stage_next(&mut self) -> io::Result<Staged> {
        Ok(match Pulled::from(self.source.next()) {
            Pulled::Event(event) => self.stage_event(event)?,
            Pulled::Gap { cause, resume } => self.stage_gap(cause, resume),
            Pulled::Lapped { resume } => self.stage_lapped(resume),
            Pulled::Finished(finish) => self.stage_finish(finish),
            Pulled::Idle => Staged::Idle,
        })
    }

    fn stage_event(&mut self, event: Event<M>) -> io::Result<Staged> {
        let body = event_body::<M>(event.len);
        if frame_bytes(body) > self.writer.largest_frame() {
            return Ok(Staged::Moved);
        }
        event.encode(self.writer.open(Kind::Event, body));
        match self.copy_payload(event.len)? {
            Copied::Whole => self.commit(&event)?,
            Copied::Lapped | Copied::Refused => self.writer.retract(),
        }
        Ok(Staged::Moved)
    }

    fn commit(&mut self, event: &Event<M>) -> io::Result<()> {
        self.writer.commit();
        match event.chunked() {
            true => self.writer.flush(),
            false => Ok(()),
        }
    }

    fn copy_payload(&mut self, len: usize) -> io::Result<Copied> {
        let payload_at = event_body::<M>(0);
        for chunk in chunks(len) {
            let out = &mut self.writer.body()[payload_at..][chunk.clone()];
            let copied = self.source.copy(chunk.clone(), out);
            if copied != Copied::Whole {
                return Ok(copied);
            }
            if chunk.end < len {
                self.writer.send_opened(payload_at + chunk.end)?;
            }
        }
        Ok(Copied::Whole)
    }

    fn stage_gap(&mut self, cause: Cause, resume: u64) -> Staged {
        let frame = self.writer.open(Kind::Gap, GAP_BODY);
        let words = CauseWords::from(cause);
        put(frame, RESUME_AT, &resume.to_le_bytes());
        put(frame, CAUSE_AT, &words.index.to_le_bytes());
        put(frame, LANE_AT, &words.lane.to_le_bytes());
        put(frame, EVENTS_AT, &words.events.to_le_bytes());
        self.writer.commit();
        Staged::Moved
    }

    fn stage_lapped(&mut self, resume: u64) -> Staged {
        let frame = self.writer.open(Kind::Lapped, LAPPED_BODY);
        put(frame, RESUME_AT, &resume.to_le_bytes());
        self.writer.commit();
        Staged::Moved
    }

    fn stage_finish(&mut self, finish: Finish) -> Staged {
        let frame = self.writer.open(Kind::Ended, FINISH_BODY);
        put(frame, FINISH_AT, &finish.code().to_le_bytes());
        self.writer.commit();
        self.flow = Flow::Ended;
        Staged::Moved
    }
}

impl Forwarded {
    fn or(self, other: Self) -> Self {
        match self {
            Self::Idle => other,
            moved => moved,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    Open,
    Ended,
}

enum Staged {
    Moved,
    Idle,
}

struct Event<M> {
    seq: u64,
    horizon: u64,
    position: u64,
    meta: M,
    len: usize,
}

impl<M: Plain> Event<M> {
    fn chunked(&self) -> bool {
        self.len > CHUNK
    }

    fn encode(&self, body: &mut [u8]) {
        put(body, SEQ_AT, &self.seq.to_le_bytes());
        put(body, HORIZON_AT, &self.horizon.to_le_bytes());
        put(body, POSITION_AT, &self.position.to_le_bytes());
        let meta = &mut body[META_AT - BODY_AT..][..size_of::<M>()];
        // SAFETY: the slice holds exactly `size_of::<M>()` bytes, and an unaligned write needs no alignment
        unsafe { ptr::write_unaligned(meta.as_mut_ptr().cast::<M>(), self.meta) };
    }
}

enum Pulled<M> {
    Event(Event<M>),
    Gap { cause: Cause, resume: u64 },
    Lapped { resume: u64 },
    Finished(Finish),
    Idle,
}

impl<M: Plain> From<Next<'_, M>> for Pulled<M> {
    fn from(next: Next<'_, M>) -> Self {
        match next {
            Next::Event(event) => Self::Event(Event {
                seq: event.seq,
                horizon: event.horizon,
                position: event.position,
                meta: *event.meta,
                len: event.len,
            }),
            Next::Gap { cause, resume } => Self::Gap { cause, resume },
            Next::Lapped { resume } => Self::Lapped { resume },
            Next::Ended(ended) => Self::Finished(Finish::Ended(ended)),
            Next::Gone => Self::Finished(Finish::Gone),
            Next::Idle => Self::Idle,
        }
    }
}

fn chunks(len: usize) -> impl Iterator<Item = Range<usize>> {
    (0..len.max(1))
        .step_by(CHUNK)
        .map(move |start| start..(start + CHUNK).min(len))
}

fn put(body: &mut [u8], at: usize, bytes: &[u8]) {
    body[at - BODY_AT..][..bytes.len()].copy_from_slice(bytes);
}
