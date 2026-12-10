use {
    super::{
        Completion, Key, Reader, Shape, Wire,
        cursor::{Cursor, Observed, Pinned},
        frame::{
            BODY_AT, CAUSE_AT, CauseWords, EVENTS_AT, FINISH_AT, FINISH_BODY, Finish, GAP_BODY,
            HORIZON_AT, Kind, LANE_AT, LAPPED_BODY, META_AT, NEXT_SEQ_AT, POSITION_AT, RESUME_AT,
            SEQ_AT, event_body, frame_bytes,
        },
        stream::Stream,
    },
    hydrant::journal::{Cause, Copied, Next, Parked, Plain, Source},
    std::{io, marker::PhantomData, ops::Range, ptr},
};

pub(super) const CHUNK: usize = 64 << 10;
const BATCH_BYTES: usize = 256 << 10;
const BATCHES_PER_STAGING: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Turned {
    Moved,
    Idle,
    Ended,
}

pub struct Fanout<M: Plain, S: Source<M>, W: Wire> {
    source: S,
    wire: W,
    stream: Stream<W::Slab>,
    readers: Vec<Slot<W::Peer>>,
    largest_frame: usize,
    batch: usize,
    copying: Option<Copying>,
    rotation: usize,
    flow: Flow,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain, S: Source<M>, W: Wire> Fanout<M, S, W> {
    pub fn new(source: S, mut wire: W, shape: Shape, key: Key) -> io::Result<Self> {
        Ok(Self {
            source,
            stream: Stream::new(wire.slab(shape.capacity())?, shape, key),
            wire,
            readers: Vec::new(),
            largest_frame: shape.largest_frame(),
            batch: BATCH_BYTES.min(shape.capacity() / BATCHES_PER_STAGING),
            copying: None,
            rotation: 0,
            flow: Flow::Open,
            meta: PhantomData,
        })
    }

    pub fn adopt(&mut self, peer: W::Peer) -> Reader {
        let slot = self
            .readers
            .iter()
            .position(|slot| slot.cursor.is_none())
            .unwrap_or_else(|| {
                self.readers.push(Slot::default());
                self.readers.len() - 1
            });
        let reader = Reader {
            slot: slot as u32,
            generation: self.readers[slot].generation,
        };
        self.readers[slot].cursor = Some(Cursor::new(reader, peer, self.stream.entry()));
        reader
    }

    pub fn leave(&mut self, reader: Reader) {
        if self.cursor(reader).is_some() {
            self.drop_slot(reader.slot as usize);
        }
    }

    pub fn readers(&self) -> usize {
        self.cursors().count()
    }

    pub fn turn(&mut self) -> io::Result<Turned> {
        self.collect()?;
        let pulled = self.pull();
        let offered = self.offer();
        Ok(match self.ended() {
            true => Turned::Ended,
            false => pulled.or(offered),
        })
    }

    pub fn park(&mut self) -> Parked {
        self.source.park()
    }

    fn collect(&mut self) -> io::Result<()> {
        while let Some(completion) = self.wire.poll()? {
            match completion {
                Completion::Written { reader, writes } => {
                    if let Some(cursor) = self.cursor(reader) {
                        cursor.retire(writes);
                    }
                }
                Completion::Consumed { reader, consumed } => {
                    let observed = self.cursor(reader).map(|cursor| cursor.observe(consumed));
                    if observed == Some(Observed::Impossible) {
                        self.drop_slot(reader.slot as usize);
                    }
                }
                Completion::Failed { reader } => self.leave(reader),
            }
        }
        Ok(())
    }

    fn pull(&mut self) -> Turned {
        if self.copying.is_some() {
            self.copy_chunk();
            return Turned::Moved;
        }
        let (mut turned, mut staged) = (Turned::Idle, 0);
        while self.flow == Flow::Open && staged < self.batch && self.copying.is_none() {
            if self.in_flight_below_room() {
                break;
            }
            staged += match Pulled::from(self.source.next()) {
                Pulled::Event(event) => self.stage_event(event),
                Pulled::Gap { cause, resume } => self.stage_gap(cause, resume),
                Pulled::Lapped { resume } => self.stage_lapped(resume),
                Pulled::Finished(finish) => self.stage_finish(finish),
                Pulled::Idle => break,
            };
            turned = Turned::Moved;
        }
        turned
    }

    fn in_flight_below_room(&self) -> bool {
        self.stream
            .shortfall(self.largest_frame)
            .is_some_and(|floor| self.cursors().any(|cursor| cursor.writing_below(floor)))
    }

    fn stage_event(&mut self, event: Event<M>) -> usize {
        let body = event_body::<M>(event.len);
        let bytes = frame_bytes(body);
        if bytes > self.largest_frame {
            return 0;
        }
        self.stream.note_horizon(event.horizon);
        event.encode(self.open(Kind::Event, body, event.position));
        self.copying = Some(Copying {
            body,
            len: event.len,
            copied: 0,
        });
        self.copy_chunk();
        bytes
    }

    fn copy_chunk(&mut self) {
        let Some(copying) = self.copying.as_mut() else {
            return;
        };
        let chunk = copying.next_chunk();
        let payload_at = event_body::<M>(0);
        let out = &mut self.stream.body(copying.body)[payload_at..][chunk.clone()];
        match (
            self.source.copy(chunk.clone(), out),
            chunk.end == copying.len,
        ) {
            (Copied::Whole, true) => {
                self.copying = None;
                self.stream.commit();
            }
            (Copied::Whole, false) => {
                copying.copied = chunk.end;
                self.stream.publish(BODY_AT + payload_at + chunk.end);
            }
            (Copied::Lapped | Copied::Refused, _) => {
                self.copying = None;
                self.tear();
            }
        }
    }

    fn tear(&mut self) {
        if !self.stream.published() {
            self.stream.abandon();
            return;
        }
        let at = self.stream.tear();
        let line = self.stream.line_at(at);
        let capacity = self.stream.capacity();
        for slot in 0..self.readers.len() {
            let Some(cursor) = self.readers[slot].cursor.as_mut() else {
                continue;
            };
            if cursor
                .resend_head(&mut self.wire, at, line, capacity)
                .is_err()
            {
                self.drop_slot(slot);
            }
        }
    }

    fn stage_gap(&mut self, cause: Cause, resume: u64) -> usize {
        let frame = self.open(Kind::Gap, GAP_BODY, resume);
        let words = CauseWords::from(cause);
        put(frame, RESUME_AT, &resume.to_le_bytes());
        put(frame, CAUSE_AT, &words.index.to_le_bytes());
        put(frame, LANE_AT, &words.lane.to_le_bytes());
        put(frame, EVENTS_AT, &words.events.to_le_bytes());
        self.stream.commit();
        frame_bytes(GAP_BODY)
    }

    fn stage_lapped(&mut self, resume: u64) -> usize {
        let frame = self.open(Kind::Lapped, LAPPED_BODY, resume);
        put(frame, RESUME_AT, &resume.to_le_bytes());
        let next_seq = self.stream.next_seq();
        put(
            self.stream.body(LAPPED_BODY),
            NEXT_SEQ_AT,
            &next_seq.to_le_bytes(),
        );
        self.stream.commit();
        frame_bytes(LAPPED_BODY)
    }

    fn stage_finish(&mut self, finish: Finish) -> usize {
        let horizon = self.stream.horizon();
        let frame = self.open(Kind::Ended, FINISH_BODY, horizon);
        put(frame, FINISH_AT, &finish.code().to_le_bytes());
        self.stream.commit_last();
        self.flow = Flow::Ended;
        frame_bytes(FINISH_BODY)
    }

    fn open(&mut self, kind: Kind, body: usize, position: u64) -> &mut [u8] {
        self.make_room(frame_bytes(body));
        self.stream.open(kind, body, position)
    }

    fn make_room(&mut self, bytes: usize) {
        let Some(required) = self.stream.shortfall(bytes) else {
            return;
        };
        let mut floor = self.stream.head();
        for slot in 0..self.readers.len() {
            let Some(cursor) = self.readers[slot].cursor.as_mut() else {
                continue;
            };
            match cursor.pin(required, &self.stream) {
                Pinned::From(pinned) => floor = floor.min(pinned),
                Pinned::Nothing => {}
                Pinned::Dead => self.drop_slot(slot),
            }
        }
        self.stream.reclaim(floor);
    }

    fn offer(&mut self) -> Turned {
        let count = self.readers.len();
        let mut turned = Turned::Idle;
        for step in 0..count {
            let slot = (self.rotation + step) % count;
            let Some(cursor) = self.readers[slot].cursor.as_mut() else {
                continue;
            };
            match cursor.offer(&mut self.wire, &self.stream) {
                Ok(offered) => turned = turned.or(offered),
                Err(_) => self.drop_slot(slot),
            }
        }
        self.rotation = (self.rotation + 1) % count.max(1);
        turned
    }

    fn ended(&self) -> bool {
        self.flow == Flow::Ended && self.cursors().all(|cursor| cursor.settled(&self.stream))
    }

    fn cursor(&mut self, reader: Reader) -> Option<&mut Cursor<W::Peer>> {
        self.readers
            .get_mut(reader.slot as usize)
            .filter(|slot| slot.generation == reader.generation)
            .and_then(|slot| slot.cursor.as_mut())
    }

    fn cursors(&self) -> impl Iterator<Item = &Cursor<W::Peer>> {
        self.readers.iter().filter_map(|slot| slot.cursor.as_ref())
    }

    fn drop_slot(&mut self, slot: usize) {
        let slot = &mut self.readers[slot];
        if let Some(cursor) = slot.cursor.take() {
            slot.generation = slot.generation.wrapping_add(1);
            self.wire.close(cursor.into_peer());
        }
    }
}

impl Turned {
    pub(super) fn or(self, other: Self) -> Self {
        match self {
            Self::Idle => other,
            moved => moved,
        }
    }
}

struct Slot<P> {
    generation: u32,
    cursor: Option<Cursor<P>>,
}

impl<P> Default for Slot<P> {
    fn default() -> Self {
        Self {
            generation: 0,
            cursor: None,
        }
    }
}

struct Copying {
    body: usize,
    len: usize,
    copied: usize,
}

impl Copying {
    fn next_chunk(&self) -> Range<usize> {
        self.copied..(self.copied + CHUNK).min(self.len)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Flow {
    Open,
    Ended,
}

struct Event<M> {
    seq: u64,
    horizon: u64,
    position: u64,
    meta: M,
    len: usize,
}

impl<M: Plain> Event<M> {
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

fn put(body: &mut [u8], at: usize, bytes: &[u8]) {
    body[at - BODY_AT..][..bytes.len()].copy_from_slice(bytes);
}
