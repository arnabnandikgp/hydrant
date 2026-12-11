use {
    super::{
        Completion, Key, LINE, Posted, Reader, Shape, Wire,
        cursor::{Cursor, Holding, Observed, Pinned},
        frame::{
            BODY_AT, CAUSE_AT, CauseWords, EVENTS_AT, FINISH_AT, FINISH_BODY, Finish, GAP_BODY,
            HORIZON_AT, Kind, LANE_AT, LAPPED_BODY, META_AT, NEXT_SEQ_AT, POSITION_AT, RESUME_AT,
            SEQ_AT, event_body, frame_bytes,
        },
        stream::Stream,
        visits::{Slots, Visits},
    },
    hydrant::journal::{Cause, Copied, Ended, Next, Parked, Plain, Source},
    std::{
        io,
        marker::PhantomData,
        ops::Range,
        ptr,
        time::{Duration, Instant},
    },
};

/// How much of an event is copied and published at a time; Miri runs the same paths over small chunks.
pub(super) const CHUNK: usize = if cfg!(miri) { 4 << 10 } else { 64 << 10 };
const BATCH_BYTES: usize = 4 * CHUNK;
const BATCHES_PER_STAGING: usize = 4;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Turned {
    Moved,
    Idle,
    Ended,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Tally {
    pub events: u64,
    pub bytes: u64,
    pub lapped: u64,
    pub dropped: u64,
}

impl Tally {
    pub fn plus(self, other: Self) -> Self {
        Self {
            events: self.events + other.events,
            bytes: self.bytes + other.bytes,
            lapped: self.lapped + other.lapped,
            dropped: self.dropped + other.dropped,
        }
    }
}

pub struct Fanout<M: Plain, S: Source<M>, W: Wire> {
    readers: Vec<Slot<W::Peer>>,
    source: S,
    wire: Counted<W>,
    stream: Stream<W::Slab>,
    attached: usize,
    largest_frame: usize,
    batch: usize,
    copying: Option<Copying>,
    rotation: usize,
    visits: Visits,
    flow: Flow,
    tally: Tally,
    meta: PhantomData<fn() -> M>,
}

impl<M: Plain, S: Source<M>, W: Wire> Fanout<M, S, W> {
    pub fn new(source: S, mut wire: W, shape: Shape, key: Key) -> io::Result<Self> {
        Ok(Self {
            source,
            stream: Stream::new(wire.slab(shape.capacity())?, shape, key),
            wire: Counted { wire, bytes: 0 },
            readers: Vec::new(),
            attached: 0,
            largest_frame: shape.largest_frame(),
            batch: BATCH_BYTES.min(shape.capacity() / BATCHES_PER_STAGING),
            copying: None,
            rotation: 0,
            visits: Visits::default(),
            flow: Flow::Open,
            tally: Tally::default(),
            meta: PhantomData,
        })
    }

    pub fn adopt(&mut self, peer: W::Peer) -> io::Result<Reader> {
        let slot = self.readers.iter().position(Slot::free).unwrap_or_else(|| {
            self.readers.push(Slot::default());
            self.readers.len() - 1
        });
        let reader = Reader {
            slot: slot as u32,
            generation: self.readers[slot].generation,
        };
        self.wire.admit(reader, &peer, self.stream.slab())?;
        self.stream.bound_writes(self.wire.longest_write(&peer));
        self.readers[slot].cursor = Some(Cursor::new(reader, peer, self.stream.entry()));
        self.attached += 1;
        self.visits.grow(self.readers.len());
        self.visits.wake(slot);
        Ok(reader)
    }

    pub fn leave(&mut self, reader: Reader) {
        if self.cursor(reader).is_some() {
            self.drop_slot(reader.slot as usize);
        }
    }

    pub fn readers(&self) -> usize {
        self.attached
    }

    /// True while a reader that left may still have the wire reading the staging.
    pub fn has_fences(&self) -> bool {
        self.fences() > 0
    }

    /// How many readers that left the wire has not released yet.
    pub fn fences(&self) -> usize {
        let fenced = self.readers.iter().filter(|slot| slot.fence.is_some());
        fenced.count()
    }

    /// True once no reader is served and the wire released every one that left: only then may the fan-out be dropped while a peer handed to `Wire::close` is alive.
    pub fn vacant(&self) -> bool {
        self.attached == 0 && !self.has_fences()
    }

    /// Closes every reader still served, without counting it dropped.
    pub fn part(&mut self) {
        for slot in 0..self.readers.len() {
            self.drop_slot(slot);
        }
    }

    /// Hears what the wire completed and released, and moves nothing.
    pub fn reap(&mut self) -> io::Result<()> {
        self.collect()
    }

    #[cfg(test)]
    pub(super) fn due(&self) -> usize {
        self.visits.due()
    }

    pub fn tally(&self) -> Tally {
        Tally {
            bytes: self.wire.bytes,
            ..self.tally
        }
    }

    pub fn shut(&mut self) {
        self.flow = self.flow.shut();
    }

    /// True once the source ended: nothing is staged after its end, which a reader adopted from now on receives first.
    pub fn finished(&self) -> bool {
        matches!(self.flow, Flow::Ended | Flow::Shut)
    }

    pub fn turn(&mut self) -> io::Result<Turned> {
        self.collect()?;
        let pulled = self.pull();
        let offered = self.offer();
        let turned = pulled.or(offered);
        if turned == Turned::Idle {
            self.stream.warm(self.batch);
        }
        if self.flow == Flow::Shut {
            self.cut_stalled();
        }
        Ok(match self.ended() {
            true => Turned::Ended,
            false => turned,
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
                        self.visits.wake(reader.slot());
                    }
                }
                Completion::Consumed { reader, consumed } => {
                    match self.cursor(reader).map(|cursor| cursor.observe(consumed)) {
                        Some(Observed::Kept) => self.visits.wake(reader.slot()),
                        Some(Observed::Impossible) => self.cut(reader.slot()),
                        None => {}
                    }
                }
                Completion::Failed { reader } => {
                    if self.cursor(reader).is_some() {
                        self.cut(reader.slot as usize);
                    }
                }
                Completion::Released { reader } => self.release(reader),
            }
        }
        Ok(())
    }

    fn pull(&mut self) -> Turned {
        if self.copying.is_some() {
            self.copy_chunk();
            return Turned::Moved;
        }
        if self.withheld() {
            return Turned::Idle;
        }
        if self.flow == Flow::Closing {
            self.stage_finish(Finish::Ended(Ended::Shutdown));
            return Turned::Moved;
        }
        let (mut turned, mut staged) = (Turned::Idle, 0);
        while self.flow == Flow::Open && staged < self.batch && self.copying.is_none() {
            if self.withheld() {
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
            self.offer_lone();
        }
        turned
    }

    fn offer_lone(&mut self) {
        if !self.visits.lone() {
            return;
        }
        self.visits.staged_through(self.stream.ready());
        if let Some(due) = self.visits.take() {
            self.visit(due);
        }
    }

    fn withheld(&mut self) -> bool {
        let Some(floor) = self.stream.shortfall(self.largest_frame) else {
            return false;
        };
        if !self.readers.iter().any(|slot| slot.reading_below(floor)) {
            return false;
        }
        let now = Instant::now();
        let mut withheld = false;
        for slot in 0..self.readers.len() {
            match self.readers[slot].holding(floor, now, &self.wire) {
                Holding::Nothing => {}
                Holding::Back => withheld = true,
                Holding::Overdue => self.cut(slot),
            }
        }
        withheld
    }

    fn stage_event(&mut self, event: Event<M>) -> usize {
        let body = event_body::<M>(event.len);
        let bytes = frame_bytes(body);
        if bytes > self.largest_frame {
            return self.stage_oversized(event.horizon);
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

    // the shape is offered for the largest payload the journal says it records, so an event past it means the journal broke its word: the readers are told of the loss as a gap that resumes past the event's horizon
    fn stage_oversized(&mut self, horizon: u64) -> usize {
        self.stream.note_horizon(horizon);
        self.stage_gap(Cause::Abandoned, horizon.saturating_add(1))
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
                self.tally.events += 1;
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
            match cursor.resend_head(&mut self.wire, at, line, capacity) {
                Ok(Observed::Kept) => self.visits.wake(slot),
                Ok(Observed::Impossible) | Err(_) => self.cut(slot),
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
        self.flow = self.flow.finished();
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
                Pinned::Lapped => {
                    self.tally.lapped += 1;
                    self.visits.wake(slot);
                }
                Pinned::Dead => self.cut(slot),
            }
        }
        let fenced = self.readers.iter().filter_map(Slot::fenced_from);
        self.stream.reclaim(fenced.fold(floor, u64::min));
    }

    fn offer(&mut self) -> Turned {
        self.visits.staged_through(self.stream.ready());
        let turned = match self.visits.take() {
            Some(due) => self.visit(due),
            None => Turned::Idle,
        };
        self.rotation = (self.rotation + 1) % self.readers.len().max(1);
        turned
    }

    fn visit(&mut self, due: Slots) -> Turned {
        let mut turned = Turned::Idle;
        for slot in due.rotated(self.rotation) {
            turned = turned.or(self.offer_to(slot));
        }
        self.visits.visited(due);
        turned
    }

    fn offer_to(&mut self, slot: usize) -> Turned {
        let Some(cursor) = self.readers[slot].cursor.as_mut() else {
            return Turned::Idle;
        };
        match cursor.offer(&mut self.wire, &self.stream) {
            Ok(offered) => {
                let awaits = cursor.awaits(&self.stream);
                self.visits.park(slot, awaits);
                offered
            }
            Err(_) => {
                self.cut(slot);
                Turned::Idle
            }
        }
    }

    fn cut_stalled(&mut self) {
        let now = Instant::now();
        for slot in 0..self.readers.len() {
            let Some(cursor) = self.readers[slot].cursor.as_mut() else {
                continue;
            };
            if cursor.stalled(&self.stream, now, &self.wire) {
                self.cut(slot);
            }
        }
    }

    fn ended(&self) -> bool {
        self.finished()
            && self.cursors().all(|cursor| cursor.settled(&self.stream))
            && self.readers.iter().all(|slot| slot.fence.is_none())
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

    fn cut(&mut self, slot: usize) {
        self.tally.dropped += 1;
        self.drop_slot(slot);
    }

    fn drop_slot(&mut self, slot: usize) {
        let slot = &mut self.readers[slot];
        if let Some(cursor) = slot.cursor.take() {
            self.attached -= 1;
            let (reader, peer, reading_from) = cursor.into_parts();
            slot.fence = Some(Fence { reading_from });
            self.wire.wire.close(reader, peer);
            self.visits.forget(reader.slot());
        }
    }

    fn release(&mut self, reader: Reader) {
        let Some(slot) = self.readers.get_mut(reader.slot as usize) else {
            return;
        };
        if slot.generation == reader.generation && slot.fence.take().is_some() {
            slot.generation = Reader::next_generation(slot.generation);
        }
    }
}

impl Turned {
    pub(crate) fn or(self, other: Self) -> Self {
        match self {
            Self::Idle => other,
            moved => moved,
        }
    }
}

struct Slot<P> {
    generation: u32,
    cursor: Option<Cursor<P>>,
    fence: Option<Fence>,
}

impl<P> Slot<P> {
    fn free(&self) -> bool {
        self.cursor.is_none() && self.fence.is_none()
    }

    fn fenced_from(&self) -> Option<u64> {
        self.fence.and_then(|fence| fence.reading_from)
    }

    fn reading_below(&self, floor: u64) -> bool {
        match &self.cursor {
            Some(cursor) => cursor.writing_below(floor),
            None => self.fenced_from().is_some_and(|from| from < floor),
        }
    }

    fn holding<W: Wire<Peer = P>>(&mut self, floor: u64, now: Instant, wire: &W) -> Holding {
        if let Some(cursor) = self.cursor.as_mut() {
            return cursor.holding(floor, now, wire);
        }
        match self.reading_below(floor) {
            true => Holding::Back,
            false => Holding::Nothing,
        }
    }
}

impl<P> Default for Slot<P> {
    fn default() -> Self {
        Self {
            generation: 0,
            cursor: None,
            fence: None,
        }
    }
}

#[derive(Clone, Copy)]
struct Fence {
    reading_from: Option<u64>,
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
    Closing,
    Ended,
    Shut,
}

impl Flow {
    fn shut(self) -> Self {
        match self {
            Self::Open => Self::Closing,
            Self::Ended => Self::Shut,
            flow => flow,
        }
    }

    fn finished(self) -> Self {
        match self {
            Self::Closing => Self::Shut,
            _ => Self::Ended,
        }
    }
}

struct Counted<W> {
    wire: W,
    bytes: u64,
}

impl<W: Wire> Counted<W> {
    fn count(&mut self, posted: io::Result<Posted>, bytes: usize) -> io::Result<Posted> {
        if let Ok(Posted::Sent) = posted {
            self.bytes += bytes as u64;
        }
        posted
    }
}

impl<W: Wire> Wire for Counted<W> {
    type Slab = W::Slab;
    type Peer = W::Peer;

    fn slab(&mut self, bytes: usize) -> io::Result<W::Slab> {
        self.wire.slab(bytes)
    }

    fn admit(&mut self, reader: Reader, peer: &W::Peer, slab: &W::Slab) -> io::Result<()> {
        self.wire.admit(reader, peer, slab)
    }

    fn write(
        &mut self,
        reader: Reader,
        peer: &W::Peer,
        at: u64,
        slab: &W::Slab,
        range: Range<usize>,
    ) -> io::Result<Posted> {
        let bytes = range.len();
        let posted = self.wire.write(reader, peer, at, slab, range);
        self.count(posted, bytes)
    }

    fn line(
        &mut self,
        reader: Reader,
        peer: &W::Peer,
        at: u64,
        line: [u8; LINE],
    ) -> io::Result<Posted> {
        let posted = self.wire.line(reader, peer, at, line);
        self.count(posted, LINE)
    }

    fn read_consumed(&mut self, reader: Reader, peer: &W::Peer) -> io::Result<Posted> {
        self.wire.read_consumed(reader, peer)
    }

    fn poll(&mut self) -> io::Result<Option<Completion>> {
        self.wire.poll()
    }

    fn longest_write(&self, peer: &W::Peer) -> usize {
        self.wire.longest_write(peer)
    }

    fn grace(&self, peer: &W::Peer) -> Duration {
        self.wire.grace(peer)
    }

    fn close(&mut self, reader: Reader, peer: W::Peer) {
        self.wire.close(reader, peer);
    }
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
