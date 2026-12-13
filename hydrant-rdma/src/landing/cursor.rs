use {
    super::{
        Posted, Reader, Turned, Wire,
        frame::{self, Kind, LINE},
        stream::{Mark, Room, Run, Stream},
        visits::Awaits,
    },
    std::{
        io,
        ops::{DerefMut, Range},
        time::Instant,
    },
};

const WRITES_IN_FLIGHT: usize = 4;
const FREE_SLOTS_TO_OFFER: usize = 2;
const JOIN_SEQ: u64 = 0;
const ASK_BELOW_FREE_SHARE: u64 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Standing {
    Joining { next_seq: u64 },
    Following,
    Lapped { expects: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Asked {
    Idle,
    Pending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Observed {
    Kept,
    Impossible,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Holding {
    Nothing,
    Back,
    Overdue,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Pinned {
    From(u64),
    Nothing,
    Lapped,
    Dead,
}

pub(super) struct Cursor<P> {
    reader: Reader,
    peer: P,
    standing: Standing,
    written: u64,
    sent: u64,
    consumed: u64,
    asked: Asked,
    in_flight: InFlight,
    holding_since: Option<Instant>,
}

impl<P> Cursor<P> {
    pub(super) fn new(reader: Reader, peer: P, entry: Mark) -> Self {
        Self {
            reader,
            peer,
            standing: Standing::Joining {
                next_seq: entry.seq,
            },
            written: 0,
            sent: entry.at,
            consumed: 0,
            asked: Asked::Idle,
            in_flight: InFlight::default(),
            holding_since: None,
        }
    }

    pub(super) fn into_parts(self) -> (Reader, P, Option<u64>) {
        (self.reader, self.peer, self.in_flight.oldest())
    }

    pub(super) fn retire(&mut self, writes: u32) {
        self.in_flight.retire(writes as usize);
        self.holding_since = None;
    }

    pub(super) fn observe(&mut self, consumed: u64) -> Observed {
        self.asked = Asked::Idle;
        if consumed > self.written {
            return Observed::Impossible;
        }
        self.consumed = self.consumed.max(consumed);
        Observed::Kept
    }

    pub(super) fn settled<B: DerefMut<Target = [u8]>>(&self, stream: &Stream<B>) -> bool {
        self.standing == Standing::Following
            && self.in_flight.is_empty()
            && stream.settled(self.sent)
    }

    pub(super) fn holding<W: Wire<Peer = P>>(
        &mut self,
        floor: u64,
        now: Instant,
        wire: &W,
    ) -> Holding {
        if self.in_flight.is_empty() {
            return Holding::Nothing;
        }
        let since = *self.holding_since.get_or_insert(now);
        if !self.writing_below(floor) {
            return Holding::Nothing;
        }
        match now.saturating_duration_since(since) < wire.grace(&self.peer) {
            true => Holding::Back,
            false => Holding::Overdue,
        }
    }

    pub(super) fn stalled<W: Wire<Peer = P>>(
        &mut self,
        stream: &Stream<W::Slab>,
        now: Instant,
        wire: &W,
    ) -> bool {
        if self.settled(stream) {
            return false;
        }
        let since = *self.holding_since.get_or_insert(now);
        now.saturating_duration_since(since) >= wire.grace(&self.peer)
    }

    /// True while the wire owes this reader a completion: a write still in flight, or the read of how much it consumed.
    pub(super) fn owed(&self) -> bool {
        !self.in_flight.is_empty() || self.asked == Asked::Pending
    }

    pub(super) fn writing_below(&self, floor: u64) -> bool {
        self.in_flight.oldest().is_some_and(|oldest| oldest < floor)
    }

    pub(super) fn pin<B>(&mut self, floor: u64, stream: &Stream<B>) -> Pinned
    where
        B: DerefMut<Target = [u8]>,
    {
        let pinned = self.in_flight.oldest().unwrap_or(self.sent);
        match self.standing {
            Standing::Lapped { .. } => Pinned::Nothing,
            _ if pinned >= floor => Pinned::From(pinned),
            _ if !self.in_flight.is_empty() => Pinned::Dead,
            Standing::Joining { .. } => self.lap(Mark {
                at: self.sent,
                seq: JOIN_SEQ,
            }),
            Standing::Following => self.lap(stream.boundary(self.sent)),
        }
    }

    pub(super) fn resend_head<W: Wire<Peer = P>>(
        &mut self,
        wire: &mut W,
        at: u64,
        line: [u8; LINE],
        capacity: u64,
    ) -> io::Result<Observed> {
        if self.standing != Standing::Following || self.sent <= at {
            return Ok(Observed::Kept);
        }
        let Some(head) = self.written.checked_sub(self.sent - at) else {
            return Ok(Observed::Impossible);
        };
        Ok(
            match wire.line(self.reader, &self.peer, head % capacity, line)? {
                Posted::Sent => Observed::Kept,
                Posted::Full => self.rewind(at),
            },
        )
    }

    pub(super) fn offer<W: Wire<Peer = P>>(
        &mut self,
        wire: &mut W,
        stream: &Stream<W::Slab>,
    ) -> io::Result<Turned> {
        if self.in_flight.free() < FREE_SLOTS_TO_OFFER {
            return Ok(Turned::Idle);
        }
        let restarted = match self.standing {
            Standing::Joining { next_seq } => self.join(wire, stream, next_seq)?,
            Standing::Lapped { expects } => self.resume(wire, stream, expects)?,
            Standing::Following => Turned::Idle,
        };
        let followed = match self.standing {
            Standing::Following => self.follow(wire, stream)?,
            _ => Turned::Idle,
        };
        if self.wants_consumed(stream.capacity()) {
            self.ask(wire)?;
        }
        Ok(restarted.or(followed))
    }

    pub(super) fn awaits<B: DerefMut<Target = [u8]>>(&self, stream: &Stream<B>) -> Awaits {
        if self.in_flight.free() < FREE_SLOTS_TO_OFFER {
            return Awaits::Wire;
        }
        match self.standing {
            Standing::Joining { .. } => Awaits::Turn,
            Standing::Lapped { .. } => self.awaits_restart(stream),
            Standing::Following => self.awaits_staging(stream),
        }
    }

    fn awaits_restart<B: DerefMut<Target = [u8]>>(&self, stream: &Stream<B>) -> Awaits {
        match (self.consumed == self.written, stream.latest()) {
            (false, _) => self.awaits_consumed(),
            (true, None) => Awaits::Stage,
            (true, Some(_)) => Awaits::Turn,
        }
    }

    fn awaits_staging<B: DerefMut<Target = [u8]>>(&self, stream: &Stream<B>) -> Awaits {
        let capacity = stream.capacity();
        match stream.run(self.sent, self.room(capacity)) {
            Run::Idle if self.wants_consumed(capacity) && self.asked == Asked::Idle => Awaits::Turn,
            Run::Idle => Awaits::Stage,
            Run::Blocked => self.awaits_consumed(),
            Run::Jump { .. } | Run::Write(_) => Awaits::Turn,
        }
    }

    fn awaits_consumed(&self) -> Awaits {
        match self.asked {
            Asked::Pending => Awaits::Wire,
            Asked::Idle => Awaits::Turn,
        }
    }

    fn join<W: Wire<Peer = P>>(
        &mut self,
        wire: &mut W,
        stream: &Stream<W::Slab>,
        next_seq: u64,
    ) -> io::Result<Turned> {
        let line = frame::line(stream.key(), JOIN_SEQ, Kind::Jump, [LINE as u64, next_seq]);
        Ok(match wire.line(self.reader, &self.peer, 0, line)? {
            Posted::Sent => {
                self.written = LINE as u64;
                self.standing = Standing::Following;
                Turned::Moved
            }
            Posted::Full => Turned::Idle,
        })
    }

    fn resume<W: Wire<Peer = P>>(
        &mut self,
        wire: &mut W,
        stream: &Stream<W::Slab>,
        expects: u64,
    ) -> io::Result<Turned> {
        let restart = match stream.latest() {
            Some(restart) if self.consumed == self.written => restart,
            _ => return Ok(Turned::Idle),
        };
        let words = [restart.position, restart.mark.seq];
        let line = frame::line(stream.key(), expects, Kind::Lapped, words);
        let at = self.written % stream.capacity();
        Ok(match wire.line(self.reader, &self.peer, at, line)? {
            Posted::Sent => {
                self.written += LINE as u64;
                self.restart(restart.mark);
                Turned::Moved
            }
            Posted::Full => Turned::Idle,
        })
    }

    fn follow<W: Wire<Peer = P>>(
        &mut self,
        wire: &mut W,
        stream: &Stream<W::Slab>,
    ) -> io::Result<Turned> {
        let mut turned = Turned::Idle;
        while self.in_flight.free() > 0 {
            let posted = match stream.run(self.sent, self.room(stream.capacity())) {
                Run::Idle => break,
                Run::Blocked => {
                    self.ask(wire)?;
                    break;
                }
                Run::Jump { next_seq } => self.jump(wire, stream, next_seq)?,
                Run::Write(range) => self.write(wire, stream, range)?,
            };
            if posted == Posted::Full {
                break;
            }
            turned = Turned::Moved;
        }
        Ok(turned)
    }

    fn jump<W: Wire<Peer = P>>(
        &mut self,
        wire: &mut W,
        stream: &Stream<W::Slab>,
        next_seq: u64,
    ) -> io::Result<Posted> {
        let at = self.written % stream.capacity();
        let advance = stream.capacity() - at;
        let line = frame::line(stream.key(), next_seq, Kind::Jump, [advance, next_seq]);
        let posted = wire.line(self.reader, &self.peer, at, line)?;
        if posted == Posted::Sent {
            self.written += advance;
        }
        Ok(posted)
    }

    fn write<W: Wire<Peer = P>>(
        &mut self,
        wire: &mut W,
        stream: &Stream<W::Slab>,
        range: Range<u64>,
    ) -> io::Result<Posted> {
        let at = self.written % stream.capacity();
        let bytes = stream.slab_range(range.clone());
        let posted = wire.write(self.reader, &self.peer, at, stream.slab(), bytes)?;
        if posted == Posted::Sent {
            self.in_flight.push(range.start);
            self.written += range.end - range.start;
            self.sent = range.end;
        }
        Ok(posted)
    }

    fn ask<W: Wire<Peer = P>>(&mut self, wire: &mut W) -> io::Result<()> {
        if self.asked == Asked::Pending {
            return Ok(());
        }
        if wire.read_consumed(self.reader, &self.peer)? == Posted::Sent {
            self.asked = Asked::Pending;
        }
        Ok(())
    }

    fn wants_consumed(&self, capacity: u64) -> bool {
        match self.standing {
            Standing::Joining { .. } => false,
            Standing::Following => self.free(capacity) < capacity / ASK_BELOW_FREE_SHARE,
            Standing::Lapped { .. } => self.consumed != self.written,
        }
    }

    fn room(&self, capacity: u64) -> Room {
        Room {
            to_end: capacity - self.written % capacity,
            free: self.free(capacity).saturating_sub(LINE as u64),
        }
    }

    // `observe` and `rewind` keep the consumed count at or below what is written, and a reader is written at most its free room, so neither difference goes below zero; both saturate, so a mistake there would offer a reader more or less of its own ring and never wrap
    fn free(&self, capacity: u64) -> u64 {
        capacity.saturating_sub(self.written.saturating_sub(self.consumed))
    }

    fn restart(&mut self, from: Mark) {
        self.sent = from.at;
        self.standing = Standing::Following;
    }

    fn lap(&mut self, boundary: Mark) -> Pinned {
        if self.rewind(boundary.at) == Observed::Impossible {
            return Pinned::Dead;
        }
        self.standing = Standing::Lapped {
            expects: boundary.seq,
        };
        Pinned::Lapped
    }

    // the bytes taken back are of a frame whose tail was never sent, which an honest reader cannot have consumed: a count above what is left written proves the reader reported a count it did not reach
    fn rewind(&mut self, to: u64) -> Observed {
        let taken = self.sent.saturating_sub(to);
        self.sent = to;
        match self.written.checked_sub(taken) {
            Some(written) if self.consumed <= written => {
                self.written = written;
                Observed::Kept
            }
            _ => Observed::Impossible,
        }
    }
}

#[derive(Default)]
struct InFlight {
    starts: [u64; WRITES_IN_FLIGHT],
    oldest: usize,
    len: usize,
}

impl InFlight {
    fn push(&mut self, start: u64) {
        self.starts[(self.oldest + self.len) % WRITES_IN_FLIGHT] = start;
        self.len += 1;
    }

    fn retire(&mut self, writes: usize) {
        let retired = writes.min(self.len);
        self.oldest = (self.oldest + retired) % WRITES_IN_FLIGHT;
        self.len -= retired;
    }

    fn oldest(&self) -> Option<u64> {
        (self.len > 0).then(|| self.starts[self.oldest])
    }

    fn free(&self) -> usize {
        WRITES_IN_FLIGHT - self.len
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }
}
