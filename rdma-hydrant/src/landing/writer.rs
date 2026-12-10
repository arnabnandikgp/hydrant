use {
    super::{
        Key, Shape, Wire,
        frame::{
            BODY_AT, HEADER_AT, Header, Kind, LINE, SEAL_AT, SKIP_BODY, WORD, WRAP_BODY,
            frame_bytes,
        },
    },
    std::{
        io,
        ops::{DerefMut, Range},
    },
};

const SLABS: usize = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Room {
    Ready,
    Full,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Torn {
    Whole,
    Awaiting,
}

pub(super) struct LandingWriter<W: Wire> {
    wire: W,
    staging: Staging<W::Slab>,
    key: Key,
    capacity: u64,
    largest_frame: usize,
    seq: u64,
    written: u64,
    consumed: u64,
    opened: Opened,
    torn: Torn,
}

#[derive(Clone, Copy, Default)]
struct Opened {
    at: usize,
    body: usize,
}

impl<W: Wire> LandingWriter<W> {
    pub(super) fn new(mut wire: W, shape: Shape, key: Key) -> io::Result<Self> {
        Ok(Self {
            staging: Staging::new(&mut wire, shape.slab_bytes())?,
            wire,
            key,
            capacity: shape.capacity() as u64,
            largest_frame: shape.largest_frame(),
            seq: 0,
            written: 0,
            consumed: 0,
            opened: Opened::default(),
            torn: Torn::Whole,
        })
    }

    pub(super) fn largest_frame(&self) -> usize {
        self.largest_frame
    }

    pub(super) fn reserve(&mut self) -> io::Result<Room> {
        if self.torn == Torn::Awaiting && self.mend()? == Room::Full {
            return Ok(Room::Full);
        }
        if !self.staging.holds(self.largest_frame + LINE) {
            self.flush()?;
            self.staging.turn();
        }
        if !self.staging.ready(&mut self.wire)? {
            return Ok(Room::Full);
        }
        if self.free() < self.needed() {
            self.refresh()?;
        }
        Ok(match self.free() >= self.needed() {
            true => Room::Ready,
            false => Room::Full,
        })
    }

    pub(super) fn open(&mut self, kind: Kind, body: usize) -> &mut [u8] {
        let room = self.room_to_end();
        if frame_bytes(body) > room {
            self.stage(Kind::Wrap, WRAP_BODY);
            self.advance(LINE, room);
        }
        self.opened = Opened {
            at: self.staging.slab().len,
            body,
        };
        self.stage(kind, body)
    }

    pub(super) fn body(&mut self) -> &mut [u8] {
        let Opened { at, body } = self.opened;
        &mut self.staging.slab_mut().bytes[at + BODY_AT..][..body]
    }

    pub(super) fn send_opened(&mut self, through: usize) -> io::Result<()> {
        let end = self.opened.at + BODY_AT + through;
        self.staging.post_through(&mut self.wire, end)
    }

    pub(super) fn commit(&mut self) {
        let bytes = frame_bytes(self.opened.body);
        self.advance(bytes, bytes);
    }

    pub(super) fn retract(&mut self) {
        if self.staging.unsend() {
            self.torn = Torn::Awaiting;
        }
    }

    pub(super) fn flush(&mut self) -> io::Result<()> {
        self.staging.post(&mut self.wire)
    }

    fn mend(&mut self) -> io::Result<Room> {
        if !self.staging.settled(&mut self.wire)? {
            return Ok(Room::Full);
        }
        self.open(Kind::Skip, SKIP_BODY);
        self.commit();
        self.torn = Torn::Whole;
        self.flush()?;
        Ok(Room::Ready)
    }

    fn stage(&mut self, kind: Kind, body: usize) -> &mut [u8] {
        let seal = self.key.seal(self.seq).to_le_bytes();
        let bytes = frame_bytes(body);
        let frame = self.staging.frame(self.written % self.capacity, bytes);
        frame[SEAL_AT..][..WORD].copy_from_slice(&seal);
        frame[HEADER_AT..][..WORD].copy_from_slice(&Header::word(kind, body).to_le_bytes());
        frame[bytes - WORD..].copy_from_slice(&seal);
        &mut frame[BODY_AT..][..body]
    }

    fn advance(&mut self, staged: usize, spanned: usize) {
        self.staging.take(staged);
        self.written += spanned as u64;
        self.seq += 1;
    }

    fn room_to_end(&self) -> usize {
        (self.capacity - self.written % self.capacity) as usize
    }

    fn needed(&self) -> u64 {
        let room = self.room_to_end();
        let needed = match self.largest_frame <= room {
            true => self.largest_frame,
            false => room + self.largest_frame,
        };
        needed as u64
    }

    fn free(&self) -> u64 {
        self.capacity - (self.written - self.consumed)
    }

    fn refresh(&mut self) -> io::Result<()> {
        let consumed = self.wire.consumed()?;
        if consumed > self.written {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "the reader consumed more than was written",
            ));
        }
        self.consumed = self.consumed.max(consumed);
        Ok(())
    }
}

struct Staging<B> {
    slabs: [Slab<B>; SLABS],
    current: usize,
    posted: u64,
    completed: u64,
}

impl<B: DerefMut<Target = [u8]>> Staging<B> {
    fn new<W: Wire<Slab = B>>(wire: &mut W, slab_bytes: usize) -> io::Result<Self> {
        Ok(Self {
            slabs: [
                Slab::new(wire.slab(slab_bytes)?),
                Slab::new(wire.slab(slab_bytes)?),
            ],
            current: 0,
            posted: 0,
            completed: 0,
        })
    }

    fn holds(&self, bytes: usize) -> bool {
        self.slab().room() >= bytes
    }

    fn ready(&mut self, wire: &mut impl Wire) -> io::Result<bool> {
        if self.slab().len > 0 {
            return Ok(true);
        }
        self.completed_through(self.slab().last_write, wire)
    }

    fn settled(&mut self, wire: &mut impl Wire) -> io::Result<bool> {
        self.completed_through(self.posted, wire)
    }

    fn completed_through(&mut self, write: u64, wire: &mut impl Wire) -> io::Result<bool> {
        if self.completed < write {
            self.completed = wire.completed()?;
        }
        Ok(self.completed >= write)
    }

    fn frame(&mut self, at: u64, bytes: usize) -> &mut [u8] {
        self.slab_mut().frame(at, bytes)
    }

    fn take(&mut self, bytes: usize) {
        self.slab_mut().len += bytes;
    }

    fn post(&mut self, wire: &mut impl Wire<Slab = B>) -> io::Result<()> {
        let len = self.slab().len;
        self.post_through(wire, len)
    }

    fn post_through(&mut self, wire: &mut impl Wire<Slab = B>, end: usize) -> io::Result<()> {
        let slab = &mut self.slabs[self.current];
        if slab.sent >= end {
            return Ok(());
        }
        for (at, range) in slab.unsent(end) {
            wire.write(at, &slab.bytes, range)?;
            self.posted += 1;
        }
        slab.mark_sent(end, self.posted);
        Ok(())
    }

    fn unsend(&mut self) -> bool {
        let slab = self.slab_mut();
        let sent_beyond = slab.sent > slab.len;
        slab.sent = slab.sent.min(slab.len);
        sent_beyond
    }

    fn turn(&mut self) {
        self.current = (self.current + 1) % SLABS;
        self.slab_mut().clear();
    }

    fn slab(&self) -> &Slab<B> {
        &self.slabs[self.current]
    }

    fn slab_mut(&mut self) -> &mut Slab<B> {
        &mut self.slabs[self.current]
    }
}

struct Slab<B> {
    bytes: B,
    len: usize,
    sent: usize,
    at: u64,
    split: Option<usize>,
    last_write: u64,
}

impl<B: DerefMut<Target = [u8]>> Slab<B> {
    fn new(bytes: B) -> Self {
        Self {
            bytes,
            len: 0,
            sent: 0,
            at: 0,
            split: None,
            last_write: 0,
        }
    }

    fn room(&self) -> usize {
        self.bytes.len() - self.len
    }

    fn frame(&mut self, at: u64, bytes: usize) -> &mut [u8] {
        match (self.all_sent(), at) {
            (true, _) => self.at = at,
            (false, 0) => self.split = Some(self.len),
            _ => {}
        }
        &mut self.bytes[self.len..][..bytes]
    }

    fn unsent(&self, end: usize) -> impl Iterator<Item = (u64, Range<usize>)> + use<B> {
        let split = self.split.unwrap_or(end).min(end);
        [(self.at, self.sent..split), (0, split..end)]
            .into_iter()
            .filter(|(_, range)| !range.is_empty())
    }

    fn all_sent(&self) -> bool {
        self.sent >= self.len
    }

    fn mark_sent(&mut self, end: usize, last_write: u64) {
        self.at = self.ring_at(end);
        self.split = self.split.filter(|split| *split > end);
        self.sent = end;
        self.last_write = last_write;
    }

    fn ring_at(&self, offset: usize) -> u64 {
        match self.split {
            Some(split) if offset >= split => (offset - split) as u64,
            _ => self.at + (offset - self.sent) as u64,
        }
    }

    fn clear(&mut self) {
        self.len = 0;
        self.sent = 0;
        self.split = None;
    }
}
