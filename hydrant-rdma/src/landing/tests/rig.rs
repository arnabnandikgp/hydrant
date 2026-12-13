use {
    super::super::{
        Completion, Fanout, Key, LINE, LandingReader, Parting, Payloads, Posted, Reader, Shape,
        Tally, Turned, Wire,
        frame::{ADVANCE_AT, HEADER_AT, Header, Kind, SEAL_AT, TRAILER, WORD},
        sum::Seed,
    },
    hydrant::journal::{Cause, Copied, Ended, Followed, Incomplete, Next, Parked, Plain, Source},
    std::{
        cell::{Cell, RefCell},
        collections::VecDeque,
        fmt::Debug,
        io,
        ops::Range,
        ptr::{self, NonNull},
        rc::Rc,
        sync::atomic::{
            AtomicU64,
            Ordering::{Acquire, Release},
        },
        time::Duration,
    },
};

const HORIZON_STEP: u64 = 1;
const POSITION_STEP: u64 = 2;
const PATTERN_STRIDE: u64 = 31;
pub(super) const SEND_DEPTH: usize = 8;
const MOST_TURNS: usize = 1 << 20;
const QUIET_TURNS: usize = 3;

pub(super) trait Tagged: Plain + Debug + PartialEq {
    fn tag(&self) -> u64;
}

impl Tagged for u64 {
    fn tag(&self) -> u64 {
        *self
    }
}

impl Tagged for super::Tick {
    fn tag(&self) -> u64 {
        self.id
    }
}

pub(super) fn pattern(tag: u64, len: usize) -> Vec<u8> {
    (0..len as u64)
        .map(|at| (tag.wrapping_mul(PATTERN_STRIDE) ^ at) as u8)
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Landing {
    Whole,
    Halves,
}

pub(super) enum Item<M> {
    Event {
        meta: M,
        len: usize,
        copied: Copied,
    },
    Torn {
        meta: M,
        len: usize,
        whole_until: usize,
    },
    Gap(Cause, u64),
    Lapped(Option<u64>),
    Ended(Ended),
    Gone,
}

impl Item<u64> {
    pub(super) fn event(meta: u64, len: usize) -> Self {
        Self::Event {
            meta,
            len,
            copied: Copied::Whole,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Got<M> {
    Event {
        seq: u64,
        horizon: u64,
        position: u64,
        meta: M,
        payload: Vec<u8>,
    },
    Gap(Cause, u64),
    Lapped(Option<u64>),
    Ended(Ended),
    Gone,
}

impl Got<u64> {
    pub(super) fn event(meta: u64, len: usize) -> Self {
        Self::Event {
            seq: meta,
            horizon: meta + HORIZON_STEP,
            position: meta + POSITION_STEP,
            meta,
            payload: pattern(meta, len),
        }
    }
}

pub(super) fn horizon_of(meta: u64) -> u64 {
    meta + HORIZON_STEP
}

pub(super) fn position_of(meta: u64) -> u64 {
    meta + POSITION_STEP
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Sent {
    Data,
    Line(Option<Kind>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Post {
    pub(super) at: u64,
    pub(super) len: usize,
    pub(super) sent: Sent,
}

type Alive = fn() -> bool;

pub(super) struct Rig<M: Tagged = u64> {
    pub(super) key: Key,
    shape: Shape,
    liveness: Alive,
    payloads: Payloads,
    readers: Vec<LandingReader<M, Alive>>,
    finished: Vec<bool>,
    fanout: Fanout<M, Script<M>, TestWire>,
    queue: Queue<M>,
    wiring: Rc<RefCell<Wiring>>,
    counts: Rc<Counts>,
}

impl<M: Tagged> Rig<M> {
    pub(super) fn new(shape: Shape, landing: Landing, readers: usize) -> Self {
        Self::with_liveness(shape, landing, readers, || false, Payloads::Copied)
    }

    pub(super) fn lending(shape: Shape, landing: Landing, readers: usize) -> Self {
        Self::with_liveness(shape, landing, readers, || false, Payloads::Lent)
    }

    pub(super) fn new_gone(shape: Shape) -> Self {
        Self::with_liveness(shape, Landing::Whole, 1, || true, Payloads::Copied)
    }

    pub(super) fn watched(shape: Shape, landing: Landing, readers: usize, liveness: Alive) -> Self {
        Self::with_liveness(shape, landing, readers, liveness, Payloads::Copied)
    }

    fn with_liveness(
        shape: Shape,
        landing: Landing,
        readers: usize,
        liveness: Alive,
        payloads: Payloads,
    ) -> Self {
        let key = Key::random();
        let queue = Queue::default();
        let counts = Rc::new(Counts::default());
        let wiring = Rc::new(RefCell::new(Wiring::new(landing)));
        let script = Script {
            queue: Rc::clone(&queue),
            counts: Rc::clone(&counts),
            held: None,
            meta: None,
        };
        let wire = TestWire(Rc::clone(&wiring));
        let mut rig = Self {
            key,
            shape,
            liveness,
            payloads,
            readers: Vec::new(),
            finished: Vec::new(),
            fanout: Fanout::new(script, wire, shape, key).unwrap(),
            queue,
            wiring,
            counts,
        };
        for _ in 0..readers {
            rig.join();
        }
        rig
    }

    pub(super) fn join(&mut self) -> usize {
        let reader =
            LandingReader::new(self.shape, self.key, self.liveness, self.payloads).unwrap();
        let lane = self.readers.len();
        let lands = Lands {
            ring: reader.ring_at(),
            control: reader.control_at(),
            capacity: reader.capacity() as u64,
        };
        self.readers.push(reader);
        self.finished.push(false);
        let mut wiring = self.wiring.borrow_mut();
        let landing = wiring.landing;
        wiring.lanes.push(Lane::new(lands, landing));
        drop(wiring);
        let id = self.fanout.adopt(lane).unwrap();
        self.wiring.borrow_mut().lanes[lane].reader = Some(id);
        lane
    }

    pub(super) fn reader(&mut self, lane: usize) -> &mut LandingReader<M, Alive> {
        &mut self.readers[lane]
    }

    pub(super) fn into_reader(mut self, lane: usize) -> LandingReader<M, Alive> {
        self.readers.swap_remove(lane)
    }

    pub(super) fn served(&self) -> usize {
        self.fanout.readers()
    }

    pub(super) fn push(&self, item: Item<M>) {
        self.queue.borrow_mut().push_back(item);
    }

    pub(super) fn queued(&self) -> usize {
        self.queue.borrow().len()
    }

    pub(super) fn pulls(&self) -> usize {
        self.counts.pulls.get()
    }

    pub(super) fn copies(&self) -> usize {
        self.counts.copies.get()
    }

    pub(super) fn turn(&mut self) -> Turned {
        self.fanout.turn().unwrap()
    }

    pub(super) fn due(&self) -> usize {
        self.fanout.due()
    }

    pub(super) fn shut(&mut self) {
        self.fanout.shut();
    }

    pub(super) fn tally(&self) -> Tally {
        self.fanout.tally()
    }

    pub(super) fn in_flight(&self) -> bool {
        self.fanout.in_flight()
    }

    pub(super) fn hold_completions(&self) {
        self.wiring.borrow_mut().held = true;
    }

    pub(super) fn release_completions(&self) {
        self.wiring.borrow_mut().held = false;
    }

    pub(super) fn set_landing(&self, lane: usize, landing: Landing) {
        self.wiring.borrow_mut().lanes[lane].landing = landing;
    }

    pub(super) fn choke(&self, lane: usize) {
        self.wiring.borrow_mut().lanes[lane].choked = true;
    }

    pub(super) fn unchoke(&self, lane: usize) {
        self.wiring.borrow_mut().lanes[lane].choked = false;
    }

    pub(super) fn leave(&mut self, lane: usize) {
        let reader = self.wiring.borrow().lanes[lane].reader;
        self.fanout.leave(reader.expect("an adopted reader"));
    }

    pub(super) fn part(&mut self) {
        self.fanout.part();
    }

    pub(super) fn fenced(&self) -> bool {
        self.fanout.has_fences()
    }

    pub(super) fn vacant(&self) -> bool {
        self.fanout.vacant()
    }

    pub(super) fn hold_releases(&self) {
        self.wiring.borrow_mut().releasing = false;
    }

    pub(super) fn release_closed(&self) {
        self.wiring.borrow_mut().releasing = true;
    }

    pub(super) fn carry_at_most(&self, bytes: usize) {
        self.wiring.borrow_mut().longest_write = bytes;
    }

    pub(super) fn set_grace(&self, lane: usize, grace: Duration) {
        self.wiring.borrow_mut().lanes[lane].grace = grace;
    }

    pub(super) fn closed(&self, lane: usize) -> bool {
        self.parting(lane).is_some()
    }

    /// Why the fan-out closed the reader of `lane`, once it did.
    pub(super) fn parting(&self, lane: usize) -> Option<Parting> {
        self.wiring.borrow().lanes[lane].closed
    }

    pub(super) fn posts(&self, lane: usize) -> Vec<Post> {
        self.wiring.borrow().lanes[lane].log.clone()
    }

    pub(super) fn data_lens(&self, lane: usize) -> Vec<usize> {
        self.posts(lane)
            .iter()
            .filter(|post| post.sent == Sent::Data)
            .map(|post| post.len)
            .collect()
    }

    pub(super) fn jumps(&self, lane: usize) -> usize {
        self.posts(lane)
            .iter()
            .filter(|post| post.sent == Sent::Line(Some(Kind::Jump)))
            .count()
    }

    pub(super) fn consumed(&self, lane: usize) -> u64 {
        self.wiring.borrow().lanes[lane].lands.consumed()
    }

    pub(super) fn scribble_consumed(&self, lane: usize, consumed: u64) {
        self.wiring.borrow().lanes[lane]
            .lands
            .store_consumed(consumed);
    }

    pub(super) fn land_rest(&self) {
        self.wiring.borrow_mut().land_rest();
    }

    pub(super) fn lander(&self) -> impl FnOnce() + 'static {
        let wiring = Rc::clone(&self.wiring);
        move || wiring.borrow_mut().land_rest()
    }

    pub(super) fn land_half_of_next(&self) {
        let mut wiring = self.wiring.borrow_mut();
        let next = wiring.pending.pop_front().expect("a pending write");
        let (first, rest) = next.halves();
        let lane = &wiring.lanes[first.lane];
        lane.lands.put(first.at, first.bytes());
        wiring.pending.push_front(rest);
    }

    pub(super) fn pending(&self) -> usize {
        self.wiring.borrow().pending.len()
    }

    pub(super) fn settle(&mut self, lanes: &[usize]) -> Vec<Vec<Got<M>>> {
        let mut got: Vec<Vec<Got<M>>> = lanes.iter().map(|_| Vec::new()).collect();
        let mut quiet = 0;
        for _ in 0..MOST_TURNS {
            let turned = self.turn();
            let mut drained = false;
            for (lane, into) in lanes.iter().zip(&mut got) {
                let one = self.drain(*lane);
                drained |= !one.is_empty();
                into.extend(one);
            }
            quiet = match turned == Turned::Moved || drained {
                true => 0,
                false => quiet + 1,
            };
            if quiet == QUIET_TURNS {
                return got;
            }
        }
        panic!("the fan-out settles");
    }

    pub(super) fn drain(&mut self, lane: usize) -> Vec<Got<M>> {
        let mut got = Vec::new();
        while !self.finished[lane] {
            let reader = &mut self.readers[lane];
            let one = match reader.next() {
                Next::Event(event) => Got::Event {
                    seq: event.seq,
                    horizon: event.horizon,
                    position: event.position,
                    meta: *event.meta,
                    payload: Vec::with_capacity(event.len),
                },
                Next::Gap { cause, resume } => Got::Gap(cause, resume),
                Next::Lapped { resume } => Got::Lapped(resume),
                Next::Ended(ended) => Got::Ended(ended),
                Next::Gone => Got::Gone,
                Next::Idle => return got,
            };
            self.finished[lane] = matches!(one, Got::Ended(_) | Got::Gone);
            got.push(filled(reader, one));
        }
        got
    }

    pub(super) fn plant(&self, at: u64, seal: u64, header: u64, frame: usize) {
        self.plant_head(at, seal, header);
        self.put(0, at + (frame - WORD) as u64, &seal.to_le_bytes());
        self.sum(at, frame);
    }

    pub(super) fn sum(&self, at: u64, frame: usize) {
        let ring = self.snapshot(0);
        let sum = Seed::of(self.key).sum_of(&ring[at as usize..][..frame]);
        self.put(0, at + (frame - TRAILER) as u64, &sum.to_le_bytes());
    }

    pub(super) fn plant_head(&self, at: u64, seal: u64, header: u64) {
        self.put(0, at + SEAL_AT as u64, &seal.to_le_bytes());
        self.put(0, at + HEADER_AT as u64, &header.to_le_bytes());
    }

    pub(super) fn put(&self, lane: usize, at: u64, bytes: &[u8]) {
        self.wiring.borrow().lanes[lane].lands.put(at, bytes);
    }

    pub(super) fn snapshot(&self, lane: usize) -> Vec<u8> {
        let wiring = self.wiring.borrow();
        let lands = &wiring.lanes[lane].lands;
        let mut out = vec![0; lands.capacity as usize];
        // SAFETY: the whole ring is read while nothing writes it during the test step
        unsafe { ptr::copy_nonoverlapping(lands.at(0), out.as_mut_ptr(), out.len()) };
        out
    }

    pub(super) fn restore(&self, lane: usize, bytes: &[u8]) {
        self.put(lane, 0, bytes);
    }
}

fn filled<M: Tagged>(reader: &mut LandingReader<M, Alive>, got: Got<M>) -> Got<M> {
    match got {
        Got::Event {
            seq,
            horizon,
            position,
            meta,
            mut payload,
        } => {
            let len = payload.capacity();
            assert_eq!(reader.copy_into(0..len, &mut payload), Copied::Whole);
            Got::Event {
                seq,
                horizon,
                position,
                meta,
                payload,
            }
        }
        other => other,
    }
}

type Queue<M> = Rc<RefCell<VecDeque<Item<M>>>>;

#[derive(Default)]
struct Counts {
    pulls: Cell<usize>,
    copies: Cell<usize>,
}

struct Held {
    payload: Vec<u8>,
    copied: Copied,
    whole_until: usize,
}

impl Held {
    fn copy(&self, range: Range<usize>, out: &mut [u8]) -> Copied {
        match (self.copied, range.end <= self.whole_until) {
            (Copied::Whole, true) => {
                out.copy_from_slice(&self.payload[range]);
                Copied::Whole
            }
            (Copied::Whole, false) => Copied::Lapped,
            (other, _) => other,
        }
    }
}

struct Script<M> {
    queue: Queue<M>,
    counts: Rc<Counts>,
    held: Option<Held>,
    meta: Option<M>,
}

impl<M: Tagged> Script<M> {
    fn hold(&mut self, meta: M, len: usize, copied: Copied, whole_until: usize) -> Next<'_, M> {
        let tag = meta.tag();
        self.held = Some(Held {
            payload: pattern(tag, len),
            copied,
            whole_until,
        });
        Next::Event(Followed {
            seq: tag,
            horizon: tag + HORIZON_STEP,
            position: tag + POSITION_STEP,
            meta: self.meta.insert(meta),
            len,
        })
    }
}

impl<M: Tagged> Source<M> for Script<M> {
    fn next(&mut self) -> Next<'_, M> {
        self.held = None;
        let Some(item) = self.queue.borrow_mut().pop_front() else {
            return Next::Idle;
        };
        self.counts.pulls.set(self.counts.pulls.get() + 1);
        match item {
            Item::Event { meta, len, copied } => self.hold(meta, len, copied, len),
            Item::Torn {
                meta,
                len,
                whole_until,
            } => self.hold(meta, len, Copied::Whole, whole_until),
            Item::Gap(cause, resume) => Next::Gap { cause, resume },
            Item::Lapped(resume) => Next::Lapped { resume },
            Item::Ended(ended) => Next::Ended(ended),
            Item::Gone => Next::Gone,
        }
    }

    fn copy(&mut self, range: Range<usize>, out: &mut [u8]) -> Copied {
        self.counts.copies.set(self.counts.copies.get() + 1);
        match &self.held {
            Some(held) => held.copy(range, out),
            None => Copied::Refused,
        }
    }

    fn copy_into(&mut self, range: Range<usize>, out: &mut Vec<u8>) -> Copied {
        out.resize(range.len(), 0);
        self.copy(range, out)
    }

    fn park(&mut self) -> Parked {
        Parked::TimedOut
    }

    fn seek(&mut self, _slot: u64) -> Result<(), Incomplete> {
        Err(Incomplete {
            complete_from: None,
        })
    }
}

#[derive(Clone, Copy)]
struct Lands {
    ring: NonNull<u8>,
    control: NonNull<u8>,
    capacity: u64,
}

impl Lands {
    fn at(&self, at: u64) -> *mut u8 {
        assert!(at < self.capacity);
        // SAFETY: the offset lies inside the ring
        unsafe { self.ring.as_ptr().add(at as usize) }
    }

    fn put(&self, at: u64, bytes: &[u8]) {
        assert!(
            at + bytes.len() as u64 <= self.capacity,
            "a write stays in the ring"
        );
        if bytes.is_empty() {
            return;
        }
        // SAFETY: the range lies inside the ring, and the reader only reads it between the test's steps
        unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), self.at(at), bytes.len()) };
    }

    fn consumed(&self) -> u64 {
        u64::from_le(self.consumed_word().load(Acquire))
    }

    fn store_consumed(&self, consumed: u64) {
        self.consumed_word().store(consumed.to_le(), Release);
    }

    fn consumed_word(&self) -> &AtomicU64 {
        // SAFETY: the control line starts with the aligned consumed word, which lives as long as the reader the rig holds
        unsafe { &*self.control.as_ptr().cast::<AtomicU64>() }
    }
}

enum Bytes {
    Staged { from: *const u8, len: usize },
    Line(Box<[u8]>),
}

struct Pending {
    lane: usize,
    serial: u64,
    at: u64,
    bytes: Bytes,
    sent: Box<[u8]>,
}

impl Pending {
    fn new(lane: usize, serial: u64, at: u64, bytes: Bytes) -> Self {
        let mut pending = Self {
            lane,
            serial,
            at,
            bytes,
            sent: Box::default(),
        };
        pending.sent = pending.bytes().into();
        pending
    }

    fn intact(&self) -> bool {
        self.bytes() == &*self.sent
    }

    fn bytes(&self) -> &[u8] {
        match &self.bytes {
            // SAFETY: the fan-out keeps the staging a pending write names untouched until the write is counted complete
            Bytes::Staged { from, len } => unsafe { std::slice::from_raw_parts(*from, *len) },
            Bytes::Line(line) => line,
        }
    }

    fn halves(self) -> (Self, Self) {
        let half = self.bytes().len() / 2;
        let (first, rest) = self.split(half);
        (first, rest.expect("a pending write of more than one byte"))
    }
}

#[derive(Clone, Copy)]
enum Op {
    Write,
    Line,
    Read(u64),
    Flushed,
}

struct Queued {
    op: Op,
    serial: u64,
    landed: bool,
}

struct Lane {
    lands: Lands,
    landing: Landing,
    grace: Duration,
    choked: bool,
    reader: Option<Reader>,
    queued: VecDeque<Queued>,
    log: Vec<Post>,
    frontier: u64,
    closed: Option<Parting>,
}

impl Lane {
    fn new(lands: Lands, landing: Landing) -> Self {
        Self {
            lands,
            landing,
            grace: Duration::MAX,
            choked: false,
            reader: None,
            queued: VecDeque::new(),
            log: Vec::new(),
            frontier: 0,
            closed: None,
        }
    }

    fn follow(&mut self, at: u64, len: usize, sent: Sent, line: &[u8]) {
        let capacity = self.lands.capacity;
        assert!(at + len as u64 <= capacity, "a write stays in the ring");
        let lap_at = self.frontier % capacity;
        if sent == Sent::Line(Some(Kind::Skip)) {
            assert!(at < lap_at, "a head line is re-sent behind the frontier");
            return;
        }
        assert!(
            at <= lap_at,
            "a write lands where the last one ended or behind it"
        );
        self.frontier -= lap_at - at;
        self.frontier += match sent {
            Sent::Line(Some(Kind::Jump)) => word(line, ADVANCE_AT),
            _ => len as u64,
        };
        assert!(
            self.frontier - self.lands.consumed() <= capacity,
            "a write never covers bytes the reader has not consumed"
        );
    }

    fn completion(&mut self) -> Option<Completion> {
        let reader = self.reader?;
        while self.queued.front().is_some_and(|queued| queued.landed) {
            let queued = self.queued.pop_front()?;
            match queued.op {
                Op::Write => return Some(Completion::Written { reader, writes: 1 }),
                Op::Read(consumed) => return Some(Completion::Consumed { reader, consumed }),
                Op::Flushed => return Some(Completion::Failed { reader }),
                Op::Line => {}
            }
        }
        None
    }
}

fn word(line: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(line[at..][..WORD].try_into().unwrap())
}

struct Wiring {
    landing: Landing,
    lanes: Vec<Lane>,
    pending: VecDeque<Pending>,
    serial: u64,
    held: bool,
    closed: VecDeque<Reader>,
    releasing: bool,
    longest_write: usize,
}

impl Wiring {
    fn new(landing: Landing) -> Self {
        Self {
            landing,
            lanes: Vec::new(),
            pending: VecDeque::new(),
            serial: 0,
            held: false,
            closed: VecDeque::new(),
            releasing: true,
            longest_write: usize::MAX,
        }
    }

    fn post(&mut self, lane: usize, at: u64, op: Op, bytes: Bytes) -> Posted {
        let serial = self.serial;
        self.serial += 1;
        let lane_pending = self.pending.iter().any(|pending| pending.lane == lane);
        let queue = &mut self.lanes[lane];
        assert!(
            queue.closed.is_none(),
            "nothing is posted to a closed reader"
        );
        if queue.choked || queue.queued.len() >= SEND_DEPTH {
            return Posted::Full;
        }
        queue.queued.push_back(Queued {
            op,
            serial,
            landed: true,
        });
        let pending = Pending::new(lane, serial, at, bytes);
        let whole = pending.bytes().len();
        let landed = match (queue.landing, lane_pending, op) {
            (_, _, Op::Read(_)) => return Posted::Sent,
            (Landing::Whole, false, _) => whole,
            (Landing::Halves, false, Op::Write) => whole / 2,
            (Landing::Halves, false, _) => whole,
            (_, true, _) => 0,
        };
        let (first, rest) = pending.split(landed);
        queue.lands.put(first.at, first.bytes());
        if let Some(rest) = rest {
            queue.queued.back_mut().unwrap().landed = false;
            self.pending.push_back(rest);
        }
        Posted::Sent
    }

    fn land_rest(&mut self) {
        while let Some(pending) = self.pending.pop_front() {
            self.apply(pending);
        }
    }

    fn apply(&mut self, pending: Pending) {
        assert!(pending.intact(), "staging a write still reads is untouched");
        let lane = &mut self.lanes[pending.lane];
        lane.lands.put(pending.at, pending.bytes());
        let still = self
            .pending
            .iter()
            .any(|left| left.serial == pending.serial);
        if let Some(queued) = lane
            .queued
            .iter_mut()
            .find(|queued| queued.serial == pending.serial)
        {
            queued.landed = !still;
        }
    }

    fn poll(&mut self) -> Option<Completion> {
        if self.held {
            return None;
        }
        self.lanes
            .iter_mut()
            .find_map(Lane::completion)
            .or_else(|| self.released())
    }

    fn released(&mut self) -> Option<Completion> {
        let reader = self.releasing.then(|| self.closed.pop_front())??;
        let lane = self
            .lanes
            .iter()
            .position(|lane| lane.reader == Some(reader))?;
        assert!(
            self.pending.iter().all(Pending::intact),
            "staging a write still reads is untouched"
        );
        self.pending.retain(|pending| pending.lane != lane);
        self.lanes[lane].flush();
        Some(Completion::Released { reader })
    }
}

impl Pending {
    fn split(self, landed: usize) -> (Self, Option<Self>) {
        if landed == self.bytes().len() {
            return (self, None);
        }
        let whole = self.bytes();
        let rest = Self {
            lane: self.lane,
            serial: self.serial,
            at: self.at + landed as u64,
            bytes: match &self.bytes {
                Bytes::Staged { from, len } => Bytes::Staged {
                    // SAFETY: the landed prefix lies inside the staging the write came from
                    from: unsafe { from.add(landed) },
                    len: len - landed,
                },
                Bytes::Line(_) => Bytes::Line(whole[landed..].into()),
            },
            sent: self.sent[landed..].into(),
        };
        let first = Self {
            bytes: Bytes::Line(whole[..landed].into()),
            sent: self.sent[..landed].into(),
            ..self
        };
        (first, Some(rest))
    }
}

struct TestWire(Rc<RefCell<Wiring>>);

impl Wire for TestWire {
    type Slab = Box<[u8]>;
    type Peer = usize;

    fn slab(&mut self, bytes: usize) -> io::Result<Self::Slab> {
        Ok(vec![0; bytes].into_boxed_slice())
    }

    fn admit(&mut self, _reader: Reader, _lane: &usize, _slab: &Self::Slab) -> io::Result<()> {
        Ok(())
    }

    fn write(
        &mut self,
        _reader: Reader,
        lane: &usize,
        at: u64,
        slab: &Self::Slab,
        range: Range<usize>,
    ) -> io::Result<Posted> {
        let bytes = &slab[range];
        let mut wiring = self.0.borrow_mut();
        let staged = Bytes::Staged {
            from: bytes.as_ptr(),
            len: bytes.len(),
        };
        let posted = wiring.post(*lane, at, Op::Write, staged);
        if posted == Posted::Sent {
            wiring.lanes[*lane].log(at, bytes.len(), Sent::Data, bytes);
        }
        Ok(posted)
    }

    fn line(
        &mut self,
        _reader: Reader,
        lane: &usize,
        at: u64,
        line: [u8; LINE],
    ) -> io::Result<Posted> {
        let mut wiring = self.0.borrow_mut();
        let posted = wiring.post(*lane, at, Op::Line, Bytes::Line(line.into()));
        if posted == Posted::Sent {
            let kind = Header::of(word(&line, HEADER_AT)).kind;
            wiring.lanes[*lane].log(at, LINE, Sent::Line(kind), &line);
        }
        Ok(posted)
    }

    fn read_consumed(&mut self, _reader: Reader, lane: &usize) -> io::Result<Posted> {
        let mut wiring = self.0.borrow_mut();
        let consumed = wiring.lanes[*lane].lands.consumed();
        Ok(wiring.post(*lane, 0, Op::Read(consumed), Bytes::Line(Box::new([]))))
    }

    fn poll(&mut self) -> io::Result<Option<Completion>> {
        Ok(self.0.borrow_mut().poll())
    }

    fn longest_write(&self, _lane: &usize) -> usize {
        self.0.borrow().longest_write
    }

    fn grace(&self, lane: &usize) -> Duration {
        self.0.borrow().lanes[*lane].grace
    }

    fn close(&mut self, reader: Reader, lane: usize, parting: Parting) {
        let mut wiring = self.0.borrow_mut();
        wiring.lanes[lane].closed = Some(parting);
        wiring.closed.push_back(reader);
    }
}

impl Lane {
    fn flush(&mut self) {
        for queued in self.queued.iter_mut().filter(|queued| !queued.landed) {
            queued.op = Op::Flushed;
            queued.landed = true;
        }
    }

    fn log(&mut self, at: u64, len: usize, sent: Sent, bytes: &[u8]) {
        self.follow(at, len, sent, bytes);
        self.log.push(Post { at, len, sent });
    }
}
