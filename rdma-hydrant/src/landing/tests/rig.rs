use {
    super::super::{
        Forwarded, Forwarder, Key, LandingReader, Shape, Wire,
        frame::{HEADER_AT, SEAL_AT, WORD},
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
    },
};

const HORIZON_STEP: u64 = 1;
const POSITION_STEP: u64 = 2;
const PATTERN_STRIDE: u64 = 31;
const LAG_POLLS: u64 = 2;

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
    Lagging,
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
    Lapped(u64),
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

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Got<M> {
    Event {
        seq: u64,
        horizon: u64,
        position: u64,
        meta: M,
        payload: Vec<u8>,
    },
    Gap(Cause, u64),
    Lapped(u64),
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

type Alive = fn() -> bool;

pub(super) struct Rig<M: Tagged = u64> {
    pub(super) reader: LandingReader<M, Alive>,
    pub(super) key: Key,
    forwarder: Forwarder<M, Script<M>, TestWire>,
    queue: Queue<M>,
    lands: Lands,
    log: Rc<RefCell<Vec<(u64, usize)>>>,
    pending: Rc<RefCell<VecDeque<Pending>>>,
    wraps: Rc<Cell<usize>>,
}

impl<M: Tagged> Rig<M> {
    pub(super) fn new(shape: Shape, landing: Landing) -> Self {
        Self::with_liveness(shape, landing, || false)
    }

    pub(super) fn new_gone(shape: Shape) -> Self {
        Self::with_liveness(shape, Landing::Whole, || true)
    }

    fn with_liveness(shape: Shape, landing: Landing, alive: Alive) -> Self {
        let key = Key::random();
        let reader = LandingReader::new(shape, key, alive).unwrap();
        let lands = Lands {
            ring: reader.ring_at(),
            control: reader.control_at(),
            capacity: reader.capacity() as u64,
        };
        let queue = Queue::default();
        let wire = TestWire::new(lands, landing);
        let (log, pending) = (Rc::clone(&wire.log), Rc::clone(&wire.pending));
        let wraps = Rc::clone(&wire.wraps);
        let script = Script {
            queue: Rc::clone(&queue),
            held: None,
            meta: None,
        };
        Self {
            reader,
            key,
            forwarder: Forwarder::new(script, wire, shape, key).unwrap(),
            queue,
            lands,
            log,
            pending,
            wraps,
        }
    }

    pub(super) fn wraps(&self) -> usize {
        self.wraps.get()
    }

    pub(super) fn push(&self, item: Item<M>) {
        self.queue.borrow_mut().push_back(item);
    }

    pub(super) fn queued(&self) -> usize {
        self.queue.borrow().len()
    }

    pub(super) fn forward(&mut self) -> Forwarded {
        self.forwarder.forward().unwrap()
    }

    pub(super) fn writes(&self) -> usize {
        self.log.borrow().len()
    }

    pub(super) fn write_lens(&self) -> Vec<usize> {
        self.log.borrow().iter().map(|(_, len)| *len).collect()
    }

    pub(super) fn last_write_at(&self) -> u64 {
        self.log.borrow().last().unwrap().0
    }

    pub(super) fn consumed(&self) -> u64 {
        self.lands.consumed()
    }

    pub(super) fn scribble_consumed(&self, consumed: u64) {
        self.lands.store_consumed(consumed);
    }

    pub(super) fn land_rest(&self) {
        while let Some(pending) = self.pending.borrow_mut().pop_front() {
            self.lands.apply(pending);
        }
    }

    pub(super) fn land_next(&self) {
        let next = self.pending.borrow_mut().pop_front();
        self.lands.apply(next.expect("a pending write"));
    }

    pub(super) fn land_half_of_next(&self) {
        let mut pending = self.pending.borrow_mut();
        let next = pending.pop_front().expect("a pending write");
        let (first, rest) = next.halves();
        self.lands.apply(first);
        pending.push_front(rest);
    }

    pub(super) fn pass(&mut self) -> Vec<Got<M>> {
        let mut got = Vec::new();
        while self.queued() > 0 {
            self.forward();
            got.extend(self.drain());
        }
        got
    }

    pub(super) fn drain(&mut self) -> Vec<Got<M>> {
        let mut got = Vec::new();
        loop {
            let one = match self.reader.next() {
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
            let ends = matches!(one, Got::Ended(_) | Got::Gone);
            got.push(self.filled(one));
            if ends {
                return got;
            }
        }
    }

    pub(super) fn plant(&self, at: u64, seal: u64, header: u64, frame: usize) {
        self.plant_head(at, seal, header);
        self.lands
            .put(at + (frame - WORD) as u64, &seal.to_le_bytes());
    }

    pub(super) fn plant_head(&self, at: u64, seal: u64, header: u64) {
        self.lands.put(at + SEAL_AT as u64, &seal.to_le_bytes());
        self.lands.put(at + HEADER_AT as u64, &header.to_le_bytes());
    }

    pub(super) fn snapshot(&self, at: u64, len: usize) -> Vec<u8> {
        let mut out = vec![0; len];
        // SAFETY: the range lies in the ring and nothing writes it during the test step
        unsafe { ptr::copy_nonoverlapping(self.lands.at(at), out.as_mut_ptr(), len) };
        out
    }

    pub(super) fn restore(&self, at: u64, bytes: &[u8]) {
        self.lands.put(at, bytes);
    }

    fn filled(&mut self, got: Got<M>) -> Got<M> {
        match got {
            Got::Event {
                seq,
                horizon,
                position,
                meta,
                mut payload,
            } => {
                let len = payload.capacity();
                assert_eq!(self.reader.copy_into(0..len, &mut payload), Copied::Whole);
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
}

type Queue<M> = Rc<RefCell<VecDeque<Item<M>>>>;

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

struct Script<M> {
    queue: Queue<M>,
    held: Option<Held>,
    meta: Option<M>,
}

impl<M: Tagged> Source<M> for Script<M> {
    fn next(&mut self) -> Next<'_, M> {
        self.held = None;
        let Some(item) = self.queue.borrow_mut().pop_front() else {
            return Next::Idle;
        };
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
        // SAFETY: the range lies inside the ring, and the reader only reads it between the test's steps
        unsafe { ptr::copy_nonoverlapping(bytes.as_ptr(), self.at(at), bytes.len()) };
    }

    fn apply(&self, pending: Pending) {
        // SAFETY: the forwarder keeps the staging a pending write names untouched until the write is counted complete
        let bytes = unsafe { std::slice::from_raw_parts(pending.from, pending.len) };
        self.put(pending.at, bytes);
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

struct Pending {
    at: u64,
    from: *const u8,
    len: usize,
}

impl Pending {
    fn halves(self) -> (Self, Self) {
        let half = self.len / 2;
        let rest = Self {
            at: self.at + half as u64,
            // SAFETY: the first half of the pending bytes lies inside the staging they came from
            from: unsafe { self.from.add(half) },
            len: self.len - half,
        };
        (Self { len: half, ..self }, rest)
    }
}

struct TestWire {
    lands: Lands,
    landing: Landing,
    frontier: u64,
    log: Rc<RefCell<Vec<(u64, usize)>>>,
    pending: Rc<RefCell<VecDeque<Pending>>>,
    wraps: Rc<Cell<usize>>,
    polls: u64,
    issued: VecDeque<u64>,
    lagged: u64,
}

impl TestWire {
    fn new(lands: Lands, landing: Landing) -> Self {
        Self {
            lands,
            landing,
            frontier: 0,
            log: Rc::default(),
            pending: Rc::default(),
            wraps: Rc::default(),
            polls: 0,
            issued: VecDeque::new(),
            lagged: 0,
        }
    }

    fn settled(&self) -> bool {
        self.pending.borrow().is_empty() && self.issued.is_empty()
    }

    fn lagging_completed(&mut self) -> u64 {
        self.polls += 1;
        while self
            .issued
            .front()
            .is_some_and(|issued| issued + LAG_POLLS <= self.polls)
        {
            self.issued.pop_front();
            self.lagged += 1;
        }
        self.lagged
    }

    fn check_unconsumed_kept(&mut self, at: u64, len: usize) {
        let capacity = self.lands.capacity;
        let ahead = self.frontier % capacity;
        let start = match at {
            _ if at == ahead => self.frontier,
            0 => {
                self.wraps.set(self.wraps.get() + 1);
                self.frontier.next_multiple_of(capacity)
            }
            _ => {
                assert!(
                    at < ahead && self.settled(),
                    "a write behind the last one rewrites a frame once every earlier write completed"
                );
                self.frontier - ahead + at
            }
        };
        self.frontier = start + len as u64;
        assert!(
            self.frontier - self.lands.consumed() <= capacity,
            "a write never covers bytes the reader has not consumed"
        );
    }
}

impl Wire for TestWire {
    type Slab = Box<[u8]>;

    fn slab(&mut self, bytes: usize) -> io::Result<Self::Slab> {
        Ok(vec![0; bytes].into_boxed_slice())
    }

    fn write(&mut self, at: u64, slab: &Self::Slab, range: Range<usize>) -> io::Result<()> {
        let bytes = &slab[range];
        self.check_unconsumed_kept(at, bytes.len());
        self.log.borrow_mut().push((at, bytes.len()));
        let mut pending = self.pending.borrow_mut();
        let landed = match (self.landing, pending.is_empty()) {
            (Landing::Whole | Landing::Lagging, _) => bytes.len(),
            (Landing::Halves, true) => bytes.len() / 2,
            (Landing::Halves, false) => 0,
        };
        self.lands.put(at, &bytes[..landed]);
        if self.landing == Landing::Lagging {
            self.issued.push_back(self.polls);
        }
        if landed < bytes.len() {
            pending.push_back(Pending {
                at: at + landed as u64,
                from: bytes[landed..].as_ptr(),
                len: bytes.len() - landed,
            });
        }
        Ok(())
    }

    fn completed(&mut self) -> io::Result<u64> {
        Ok(match self.landing {
            Landing::Lagging => self.lagging_completed(),
            Landing::Whole | Landing::Halves => {
                (self.log.borrow().len() - self.pending.borrow().len()) as u64
            }
        })
    }

    fn consumed(&mut self) -> io::Result<u64> {
        Ok(self.lands.consumed())
    }
}
