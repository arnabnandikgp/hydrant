use {
    super::{
        door::Ticket,
        ffi::{IbvWc, WC_SUCCESS},
        handshake::Landing,
        reaper::{Closing, Reapable, Released},
        verbs::{Access, AckTimeout, Block, Mapped, Op, QueuePair, Region, Transfer},
    },
    crate::landing::{Completion, LINE, Posted, READER_BITS, Reader, Wire},
    std::{
        io,
        ops::Range,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Acquire},
            mpsc::{self, Receiver, Sender},
        },
        time::Duration,
    },
};

const WORD: usize = size_of::<u64>();
const WORDS_PER_BLOCK: usize = 512;
const REAPED_AT_ONCE: usize = 32;
const READER_MASK: u64 = (1 << READER_BITS) - 1;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Tag {
    Data,
    Line,
    Consumed,
}

impl Tag {
    const ALL: [Self; 3] = [Self::Data, Self::Line, Self::Consumed];

    fn id(self, reader: Reader) -> u64 {
        ((self as u64) << READER_BITS) | reader.bits()
    }

    fn of(id: u64) -> Option<Self> {
        Self::ALL.get((id >> READER_BITS) as usize).copied()
    }
}

pub(super) struct Lane {
    pair: QueuePair,
    landing: Landing,
    ticket: Ticket,
    timeout: AckTimeout,
}

impl Lane {
    pub(super) fn new(
        pair: QueuePair,
        landing: Landing,
        ticket: Ticket,
        timeout: AckTimeout,
    ) -> Self {
        Self {
            pair,
            landing,
            ticket,
            timeout,
        }
    }

    fn ring(&self, at: u64, len: usize, capacity: u64) -> io::Result<u64> {
        match at.checked_add(len as u64) {
            Some(end) if end <= capacity => Ok(self.landing.ring_at + at),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a write outside the landing ring",
            )),
        }
    }
}

impl Reapable for Lane {
    type Freed = ();

    fn fail(&self) -> io::Result<()> {
        self.pair.fail()
    }

    fn ticket(&self) -> Ticket {
        self.ticket
    }

    fn destroy(self) {
        drop(self.pair);
    }
}

struct Keys {
    staging: Region,
    words: Vec<Region>,
}

pub(super) struct Push {
    capacity: u64,
    keys: Vec<Option<Keys>>,
    blocks: Vec<Arc<Block>>,
    outstanding: Vec<u32>,
    debts: Vec<Debt>,
    words: Vec<Mapped>,
    reaped: Reaped,
    rotation: usize,
    closing: Sender<Closing>,
    release: Sender<Released<()>>,
    released: Receiver<Released<()>>,
}

impl Push {
    pub(super) fn new(capacity: usize, closing: Sender<Closing>) -> Self {
        let (release, released) = mpsc::channel();
        Self {
            capacity: capacity as u64,
            keys: Vec::new(),
            blocks: Vec::new(),
            outstanding: Vec::new(),
            debts: Vec::new(),
            words: Vec::new(),
            reaped: Reaped::default(),
            rotation: 0,
            closing,
            release,
            released,
        }
    }

    fn keys(&self, lane: &Lane) -> io::Result<&Keys> {
        self.keys
            .get(lane.pair.device())
            .and_then(Option::as_ref)
            .ok_or_else(|| io::Error::other("a reader the wire never admitted"))
    }

    fn register(&mut self, block: &Arc<Block>, slab: &Mapped) -> io::Result<()> {
        let device = block.device();
        if self.keys.get(device).is_some_and(Option::is_some) {
            return Ok(());
        }
        let domain = block.domain();
        let keys = Keys {
            staging: slab.register(domain, Access::Staging)?,
            words: self
                .words
                .iter()
                .map(|words| words.register(domain, Access::Words))
                .collect::<io::Result<_>>()?,
        };
        if self.keys.len() <= device {
            self.keys.resize_with(device + 1, || None);
        }
        self.keys[device] = Some(keys);
        Ok(())
    }

    fn grow_words(&mut self, slot: usize) -> io::Result<()> {
        while self.words.len() * WORDS_PER_BLOCK <= slot {
            let words = Mapped::map(WORDS_PER_BLOCK * WORD)?;
            for keys in self.keys.iter_mut().flatten() {
                let domain = keys.staging.domain();
                keys.words.push(words.register(domain, Access::Words)?);
            }
            self.words.push(words);
        }
        Ok(())
    }

    fn enlist(&mut self, block: &Arc<Block>) -> usize {
        match self
            .blocks
            .iter()
            .position(|known| Arc::ptr_eq(known, block))
        {
            Some(known) => known,
            None => {
                self.blocks.push(Arc::clone(block));
                self.outstanding.push(0);
                self.blocks.len() - 1
            }
        }
    }

    fn open_debt(&mut self, reader: Reader, block: usize) {
        if self.debts.len() <= reader.slot() {
            self.debts.resize_with(reader.slot() + 1, Debt::default);
        }
        self.debts[reader.slot()] = Debt {
            reader: Some(reader),
            block,
            posts: 0,
        };
    }

    fn owed(&mut self, reader: Reader, posted: io::Result<Posted>) -> io::Result<Posted> {
        let debt = &mut self.debts[reader.slot()];
        if matches!(posted, Ok(Posted::Sent)) && debt.reader == Some(reader) {
            debt.posts += 1;
            self.outstanding[debt.block] += 1;
        }
        posted
    }

    fn repaid(&mut self, reader: Reader) {
        let Some(debt) = self.debts.get_mut(reader.slot()) else {
            return;
        };
        if debt.reader == Some(reader) && debt.posts > 0 {
            debt.posts -= 1;
            self.outstanding[debt.block] -= 1;
        }
    }

    fn forgive(&mut self, reader: Reader) {
        let Some(debt) = self.debts.get_mut(reader.slot()) else {
            return;
        };
        if debt.reader == Some(reader) {
            self.outstanding[debt.block] -= debt.posts;
            *debt = Debt::default();
        }
    }

    fn word_at(&self, slot: usize) -> (usize, usize) {
        (slot / WORDS_PER_BLOCK, slot % WORDS_PER_BLOCK * WORD)
    }

    fn consumed(&self, slot: usize) -> u64 {
        let (block, at) = self.word_at(slot);
        let word = self.words[block].base();
        // SAFETY: the word is aligned and inside a block that lives as long as `self`, and the NIC finished writing it before its completion was reaped
        let word = unsafe { &*word.as_ptr().add(at).cast::<AtomicU64>() };
        u64::from_le(word.load(Acquire))
    }

    fn reap(&mut self) -> io::Result<bool> {
        for _ in 0..self.blocks.len() {
            let at = self.rotation % self.blocks.len();
            self.rotation = self.rotation.wrapping_add(1);
            if self.outstanding[at] > 0 && self.reaped.fill_from(&self.blocks[at])? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn completed(&mut self, entry: &IbvWc) -> Option<Completion> {
        let reader = Reader::from_bits(entry.wr_id & READER_MASK);
        self.repaid(reader);
        if entry.status != WC_SUCCESS {
            return Some(Completion::Failed { reader });
        }
        match Tag::of(entry.wr_id)? {
            Tag::Data => Some(Completion::Written { reader, writes: 1 }),
            Tag::Consumed => Some(Completion::Consumed {
                reader,
                consumed: self.consumed(reader.slot()),
            }),
            Tag::Line => None,
        }
    }
}

impl Wire for Push {
    type Slab = Mapped;
    type Peer = Lane;

    fn slab(&mut self, bytes: usize) -> io::Result<Mapped> {
        Mapped::map(bytes)
    }

    fn admit(&mut self, reader: Reader, lane: &Lane, slab: &Mapped) -> io::Result<()> {
        let block = lane.pair.block();
        self.register(block, slab)?;
        self.grow_words(reader.slot())?;
        let block = self.enlist(block);
        self.open_debt(reader, block);
        Ok(())
    }

    fn write(
        &mut self,
        reader: Reader,
        lane: &Lane,
        at: u64,
        slab: &Mapped,
        range: Range<usize>,
    ) -> io::Result<Posted> {
        assert!(range.end <= slab.len());
        let transfer = Transfer {
            op: Op::Write,
            id: Tag::Data.id(reader),
            local: slab.address(range.start),
            lkey: self.keys(lane)?.staging.lkey(),
            remote: lane.ring(at, range.len(), self.capacity)?,
            rkey: lane.landing.ring_rkey,
            len: u32::try_from(range.len()).map_err(io::Error::other)?,
        };
        let posted = lane.pair.post(&transfer);
        self.owed(reader, posted)
    }

    fn line(
        &mut self,
        reader: Reader,
        lane: &Lane,
        at: u64,
        line: [u8; LINE],
    ) -> io::Result<Posted> {
        let remote = lane.ring(at, LINE, self.capacity)?;
        let id = Tag::Line.id(reader);
        let posted = lane
            .pair
            .post_line(id, &line, remote, lane.landing.ring_rkey);
        self.owed(reader, posted)
    }

    fn read_consumed(&mut self, reader: Reader, lane: &Lane) -> io::Result<Posted> {
        let (block, at) = self.word_at(reader.slot());
        let transfer = Transfer {
            op: Op::Read,
            id: Tag::Consumed.id(reader),
            local: self.words[block].address(at),
            lkey: self.keys(lane)?.words[block].lkey(),
            remote: lane.landing.control_at,
            rkey: lane.landing.control_rkey,
            len: WORD as u32,
        };
        let posted = lane.pair.post(&transfer);
        self.owed(reader, posted)
    }

    fn poll(&mut self) -> io::Result<Option<Completion>> {
        if let Ok(Released { reader, freed: () }) = self.released.try_recv() {
            self.forgive(reader);
            return Ok(Some(Completion::Released { reader }));
        }
        loop {
            while let Some(entry) = self.reaped.next() {
                if let Some(completion) = self.completed(&entry) {
                    return Ok(Some(completion));
                }
            }
            if !self.reap()? {
                return Ok(None);
            }
        }
    }

    fn grace(&self, lane: &Lane) -> Duration {
        lane.timeout.span()
    }

    fn close(&mut self, reader: Reader, lane: Lane) {
        let closing = Closing::new(lane, reader, self.release.clone());
        if let Err(unsent) = self.closing.send(closing) {
            drop(unsent.0);
        }
    }
}

#[derive(Default)]
struct Debt {
    reader: Option<Reader>,
    block: usize,
    posts: u32,
}

#[derive(Default)]
struct Reaped {
    entries: [IbvWc; REAPED_AT_ONCE],
    len: usize,
    next: usize,
}

impl Reaped {
    fn fill_from(&mut self, block: &Block) -> io::Result<bool> {
        self.len = block.poll(&mut self.entries)?;
        self.next = 0;
        Ok(self.len > 0)
    }

    fn next(&mut self) -> Option<IbvWc> {
        let entry = self.entries[..self.len].get(self.next).copied();
        self.next += 1;
        entry
    }
}
