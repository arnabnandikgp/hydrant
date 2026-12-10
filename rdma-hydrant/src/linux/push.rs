use {
    super::{
        ffi::{IbvWc, WC_SUCCESS},
        handshake::Landing,
        verbs::{Access, Domain, Op, QueuePair, Registered, SEND_DEPTH, Transfer},
    },
    crate::landing::{Completion, LINE, Posted, Reader, Shape, Wire},
    std::{
        io,
        ops::Range,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Acquire},
        },
    },
};

const WRITE: u64 = 0;
const LINE_WRITE: u64 = 1;
const CONTROL_READ: u64 = 2;
const LINES_AT: usize = LINE;
const SCRATCH_BYTES: usize = LINES_AT + SEND_DEPTH as usize * LINE;

pub(super) struct Push {
    pair: QueuePair,
    domain: Arc<Domain>,
    landing: Landing,
    capacity: u64,
    scratch: Registered,
    in_flight: u32,
    lines: usize,
    reader: Option<Reader>,
}

impl Push {
    pub(super) fn new(
        pair: QueuePair,
        domain: &Arc<Domain>,
        landing: Landing,
        shape: Shape,
    ) -> io::Result<Self> {
        Ok(Self {
            pair,
            domain: Arc::clone(domain),
            landing,
            capacity: shape.capacity() as u64,
            scratch: Registered::map(domain, SCRATCH_BYTES, Access::Scratch)?,
            in_flight: 0,
            lines: 0,
            reader: None,
        })
    }

    fn post(&mut self, reader: Reader, transfer: &Transfer) -> io::Result<Posted> {
        if self.in_flight >= SEND_DEPTH {
            return Ok(Posted::Full);
        }
        self.pair.post(transfer)?;
        self.in_flight += 1;
        self.reader = Some(reader);
        Ok(Posted::Sent)
    }

    fn ring_write(&self, at: u64, len: usize, local: u64, lkey: u32) -> io::Result<Transfer> {
        match at.checked_add(len as u64) {
            Some(end) if end <= self.capacity => Ok(Transfer {
                op: Op::Write,
                id: WRITE,
                local,
                lkey,
                remote: self.landing.ring_at + at,
                rkey: self.landing.ring_rkey,
                len: u32::try_from(len).map_err(io::Error::other)?,
            }),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a write outside the landing ring",
            )),
        }
    }

    fn completed(&mut self, reader: Reader, completion: &IbvWc) -> Option<Completion> {
        self.in_flight -= 1;
        if completion.status != WC_SUCCESS {
            return Some(Completion::Failed { reader });
        }
        match completion.wr_id {
            WRITE => Some(Completion::Written { reader, writes: 1 }),
            CONTROL_READ => Some(Completion::Consumed {
                reader,
                consumed: self.control_word(),
            }),
            _ => None,
        }
    }

    fn control_word(&self) -> u64 {
        // SAFETY: the scratch mapping is page-aligned and holds the word the reaped read landed in
        let word = unsafe { &*self.scratch.base().as_ptr().cast::<AtomicU64>() };
        u64::from_le(word.load(Acquire))
    }
}

impl Wire for Push {
    type Slab = Registered;
    type Peer = ();

    fn slab(&mut self, bytes: usize) -> io::Result<Registered> {
        Registered::map(&self.domain, bytes, Access::Staging)
    }

    fn write(
        &mut self,
        reader: Reader,
        _peer: &(),
        at: u64,
        slab: &Registered,
        range: Range<usize>,
    ) -> io::Result<Posted> {
        assert!(range.end <= slab.len());
        let transfer = self.ring_write(at, range.len(), slab.address(range.start), slab.lkey())?;
        self.post(reader, &transfer)
    }

    fn line(
        &mut self,
        reader: Reader,
        _peer: &(),
        at: u64,
        line: [u8; LINE],
    ) -> io::Result<Posted> {
        if self.in_flight >= SEND_DEPTH {
            return Ok(Posted::Full);
        }
        let slot = LINES_AT + self.lines % SEND_DEPTH as usize * LINE;
        self.scratch[slot..][..LINE].copy_from_slice(&line);
        let local = self.scratch.address(slot);
        let transfer = Transfer {
            id: LINE_WRITE,
            ..self.ring_write(at, LINE, local, self.scratch.lkey())?
        };
        self.lines += 1;
        self.post(reader, &transfer)
    }

    fn read_consumed(&mut self, reader: Reader, _peer: &()) -> io::Result<Posted> {
        let transfer = Transfer {
            op: Op::Read,
            id: CONTROL_READ,
            local: self.scratch.address(0),
            lkey: self.scratch.lkey(),
            remote: self.landing.control_at,
            rkey: self.landing.control_rkey,
            len: size_of::<u64>() as u32,
        };
        self.post(reader, &transfer)
    }

    fn poll(&mut self) -> io::Result<Option<Completion>> {
        let Some(reader) = self.reader else {
            return Ok(None);
        };
        let mut reaped = [IbvWc::default()];
        while self.pair.reap(&mut reaped)? > 0 {
            if let Some(completion) = self.completed(reader, &reaped[0]) {
                return Ok(Some(completion));
            }
        }
        Ok(None)
    }

    fn close(&mut self, _peer: ()) {}
}
