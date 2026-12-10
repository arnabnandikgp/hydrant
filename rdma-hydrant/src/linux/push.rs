use {
    super::{
        ffi::{IbvWc, WC_SUCCESS},
        handshake::Landing,
        verbs::{Access, Domain, Op, QueuePair, Registered, SEND_DEPTH, Transfer},
    },
    crate::landing::{Shape, Wire},
    std::{
        hint, io,
        ops::Range,
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Acquire},
        },
    },
};

const WRITE: u64 = 0;
const CONTROL_READ: u64 = 1;
const REAPED_AT_ONCE: usize = SEND_DEPTH as usize;
const CONTROL_WORD: usize = size_of::<u64>();

#[derive(Clone, Copy, PartialEq, Eq)]
enum ControlRead {
    Idle,
    Pending,
}

pub(super) struct Push {
    pair: QueuePair,
    domain: Arc<Domain>,
    landing: Landing,
    capacity: u64,
    scratch: Registered,
    in_flight: u32,
    completed: u64,
    control_read: ControlRead,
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
            scratch: Registered::map(domain, CONTROL_WORD, Access::Scratch)?,
            in_flight: 0,
            completed: 0,
            control_read: ControlRead::Idle,
        })
    }

    fn post(&mut self, transfer: &Transfer) -> io::Result<()> {
        while self.in_flight >= SEND_DEPTH {
            self.reap()?;
            hint::spin_loop();
        }
        self.pair.post(transfer)?;
        self.in_flight += 1;
        Ok(())
    }

    fn reap(&mut self) -> io::Result<()> {
        let mut completions = [IbvWc::default(); REAPED_AT_ONCE];
        let reaped = self.pair.reap(&mut completions)?;
        completions[..reaped]
            .iter()
            .try_for_each(|completion| self.count(completion))
    }

    fn count(&mut self, completion: &IbvWc) -> io::Result<()> {
        if completion.status != WC_SUCCESS {
            return Err(io::Error::other(format!(
                "an RDMA transfer completed with status {}",
                completion.status
            )));
        }
        self.in_flight -= 1;
        match completion.wr_id {
            CONTROL_READ => self.control_read = ControlRead::Idle,
            _ => self.completed += 1,
        }
        Ok(())
    }

    fn control_word(&self) -> u64 {
        // SAFETY: the scratch mapping is page-aligned and holds the word the reaped read landed in
        let word = unsafe { &*self.scratch.base().as_ptr().cast::<AtomicU64>() };
        u64::from_le(word.load(Acquire))
    }

    fn inside_ring(&self, at: u64, len: usize) -> io::Result<()> {
        match at.checked_add(len as u64) {
            Some(end) if end <= self.capacity => Ok(()),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a write outside the landing ring",
            )),
        }
    }
}

impl Wire for Push {
    type Slab = Registered;

    fn slab(&mut self, bytes: usize) -> io::Result<Registered> {
        Registered::map(&self.domain, bytes, Access::Staging)
    }

    fn write(&mut self, at: u64, slab: &Registered, range: Range<usize>) -> io::Result<()> {
        assert!(range.end <= slab.len());
        self.inside_ring(at, range.len())?;
        let transfer = Transfer {
            op: Op::Write,
            id: WRITE,
            local: slab.address(range.start),
            lkey: slab.lkey(),
            remote: self.landing.ring_at + at,
            rkey: self.landing.ring_rkey,
            len: u32::try_from(range.len()).map_err(io::Error::other)?,
        };
        self.post(&transfer)
    }

    fn completed(&mut self) -> io::Result<u64> {
        self.reap()?;
        Ok(self.completed)
    }

    fn consumed(&mut self) -> io::Result<u64> {
        let transfer = Transfer {
            op: Op::Read,
            id: CONTROL_READ,
            local: self.scratch.address(0),
            lkey: self.scratch.lkey(),
            remote: self.landing.control_at,
            rkey: self.landing.control_rkey,
            len: CONTROL_WORD as u32,
        };
        self.post(&transfer)?;
        self.control_read = ControlRead::Pending;
        while self.control_read == ControlRead::Pending {
            self.reap()?;
            hint::spin_loop();
        }
        Ok(self.control_word())
    }
}
