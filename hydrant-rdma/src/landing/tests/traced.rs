use {
    super::super::{Completion, Fanout, Key, LINE, Parting, Posted, Reader, Shape, Wire},
    hydrant::journal::{Copied, Incomplete, Next, Parked, Source},
    std::{
        cell::RefCell,
        io,
        ops::{Deref, DerefMut, Range},
        rc::Rc,
        time::Duration,
    },
};

pub(super) type Log = Rc<RefCell<Vec<&'static str>>>;

pub(super) struct Noted {
    name: &'static str,
    log: Log,
}

impl Noted {
    pub(super) fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Rc::clone(log),
        }
    }
}

impl Drop for Noted {
    fn drop(&mut self) {
        self.log.borrow_mut().push(self.name);
    }
}

pub(super) struct Staging {
    bytes: Box<[u8]>,
    _noted: Noted,
}

impl Deref for Staging {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}

impl DerefMut for Staging {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }
}

pub(super) struct Quiet {
    log: Log,
    _noted: Noted,
}

impl Wire for Quiet {
    type Slab = Staging;
    type Peer = Noted;

    fn slab(&mut self, bytes: usize) -> io::Result<Staging> {
        Ok(Staging {
            bytes: vec![0; bytes].into_boxed_slice(),
            _noted: Noted::new("staging", &self.log),
        })
    }

    fn admit(&mut self, _reader: Reader, _peer: &Noted, _slab: &Staging) -> io::Result<()> {
        Ok(())
    }

    fn write(
        &mut self,
        _reader: Reader,
        _peer: &Noted,
        _at: u64,
        _slab: &Staging,
        _range: Range<usize>,
    ) -> io::Result<Posted> {
        Ok(Posted::Full)
    }

    fn line(
        &mut self,
        _reader: Reader,
        _peer: &Noted,
        _at: u64,
        _line: [u8; LINE],
    ) -> io::Result<Posted> {
        Ok(Posted::Full)
    }

    fn read_consumed(&mut self, _reader: Reader, _peer: &Noted) -> io::Result<Posted> {
        Ok(Posted::Full)
    }

    fn poll(&mut self) -> io::Result<Option<Completion>> {
        Ok(None)
    }

    fn longest_write(&self, _peer: &Noted) -> usize {
        usize::MAX
    }

    fn grace(&self, _peer: &Noted) -> Duration {
        Duration::MAX
    }

    fn close(&mut self, _reader: Reader, _peer: Noted, _parting: Parting) {}
}

pub(super) struct Silent;

impl Source<u64> for Silent {
    fn next(&mut self) -> Next<'_, u64> {
        Next::Idle
    }

    fn copy(&mut self, _range: Range<usize>, _out: &mut [u8]) -> Copied {
        Copied::Refused
    }

    fn copy_into(&mut self, _range: Range<usize>, _out: &mut Vec<u8>) -> Copied {
        Copied::Refused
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

pub(super) fn fanout(log: &Log, shape: Shape) -> Fanout<u64, Silent, Quiet> {
    let wire = Quiet {
        log: Rc::clone(log),
        _noted: Noted::new("wire", log),
    };
    Fanout::new(Silent, wire, shape, Key::random()).unwrap()
}
