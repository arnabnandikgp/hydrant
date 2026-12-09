mod attach;
mod interleaving;
mod large;
#[cfg(all(target_os = "linux", not(miri)))]
mod linux;
mod parking;
mod reading;
mod replay;
mod soundness;

use {
    super::{Copied, Follower, Next, memory::Memory},
    crate::journal::{Cause, KindRef, Observer, Opened, Port, Read, SweepStats, Writer, open_tiny},
    std::{
        cell::{Cell, RefCell},
        rc::Rc,
    },
};

pub(super) const SEGMENT: usize = 4096;
pub(super) const POOL: usize = 8;
pub(super) const SCHEMA: u64 = 0;
pub(super) const SMALL: usize = 20;
pub(super) const BIG: usize = 1500;
pub(super) const FLOOD: usize = 16 * SEGMENT / 128;
pub(super) const STEP_EVERY: usize = if cfg!(miri) { 23 } else { 1 };

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Id(pub(super) u64);

// SAFETY: a `u64` newtype is valid for any bits
unsafe impl crate::journal::Plain for Id {}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Row {
    Event {
        seq: u64,
        id: u64,
        position: u64,
        bytes: Vec<u8>,
    },
    Gap {
        cause: Cause,
        resume: u64,
    },
}

pub(super) fn fill(id: u64) -> u8 {
    (id % 251) as u8 + 1
}

#[derive(Clone)]
pub(super) struct Rig {
    pub(super) writer: Rc<RefCell<Writer<Id>>>,
    pub(super) observer: Observer<Id>,
    next: Rc<Cell<u64>>,
    port: Rc<RefCell<Option<Port<Id>>>>,
}

impl Rig {
    pub(super) fn new() -> Self {
        let Opened {
            writer,
            mut ports,
            observer,
        } = open_tiny::<Id>(SEGMENT, POOL, 1);
        Self {
            writer: Rc::new(RefCell::new(writer)),
            observer,
            next: Rc::new(Cell::new(0)),
            port: Rc::new(RefCell::new(ports.pop())),
        }
    }

    pub(super) fn put(&self, len: usize) -> u64 {
        let id = self.next.get();
        self.next.set(id + 1);
        self.writer
            .borrow_mut()
            .put(&vec![fill(id); len], Id(id), id);
        id
    }

    pub(super) fn put_many(&self, count: usize, len: usize) {
        (0..count).for_each(|_| {
            self.put(len);
        });
        self.publish();
    }

    pub(super) fn publish(&self) {
        self.writer.borrow_mut().end_sweep(SweepStats::default());
    }

    pub(super) fn flood(&self) {
        (0..FLOOD).for_each(|_| {
            self.put(0);
        });
        self.publish();
    }

    pub(super) fn memory(&self) -> Memory<Id> {
        Memory::of(&self.observer)
    }

    pub(super) fn follower(&self) -> Follower<Id, Memory<Id>> {
        Follower::over(self.memory(), SCHEMA).expect("an attachable journal")
    }

    pub(super) fn follower_from_start(&self) -> Follower<Id, Memory<Id>> {
        let mut follower = self.follower();
        follower.cursor = 0;
        follower
    }

    pub(super) fn oracle_port(&self) -> Port<Id> {
        self.port.borrow_mut().take().expect("the port is unused")
    }

    pub(super) fn oracle(&self) -> Vec<Row> {
        let mut port = self.oracle_port();
        let mut cursor = port.start();
        let mut rows = Vec::new();
        loop {
            match port.read(&mut cursor) {
                Read::Record(record) => rows.push(match record.kind() {
                    KindRef::Event(event) => Row::Event {
                        seq: record.seq(),
                        id: event.meta.0,
                        position: event.position,
                        bytes: event.payload.bytes().to_vec(),
                    },
                    KindRef::Gap { cause, resume } => Row::Gap { cause, resume },
                }),
                Read::Lapped { .. } => {}
                Read::Idle | Read::Ended(_) => return rows,
            }
        }
    }
}

pub(super) fn drain<T: super::Transport>(follower: &mut Follower<Id, T>) -> Vec<Row> {
    let mut rows = Vec::new();
    loop {
        let (seq, meta, position, len) = match follower.next() {
            Next::Event(event) => (event.seq, *event.meta, event.position, event.len),
            Next::Gap { cause, resume } => {
                rows.push(Row::Gap { cause, resume });
                continue;
            }
            Next::Idle | Next::Ended(_) => return rows,
            other => panic!("unexpected {other:?}"),
        };
        let mut bytes = vec![0; len];
        assert_eq!(follower.copy(0..len, &mut bytes), Copied::Whole);
        rows.push(Row::Event {
            seq,
            id: meta.0,
            position,
            bytes,
        });
    }
}
