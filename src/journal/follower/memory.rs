use {
    super::{
        Parked,
        geometry::FILE_LEN_AT,
        transport::{Spare, Transport, Width},
    },
    crate::journal::{Journal, Observer},
    std::{
        cell::{Cell, RefCell},
        collections::VecDeque,
        io,
        sync::{
            Arc,
            atomic::{AtomicU32, AtomicU64, Ordering::SeqCst},
        },
    },
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Op {
    Load(usize),
    Copy { at: u64, len: usize },
    Park(u64),
}

type Hook = Box<dyn FnMut(Op)>;

pub(crate) struct Memory<M> {
    journal: Arc<Journal<M>>,
    hook: RefCell<Option<Hook>>,
    parks: RefCell<VecDeque<Parked>>,
    ops: RefCell<Vec<Op>>,
    dead: Cell<bool>,
}

impl<M> Memory<M> {
    pub(crate) fn of(observer: &Observer<M>) -> Self {
        Self {
            journal: Arc::clone(&observer.journal),
            hook: RefCell::new(None),
            parks: RefCell::default(),
            ops: RefCell::default(),
            dead: Cell::new(false),
        }
    }

    pub(crate) fn after_each(&self, hook: impl FnMut(Op) + 'static) {
        *self.hook.borrow_mut() = Some(Box::new(hook));
    }

    pub(super) fn script_parks(&self, parks: impl IntoIterator<Item = Parked>) {
        self.parks.borrow_mut().extend(parks);
    }

    pub(super) fn kill_daemon(&self) {
        self.dead.set(true);
    }

    pub(super) fn operations(&self) -> Vec<Op> {
        self.ops.borrow().clone()
    }

    fn done(&self, op: Op) {
        self.ops.borrow_mut().push(op);
        if let Some(hook) = self.hook.borrow_mut().as_mut() {
            hook(op);
        }
    }

    fn file_len(&self) -> u64 {
        let region = &self.journal.layout.region;
        // SAFETY: the header word lies in the region, aligned, and is written once at init
        unsafe { &*region.at(FILE_LEN_AT).as_ptr().cast::<AtomicU64>() }.load(SeqCst)
    }
}

impl<M> Transport for Memory<M> {
    fn load(&self, at: usize, width: Width) -> u64 {
        let region = &self.journal.layout.region;
        let word = region.at(at).as_ptr();
        let value = match width {
            // SAFETY: the follower loads only words of the control region, which are aligned atomics of this width
            Width::Half => u64::from(unsafe { &*word.cast::<AtomicU32>() }.load(SeqCst)),
            // SAFETY: as above
            Width::Whole => unsafe { &*word.cast::<AtomicU64>() }.load(SeqCst),
        };
        self.done(Op::Load(at));
        value
    }

    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()> {
        let len = out.remaining();
        assert!(
            at + len as u64 <= self.file_len(),
            "a copy stays in the file"
        );
        let source = self.journal.layout.region.at(at as usize).as_ptr();
        // SAFETY: the range lies inside the region, and the tests that read it step the writer only between operations
        unsafe { std::ptr::copy_nonoverlapping(source, out.next_write(), len) };
        // SAFETY: the copy wrote `len` bytes, which is everything that remained, and they are initialised but for the padding of a record, which the writer of this journal, in this process, left unwritten
        unsafe { out.advance(len) };
        self.done(Op::Copy { at, len });
        Ok(())
    }

    fn park(&self, seen: u64) -> Parked {
        self.done(Op::Park(seen));
        self.parks
            .borrow_mut()
            .pop_front()
            .unwrap_or(Parked::TimedOut)
    }

    fn gone(&self) -> bool {
        self.dead.get()
    }
}
