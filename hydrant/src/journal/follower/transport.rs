use {
    super::Parked,
    std::{io, mem::MaybeUninit, slice},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Width {
    Half,
    Whole,
}

pub struct Spare<'a> {
    bytes: &'a mut [MaybeUninit<u8>],
    filled: usize,
}

impl<'a> Spare<'a> {
    pub(super) fn over(bytes: &'a mut [MaybeUninit<u8>]) -> Self {
        Self { bytes, filled: 0 }
    }

    pub(super) fn of_initialised(bytes: &'a mut [u8]) -> Self {
        let (at, len) = (bytes.as_mut_ptr(), bytes.len());
        // SAFETY: `MaybeUninit<u8>` has the layout of `u8`, and what is written into a spare is initialised, but for the padding of a record out of the memory of its own writer, which goes to the follower's slot and to no buffer like this one
        Self::over(unsafe { slice::from_raw_parts_mut(at.cast::<MaybeUninit<u8>>(), len) })
    }

    pub(super) fn is_full(&self) -> bool {
        self.filled == self.bytes.len()
    }

    pub fn filled(&self) -> usize {
        self.filled
    }

    pub fn remaining(&self) -> usize {
        self.bytes.len() - self.filled
    }

    pub fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        let room = self.bytes[self.filled..]
            .get_mut(..bytes.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        room.iter_mut()
            .zip(bytes)
            .for_each(|(slot, byte)| *slot = MaybeUninit::new(*byte));
        self.filled += bytes.len();
        Ok(())
    }

    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn next_write(&mut self) -> *mut u8 {
        self.bytes[self.filled..].as_mut_ptr().cast()
    }

    /// Counts `written` more bytes as filled.
    ///
    /// # Safety
    ///
    /// The first `written` bytes at `next_write` were written, and `written` is at most `remaining`. Each of them is initialised, unless it is padding of a record copied out of the memory of the journal's own writer, which leaves it unwritten: such a copy is for the follower's slot, which claims no byte initialised.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) unsafe fn advance(&mut self, written: usize) {
        self.filled += written.min(self.remaining());
    }
}

/// Loads the control word `at` bytes into memory that this process may only read, in sequentially consistent order.
///
/// No atomic is made over the word: an atomic's memory must be valid for writes, which a mapping made read-only and memory behind a shared reference are not.
///
/// # Safety
///
/// `base + at` is aligned for the width, valid for reads of it and mapped for the call, and every concurrent write to the word comes from outside the Rust program.
#[cfg(any(target_os = "linux", test))]
#[inline(always)]
pub(crate) unsafe fn load_mapped(base: *const u8, at: usize, width: Width) -> u64 {
    // SAFETY: the caller aligned and mapped the word of this width
    unsafe {
        match width {
            Width::Half => u64::from(crate::racy::load_u32(base, at)),
            Width::Whole => crate::racy::load_u64(base, at),
        }
    }
}

pub trait Transport {
    /// The word at `at` lies in the control region and is loaded sequentially consistently.
    fn load(&self, at: usize, width: Width) -> u64;

    /// The range was bounds-checked by the caller, and no load after the copy may move before it.
    fn copy(&self, at: u64, out: &mut Spare<'_>) -> io::Result<()>;

    /// Publishes the wish to be woken past `seen` before it rechecks the head and sleeps.
    fn park(&self, seen: u64) -> Parked;

    /// Asks the processor for the bytes at `at..at + len`, which a copy is about to read. It is a hint: any range is harmless, and a transport without memory to ask for does nothing.
    fn prefetch(&self, _at: u64, _len: usize) {}

    /// It answers true only when the daemon behind the journal has certainly exited.
    fn gone(&self) -> bool {
        false
    }
}
