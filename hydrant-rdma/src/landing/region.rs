#[cfg(all(target_arch = "x86_64", not(miri)))]
use std::arch::x86_64::{_MM_HINT_T0, _mm_prefetch};
use {
    super::{
        frame::{CONTROL_BYTES, LINE, WORD},
        sum::{Sum, WORDS},
    },
    hydrant::{journal::Plain, racy::atomic_copy_relaxed},
    std::{
        array, io,
        mem::MaybeUninit,
        ptr::{self, NonNull},
        sync::atomic::{
            AtomicU64,
            Ordering::{Acquire, Relaxed, Release},
        },
    },
};

const LARGEST_PAGE: usize = 64 << 10;
const RING_AT: usize = LARGEST_PAGE;
/// How many lines ahead of the one it copies `copy_summed` asks the ring for: one small page.
///
/// The frames a reader copies were just written by the device, so they are in no cache, and the processor's own prefetching falls behind on them while the copy's destination sits in the nearest caches. Asking this far ahead by hand takes a third off the copy of a frame of 64 KiB that follows another, and half off one that follows nothing. Only lines of the frame itself are asked for.
const AHEAD: usize = 64;
/// The fewest lines of a frame `copy_summed` prefetches in, 32 KiB: in a shorter frame that follows another at once, asking ahead costs more than it saves, because the processor's own prefetching then starts each frame from nothing.
const LED_FROM: usize = 512;

const _: () = assert!(CONTROL_BYTES <= RING_AT);

pub(super) struct Region {
    at: NonNull<u8>,
    mapping: NonNull<u8>,
    mapped: usize,
    capacity: usize,
}

// SAFETY: the region is owned memory that only the owner and the remote writer touch, and the owner reaches it through `&mut self` or atomics
unsafe impl Send for Region {}

impl Region {
    pub(super) fn zeroed(capacity: usize) -> io::Result<Self> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidInput);
        let len = RING_AT.checked_add(capacity).ok_or_else(invalid)?;
        let mapped = len.checked_add(LARGEST_PAGE).ok_or_else(invalid)?;
        // SAFETY: a fresh private anonymous mapping that aliases nothing
        let mapping = unsafe {
            libc::mmap(
                ptr::null_mut(),
                mapped,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if mapping == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let mapping = NonNull::new(mapping.cast::<u8>()).ok_or_else(io::Error::last_os_error)?;
        let lead = mapping.addr().get().next_multiple_of(LARGEST_PAGE) - mapping.addr().get();
        let region = Self {
            // SAFETY: `lead` is under one largest page, and the mapping holds one more than the control line and the ring need
            at: unsafe { mapping.add(lead) },
            mapping,
            mapped,
            capacity,
        };
        region.keep_from_children()?;
        Ok(region)
    }

    #[cfg(all(target_os = "linux", not(miri)))]
    fn keep_from_children(&self) -> io::Result<()> {
        let mapping = self.mapping.as_ptr().cast();
        // SAFETY: the range is the whole mapping this region owns
        match unsafe { libc::madvise(mapping, self.mapped, libc::MADV_DONTFORK) } {
            0 => Ok(()),
            _ => Err(io::Error::last_os_error()),
        }
    }

    #[cfg(any(not(target_os = "linux"), miri))]
    fn keep_from_children(&self) -> io::Result<()> {
        Ok(())
    }

    pub(super) fn control_at(&self) -> NonNull<u8> {
        self.at
    }

    pub(super) fn ring_at(&self) -> NonNull<u8> {
        // SAFETY: the ring starts on the page after the control line, inside the allocation
        unsafe { self.at.add(RING_AT) }
    }

    pub(super) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(super) fn store_consumed(&self, consumed: u64) {
        self.consumed().store(consumed.to_le(), Release);
    }

    pub(super) fn word(&self, at: usize) -> u64 {
        u64::from_le(self.atomic(at).load(Acquire))
    }

    /// Zeroes the two words of the line at `at` that can hold a seal: its first, where a frame starts, and its last, where one ends.
    pub(super) fn clear(&self, at: usize) {
        self.atomic(at).store(0, Relaxed);
        self.atomic(at + LINE - WORD).store(0, Relaxed);
    }

    /// The eight words of the line at `at` as they are now, which the caller trusts only once a sum over them matches.
    pub(super) fn line(&self, at: usize) -> [u64; WORDS] {
        assert!(at.is_multiple_of(LINE) && at + LINE <= self.capacity);
        // SAFETY: the line is inside the ring, which starts on a page, so each of its words is aligned and mapped; an atomic load is defined whatever the remote writer is doing to the word
        loaded(unsafe { &*self.ring_at().add(at).as_ptr().cast::<[AtomicU64; WORDS]>() })
    }

    /// Copies the whole lines at `at` into `out` and closes `sum` over them, in one pass: each word is loaded once, stored and summed. In a frame of `LED_FROM` lines or more, the line `AHEAD` of the one copied is prefetched for as long as the frame has one.
    ///
    /// The sum is of the bytes now in `out`, whatever the ring held before or holds after.
    pub(super) fn copy_summed(&self, at: usize, out: &mut [u8], mut sum: Sum) -> u64 {
        let (out, rest) = out.as_chunks_mut::<LINE>();
        assert!(rest.is_empty() && at.is_multiple_of(LINE));
        assert!(at + out.len() * LINE <= self.capacity);
        // SAFETY: the lines are inside the ring, which starts on a page, so each of their words is aligned and mapped; an atomic load is defined whatever the remote writer is doing to the word
        let lines = unsafe {
            let first = self.ring_at().add(at).as_ptr().cast::<[AtomicU64; WORDS]>();
            std::slice::from_raw_parts(first, out.len())
        };
        let (Some((last, earlier)), Some((last_out, earlier_out))) =
            (lines.split_last(), out.split_last_mut())
        else {
            return sum.close([0; WORDS]);
        };
        let ahead = match lines.len() < LED_FROM {
            true => lines.len(),
            false => AHEAD,
        };
        let led = lines.len().saturating_sub(ahead);
        let far = lines.iter().skip(ahead);
        for ((line, out), far) in earlier.iter().zip(earlier_out.iter_mut()).zip(far) {
            prefetch(far);
            sum.line(moved(line, out));
        }
        let near = earlier.get(led..).unwrap_or_default();
        let near_out = earlier_out.get_mut(led..).unwrap_or_default();
        for (line, out) in near.iter().zip(near_out) {
            sum.line(moved(line, out));
        }
        sum.close(moved(last, last_out))
    }

    pub(super) fn copy(&self, at: usize, out: &mut [u8]) {
        assert!(at + out.len() <= self.capacity);
        // SAFETY: the range is inside the ring, which only the remote writer, outside this program, writes; `out` is an exclusive borrow of `out.len()` bytes outside the ring
        unsafe {
            atomic_copy_relaxed(
                self.ring_at().add(at).as_ptr(),
                out.as_mut_ptr().cast(),
                out.len(),
            )
        };
    }

    /// The bytes of the ring themselves, for a reader whose caller vouched for the exporter.
    ///
    /// The slice is sound only while nothing writes the range: the reader lends bytes of a frame whose sum it checked and has not released, and whoever built the reader with `Payloads::Lent` promised through `trusting` that the exporter leaves such bytes alone.
    pub(super) fn bytes(&self, at: usize, len: usize) -> &[u8] {
        assert!(at + len <= self.capacity);
        // SAFETY: the range is inside the ring; the reader has not counted it consumed, so by the promise made to `trusting` the remote writer does not write it, and the reader's own clearing needs `&mut` on the reader, which ends this borrow first
        unsafe { std::slice::from_raw_parts(self.ring_at().add(at).as_ptr(), len) }
    }

    pub(super) fn copy_into(&self, at: usize, len: usize, out: &mut Vec<u8>) {
        assert!(at + len <= self.capacity);
        out.clear();
        out.reserve(len);
        // SAFETY: as in `copy`, the cleared vector reserved room for `len` bytes, and the copy initialised that many
        unsafe {
            let spare = out.spare_capacity_mut().as_mut_ptr();
            atomic_copy_relaxed(self.ring_at().add(at).as_ptr(), spare, len);
            out.set_len(len);
        }
    }

    pub(super) fn read<T: Plain>(&self, at: usize) -> T {
        assert!(at + size_of::<T>() <= self.capacity);
        let mut value = MaybeUninit::<T>::uninit();
        // SAFETY: the range is inside the ring, which only the remote writer, outside this program, writes; `value` is this function's own and holds `size_of::<T>()` bytes, all of which the copy initialises, and `Plain` makes any bytes a valid `T`
        unsafe {
            atomic_copy_relaxed(
                self.ring_at().add(at).as_ptr(),
                value.as_mut_ptr().cast(),
                size_of::<T>(),
            );
            value.assume_init()
        }
    }

    fn atomic(&self, at: usize) -> &AtomicU64 {
        assert!(at.is_multiple_of(WORD) && at + WORD <= self.capacity);
        // SAFETY: the word is aligned and inside the ring, and an atomic may be shared with a writer outside this program
        unsafe { &*self.ring_at().add(at).as_ptr().cast::<AtomicU64>() }
    }

    fn consumed(&self) -> &AtomicU64 {
        // SAFETY: the control line starts the page-aligned allocation and holds the consumed word
        unsafe { &*self.at.as_ptr().cast::<AtomicU64>() }
    }
}

fn loaded(line: &[AtomicU64; WORDS]) -> [u64; WORDS] {
    array::from_fn(|word| u64::from_le(line[word].load(Relaxed)))
}

#[cfg(all(target_arch = "x86_64", not(miri)))]
fn prefetch(line: &[AtomicU64; WORDS]) {
    // SAFETY: a prefetch reads nothing into the program and never faults or writes
    unsafe { _mm_prefetch::<_MM_HINT_T0>(ptr::from_ref(line).cast()) };
}

#[cfg(any(not(target_arch = "x86_64"), miri))]
fn prefetch(_line: &[AtomicU64; WORDS]) {}

/// Loads the words of `line` once, stores them in `out` and returns them.
fn moved(line: &[AtomicU64; WORDS], out: &mut [u8; LINE]) -> [u64; WORDS] {
    let words = loaded(line);
    store(out, words);
    words
}

fn store(line: &mut [u8; LINE], words: [u64; WORDS]) {
    let (bytes, _) = line.as_chunks_mut::<WORD>();
    for (bytes, word) in bytes.iter_mut().zip(words) {
        *bytes = word.to_le_bytes();
    }
}

impl Drop for Region {
    fn drop(&mut self) {
        // SAFETY: `mapping` and `mapped` describe the mapping made in `zeroed`; a region still registered on it keeps its pages pinned until it is deregistered
        unsafe { libc::munmap(self.mapping.as_ptr().cast(), self.mapped) };
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::{Key, sum::Seed},
        *,
    };

    const CAPACITY: usize = 1 << 20;
    const FILL_STRIDE: u64 = 0x9E37_79B9_7F4A_7C15;
    const FRAME_AT: usize = 3 * LINE;
    const FRAMES: [usize; 9] = [
        1,
        2,
        AHEAD,
        AHEAD + 1,
        LED_FROM - 1,
        LED_FROM,
        LED_FROM + 1,
        LED_FROM + AHEAD,
        2 * LED_FROM + 1,
    ];

    #[test]
    fn the_ring_starts_on_a_page_of_its_own_after_the_control_line() {
        let region = Region::zeroed(CAPACITY).unwrap();
        let control = region.control_at().as_ptr() as usize;
        let ring = region.ring_at().as_ptr() as usize;

        assert!(control.is_multiple_of(LARGEST_PAGE) && ring.is_multiple_of(LARGEST_PAGE));
        assert!(ring >= control + CONTROL_BYTES);
    }

    #[test]
    fn a_fresh_region_reads_zero_through_its_last_word_and_takes_a_store_there() {
        let region = Region::zeroed(CAPACITY).unwrap();
        let last = CAPACITY - WORD;

        assert_eq!((region.word(0), region.word(last)), (0, 0));
        region.atomic(last).store(u64::MAX, Relaxed);
        assert_eq!(region.word(last), u64::MAX);
    }

    #[test]
    fn a_frame_of_any_length_around_where_prefetching_starts_is_copied_whole_and_summed_as_copied()
    {
        let region = Region::zeroed(CAPACITY).unwrap();
        let longest = FRAME_AT + FRAMES[FRAMES.len() - 1] * LINE;
        for word in 0..longest / WORD {
            let filled = (word as u64).wrapping_mul(FILL_STRIDE);
            region.atomic(word * WORD).store(filled, Relaxed);
        }
        let seed = Seed::of(Key::random());

        for lines in FRAMES {
            let mut out = vec![0; lines * LINE];
            let mut ring = vec![0; lines * LINE];

            let sum = region.copy_summed(FRAME_AT, &mut out, seed.sum());
            region.copy(FRAME_AT, &mut ring);

            assert_eq!(out, ring, "{lines} lines");
            assert_eq!(sum, seed.sum_of(&out), "{lines} lines");
        }
    }
}
