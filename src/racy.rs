//! Copies out of memory that another process or a device may be writing.

use core::{
    mem::MaybeUninit,
    sync::atomic::{AtomicU8, AtomicU64, Ordering::Relaxed},
};

const WORD: usize = size_of::<u64>();

/// Copies `len` bytes from `src` to `dst`, reading the source with relaxed atomic loads.
///
/// A plain copy of bytes that a writer outside this thread may change is a data race, whatever is checked afterwards. An atomic load is not: it returns some value the byte or word held, and the caller validates what it copied (a seqlock stamp, a seal, a checksum) before it trusts it. A copy that overlaps a write may hold bytes of both the old and the new contents.
///
/// # Safety
///
/// - `src` is valid for reads of `len` bytes and stays mapped for the call.
/// - Every concurrent write to those bytes comes from outside the Rust program (another process, the kernel, a device) or is itself atomic.
/// - `dst` is valid for writes of `len` bytes, and nothing else reads or writes them during the call.
/// - The two ranges do not overlap.
pub unsafe fn atomic_copy_relaxed(src: *const u8, dst: *mut MaybeUninit<u8>, len: usize) {
    let lead = src.align_offset(WORD).min(len);
    let words = (len - lead) / WORD;
    let tail = lead + words * WORD;
    // SAFETY: every offset below is less than `len`, which both ranges cover
    let byte = |at: usize| unsafe {
        // SAFETY: the source byte is readable, and a byte is always aligned for `AtomicU8`
        let value = AtomicU8::from_ptr(src.add(at).cast_mut()).load(Relaxed);
        dst.add(at).write(MaybeUninit::new(value));
    };
    (0..lead).for_each(byte);
    for word in 0..words {
        let at = lead + word * WORD;
        // SAFETY: `at + WORD <= tail <= len`, so both words lie inside their ranges; `src + lead` is aligned for a word and `at - lead` is a multiple of one; a relaxed load of a word no wider than a pointer is defined on memory mapped read-only; the destination is written unaligned
        unsafe {
            let value = AtomicU64::from_ptr(src.add(at).cast_mut().cast()).load(Relaxed);
            dst.add(at).cast::<u64>().write_unaligned(value);
        }
    }
    (tail..len).for_each(byte);
}

#[cfg(test)]
mod tests {
    use {super::*, core::mem::MaybeUninit};

    fn copied(source: &[u8]) -> Vec<u8> {
        let mut out = vec![MaybeUninit::<u8>::uninit(); source.len()];
        // SAFETY: both ranges hold `source.len()` bytes, nothing writes the source, and the vector is this function's own
        unsafe { atomic_copy_relaxed(source.as_ptr(), out.as_mut_ptr(), source.len()) };
        // SAFETY: the copy initialised every byte
        out.into_iter()
            .map(|byte| unsafe { byte.assume_init() })
            .collect()
    }

    #[test]
    fn every_length_at_every_alignment_copies_the_same_bytes() {
        let source: Vec<u8> = (0..64u8).map(|byte| byte.wrapping_mul(37) ^ 0xa5).collect();
        for start in 0..WORD + 1 {
            for len in 0..source.len() - start + 1 {
                let range = &source[start..start + len];
                assert_eq!(copied(range), range, "start {start} len {len}");
            }
        }
    }

    #[test]
    fn nothing_past_the_length_is_written() {
        let source = [0xffu8; 24];
        let mut out = [MaybeUninit::new(0u8); 24];
        // SAFETY: both arrays hold more than the 13 bytes copied from offset 3 to offset 1
        unsafe { atomic_copy_relaxed(source.as_ptr().add(3), out.as_mut_ptr().add(1), 13) };
        // SAFETY: the array was initialised whole before the copy
        let out = out.map(|byte| unsafe { byte.assume_init() });
        assert_eq!(out[0], 0);
        assert_eq!(out[1..14], [0xff; 13]);
        assert_eq!(out[14..], [0; 10]);
    }
}
