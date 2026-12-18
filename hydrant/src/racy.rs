//! Copies out of memory that another process or a device may be writing.

use core::{mem::MaybeUninit, ops::Range};

const WORD: usize = size_of::<u64>();
const HALF: usize = size_of::<u32>();
const QUAD: usize = 4 * WORD;

/// The loads a copy is made of, each one instruction that reads the source and writes none of it.
///
/// An atomic of the standard library is made from a pointer that must be valid for writes too. The pointer of a shared reference is not, and of a mapping made read-only the library promises no more than that a relaxed load of a word or less does not fault. A load written in assembly asks only that the address be mapped for reading, and what another process does to the memory meanwhile is nothing the compiler reasons about.
///
/// The blocks that only load are `readonly`, because they store nothing. None is `pure`: that would let the compiler merge two loads of one address or move a load past a later check of a seal, as if nothing could change the memory in between.
///
/// `quads` holds its whole loop, stores included, in one block that starts on a cache line: the same loop left to the compiler was laid out across a line in one build and ran at half its speed there.
#[cfg(all(not(miri), target_arch = "x86_64"))]
mod load {
    use core::{arch::asm, mem::MaybeUninit};

    /// Copies `len` bytes, a multiple of 64 and not zero, 64 bytes an iteration through two 32-byte registers: a quarter of the instructions of [`quads`], so that a copy out of lines another core holds has all of them in flight at once.
    ///
    /// # Safety
    ///
    /// As [`quads`], and the processor has AVX.
    #[target_feature(enable = "avx")]
    #[inline]
    pub(super) unsafe fn wide(src: *const u8, dst: *mut MaybeUninit<u8>, len: usize) {
        // SAFETY: the caller's contract: both ranges are `len` long, and the loads only read
        unsafe {
            asm!(
                ".p2align 6",
                "2:",
                "vmovdqu {a}, ymmword ptr [{src} + {at}]",
                "vmovdqu {b}, ymmword ptr [{src} + {at} + 32]",
                "vmovdqu ymmword ptr [{dst} + {at}], {a}",
                "vmovdqu ymmword ptr [{dst} + {at} + 32], {b}",
                "add {at}, 64",
                "cmp {at}, {len}",
                "jb 2b",
                "vzeroupper",
                src = in(reg) src,
                dst = in(reg) dst,
                len = in(reg) len,
                at = inout(reg) 0usize => _,
                a = out(ymm_reg) _,
                b = out(ymm_reg) _,
                options(nostack),
            );
        }
    }

    /// Whether [`wide`] may run here. The answer is cached by the standard library after the first call.
    #[inline(always)]
    pub(super) fn has_wide() -> bool {
        std::arch::is_x86_feature_detected!("avx")
    }

    /// # Safety
    ///
    /// `at` is mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn byte(at: *const u8) -> u8 {
        let value: u8;
        // SAFETY: the instruction reads the one byte the caller mapped and writes only the output register
        unsafe {
            asm!(
                "mov {value}, byte ptr [{at}]",
                at = in(reg) at,
                value = lateout(reg_byte) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// # Safety
    ///
    /// `at` is mapped for reading for four bytes.
    #[inline(always)]
    pub(super) unsafe fn half(at: *const u8) -> u32 {
        let value: u32;
        // SAFETY: the instruction reads the four bytes the caller mapped, which need no alignment on this processor, and writes only the output register
        unsafe {
            asm!(
                "mov {value:e}, dword ptr [{at}]",
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// # Safety
    ///
    /// `at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn word(at: *const u64) -> u64 {
        let value: u64;
        // SAFETY: the instruction reads the one word the caller mapped and writes only the output register
        unsafe {
            asm!(
                "mov {value}, qword ptr [{at}]",
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// A load of the aligned word `at` bytes from `base` that is ordered as a sequentially consistent one: on this processor every load is. The address is formed by the instruction, as it is for a load of an atomic.
    ///
    /// # Safety
    ///
    /// `base + at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn ordered_word(base: *const u8, at: usize) -> u64 {
        let value: u64;
        // SAFETY: the instruction reads the one aligned word the caller mapped and writes only the output register
        unsafe {
            asm!(
                "mov {value}, qword ptr [{base} + {at}]",
                base = in(reg) base,
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// As `ordered_word`, of four bytes.
    ///
    /// # Safety
    ///
    /// `base + at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn ordered_half(base: *const u8, at: usize) -> u32 {
        let value: u32;
        // SAFETY: the instruction reads the four aligned bytes the caller mapped and writes only the output register
        unsafe {
            asm!(
                "mov {value:e}, dword ptr [{base} + {at}]",
                base = in(reg) base,
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// Copies `len` bytes, a multiple of four words and not zero, a word at a time.
    ///
    /// # Safety
    ///
    /// `src` is aligned and mapped for reading for `len` bytes, `dst` is valid for writes of `len` bytes that nothing else reaches, and `len` is a multiple of four words and at least that.
    #[inline(always)]
    pub(super) unsafe fn quads(src: *const u64, dst: *mut MaybeUninit<u8>, len: usize) {
        // SAFETY: the loop runs `at` from zero to `len` in steps of four words, at least once, so every load is of a word the caller mapped and every store is inside the destination; a store needs no alignment on this processor; the block changes the flags and the two registers it declares, and uses no stack
        unsafe {
            asm!(
                ".p2align 6",
                "2:",
                "mov {word}, qword ptr [{src} + {at}]",
                "mov qword ptr [{dst} + {at}], {word}",
                "mov {word}, qword ptr [{src} + {at} + 8]",
                "mov qword ptr [{dst} + {at} + 8], {word}",
                "mov {word}, qword ptr [{src} + {at} + 16]",
                "mov qword ptr [{dst} + {at} + 16], {word}",
                "mov {word}, qword ptr [{src} + {at} + 24]",
                "mov qword ptr [{dst} + {at} + 24], {word}",
                "add {at}, 32",
                "cmp {at}, {len}",
                "jb 2b",
                src = in(reg) src,
                dst = in(reg) dst,
                len = in(reg) len,
                at = inout(reg) 0usize => _,
                word = out(reg) _,
                options(nostack),
            );
        }
    }
}

#[cfg(all(not(miri), target_arch = "aarch64"))]
mod load {
    use core::{arch::asm, mem::MaybeUninit};

    /// # Safety
    ///
    /// `at` is mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn byte(at: *const u8) -> u8 {
        let value: u32;
        // SAFETY: the instruction reads the one byte the caller mapped and writes only the output register
        unsafe {
            asm!(
                "ldrb {value:w}, [{at}]",
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value as u8
    }

    /// # Safety
    ///
    /// `at` is mapped for reading for four bytes.
    #[inline(always)]
    pub(super) unsafe fn half(at: *const u8) -> u32 {
        let value: u32;
        // SAFETY: the instruction reads the four bytes the caller mapped, which need no alignment on this processor, and writes only the output register
        unsafe {
            asm!(
                "ldr {value:w}, [{at}]",
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// # Safety
    ///
    /// `at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn word(at: *const u64) -> u64 {
        let value: u64;
        // SAFETY: the instruction reads the one word the caller mapped and writes only the output register
        unsafe {
            asm!(
                "ldr {value}, [{at}]",
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// A load of the aligned word `at` bytes from `base` that is ordered as a sequentially consistent one: `ldar`, the instruction such a load of an atomic is compiled to.
    ///
    /// # Safety
    ///
    /// `base + at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn ordered_word(base: *const u8, at: usize) -> u64 {
        // SAFETY: the word lies in the memory the caller mapped
        let at = unsafe { base.add(at) };
        let value: u64;
        // SAFETY: the instruction reads the one aligned word the caller mapped and writes only the output register
        unsafe {
            asm!(
                "ldar {value}, [{at}]",
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// As `ordered_word`, of four bytes.
    ///
    /// # Safety
    ///
    /// `base + at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn ordered_half(base: *const u8, at: usize) -> u32 {
        // SAFETY: the four bytes lie in the memory the caller mapped
        let at = unsafe { base.add(at) };
        let value: u32;
        // SAFETY: the instruction reads the four aligned bytes the caller mapped and writes only the output register
        unsafe {
            asm!(
                "ldar {value:w}, [{at}]",
                at = in(reg) at,
                value = lateout(reg) value,
                options(nostack, preserves_flags, readonly),
            );
        }
        value
    }

    /// Copies `len` bytes, a multiple of four words and not zero, a word at a time.
    ///
    /// # Safety
    ///
    /// `src` is aligned and mapped for reading for `len` bytes, `dst` is valid for writes of `len` bytes that nothing else reaches, and `len` is a multiple of four words and at least that.
    #[inline(always)]
    pub(super) unsafe fn quads(src: *const u64, dst: *mut MaybeUninit<u8>, len: usize) {
        // SAFETY: the loop moves `src` and `dst` on by four words until `src` reaches `end`, at least once, so every load is of a word the caller mapped, a pair being two loads of a word each, and every store is inside the destination; a store needs no alignment on this processor; the block changes the flags and the registers it declares, and uses no stack
        unsafe {
            asm!(
                "2:",
                "ldp {first}, {second}, [{src}]",
                "ldp {third}, {fourth}, [{src}, #16]",
                "add {src}, {src}, #32",
                "stp {first}, {second}, [{dst}]",
                "stp {third}, {fourth}, [{dst}, #16]",
                "add {dst}, {dst}, #32",
                "cmp {src}, {end}",
                "b.lo 2b",
                src = inout(reg) src => _,
                dst = inout(reg) dst => _,
                end = in(reg) src.byte_add(len),
                first = out(reg) _,
                second = out(reg) _,
                third = out(reg) _,
                fourth = out(reg) _,
                options(nostack),
            );
        }
    }
}

#[cfg(not(any(miri, target_arch = "x86_64", target_arch = "aarch64")))]
compile_error!(
    "hydrant::racy has its loads written for x86_64 and for aarch64 only: another processor needs its own `racy::load`"
);

/// The loads under Miri, which runs no assembly and sees no other process.
///
/// A volatile read stores nothing either, so it too is allowed through a pointer that came from a shared reference, and Miri reports a source byte that was never written, which the assembly would have loaded as whatever the memory held.
#[cfg(miri)]
mod load {
    use {super::WORD, core::mem::MaybeUninit};

    /// # Safety
    ///
    /// `at` is mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn byte(at: *const u8) -> u8 {
        // SAFETY: the caller mapped the byte
        unsafe { at.read_volatile() }
    }

    /// # Safety
    ///
    /// `at` is mapped for reading for four bytes.
    #[inline(always)]
    pub(super) unsafe fn half(at: *const u8) -> u32 {
        // SAFETY: the caller mapped the four bytes, and an array of bytes needs no alignment
        u32::from_ne_bytes(unsafe { at.cast::<[u8; 4]>().read_volatile() })
    }

    /// # Safety
    ///
    /// `at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn word(at: *const u64) -> u64 {
        // SAFETY: the caller mapped the word and aligned the pointer
        unsafe { at.read_volatile() }
    }

    /// A load of the aligned word `at` bytes from `base`: Miri runs one thread at a time and sees no other process, so any read is ordered.
    ///
    /// # Safety
    ///
    /// `base + at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn ordered_word(base: *const u8, at: usize) -> u64 {
        // SAFETY: the caller mapped the word and aligned its address
        unsafe { base.add(at).cast::<u64>().read_volatile() }
    }

    /// As `ordered_word`, of four bytes.
    ///
    /// # Safety
    ///
    /// `base + at` is aligned and mapped for reading.
    #[inline(always)]
    pub(super) unsafe fn ordered_half(base: *const u8, at: usize) -> u32 {
        // SAFETY: the caller mapped the four bytes and aligned their address
        unsafe { base.add(at).cast::<u32>().read_volatile() }
    }

    /// Copies `len` bytes, a multiple of four words and not zero, a word at a time.
    ///
    /// # Safety
    ///
    /// `src` is aligned and mapped for reading for `len` bytes, `dst` is valid for writes of `len` bytes that nothing else reaches, and `len` is a multiple of four words and at least that.
    #[inline(always)]
    pub(super) unsafe fn quads(src: *const u64, dst: *mut MaybeUninit<u8>, len: usize) {
        for at in (0..len).step_by(WORD) {
            // SAFETY: `at + WORD <= len`, which the caller mapped for reading from an aligned `src` and made writable at `dst`; the destination is written unaligned
            unsafe {
                dst.add(at)
                    .cast::<u64>()
                    .write_unaligned(word(src.byte_add(at)))
            };
        }
    }
}

/// Loads the aligned word `at` bytes from `base`, ordered as a sequentially consistent load of an atomic is, with the one instruction such a load is compiled to.
///
/// It is for a word of memory this process may only read, which no atomic can be made over: a header word of a journal another process writes. The value is some value the word held.
///
/// # Safety
///
/// - `base + at` lies in the allocation of `base`, is aligned for a `u64`, valid for reads of one and stays mapped for the call.
/// - Every concurrent write to the word comes from outside the Rust program (another process, the kernel, a device).
#[inline(always)]
pub unsafe fn load_u64(base: *const u8, at: usize) -> u64 {
    // SAFETY: the caller aligned and mapped the word
    unsafe { load::ordered_word(base, at) }
}

/// As `load_u64`, of four bytes.
///
/// # Safety
///
/// - `base + at` lies in the allocation of `base`, is aligned for a `u32`, valid for reads of one and stays mapped for the call.
/// - Every concurrent write to the word comes from outside the Rust program (another process, the kernel, a device).
#[inline(always)]
pub unsafe fn load_u32(base: *const u8, at: usize) -> u32 {
    // SAFETY: the caller aligned and mapped the four bytes
    unsafe { load::ordered_half(base, at) }
}

/// Copies `len` bytes from `src` to `dst`, reading the source with loads that are each one instruction and never write.
///
/// A plain copy of bytes that a writer outside this thread may change is a data race, whatever is checked afterwards. A load in assembly is not: it returns some value the byte or the aligned word held, and the caller validates what it copied (a seqlock stamp, a seal, a checksum) before it trusts it. A copy that overlaps a write may hold bytes of both the old and the new contents.
///
/// The source needs only to be readable: a mapping made with `PROT_READ` alone and the bytes behind a shared reference are both sources. The name is from when the loads were relaxed atomics of the standard library, whose pointer must be valid for writes as well.
///
/// # Safety
///
/// - `src` is valid for reads of `len` bytes and stays mapped for the call.
/// - Every concurrent write to those bytes comes from outside the Rust program (another process, the kernel, a device).
/// - `dst` is valid for writes of `len` bytes, and nothing else reads or writes them during the call.
/// - The two ranges do not overlap.
pub unsafe fn atomic_copy_relaxed(src: *const u8, dst: *mut MaybeUninit<u8>, len: usize) {
    #[cfg(all(not(miri), target_arch = "x86_64"))]
    if len >= WIDE_FROM && load::has_wide() {
        let body = len / WIDE * WIDE;
        // SAFETY: `body <= len`, so the run lies inside both ranges, is a multiple of 64 and not zero, and the processor has AVX
        unsafe { load::wide(src, dst, body) };
        // SAFETY: the rest lies inside both ranges, after the run
        unsafe { copy_words(src.add(body), dst.add(body), len - body) };
        return;
    }
    // SAFETY: the caller's contract
    unsafe { copy_words(src, dst, len) }
}

/// The bytes a wide copy moves an iteration.
#[cfg(all(not(miri), target_arch = "x86_64"))]
const WIDE: usize = 64;
/// Below this a copy takes the word loop: a record or a short payload is a few iterations of it either way.
#[cfg(all(not(miri), target_arch = "x86_64"))]
const WIDE_FROM: usize = 256;

/// [`atomic_copy_relaxed`] a word at a time, four to an iteration.
///
/// # Safety
///
/// As [`atomic_copy_relaxed`].
#[inline(always)]
unsafe fn copy_words(src: *const u8, dst: *mut MaybeUninit<u8>, len: usize) {
    let lead = src.align_offset(WORD).min(len);
    let quads = lead + (len - lead) / QUAD * QUAD;
    let tail = lead + (len - lead) / WORD * WORD;
    if lead > 0 {
        // SAFETY: `lead <= len`, which both ranges cover
        unsafe { edge(src, dst, 0..lead) };
    }
    if quads > lead {
        // SAFETY: `lead < quads <= len`, so the run lies inside both ranges and is a multiple of four words, not zero; `src + lead` is aligned for a word
        unsafe { load::quads(src.add(lead).cast(), dst.add(lead), quads - lead) };
    }
    let mut at = quads;
    if tail - at >= 2 * WORD {
        // SAFETY: `at + 2 * WORD <= tail <= len`, so the two words lie inside both ranges, and the source is aligned as below; the destination is written unaligned
        unsafe {
            let pair = [
                load::word(src.add(at).cast()),
                load::word(src.add(at + WORD).cast()),
            ];
            dst.add(at).cast::<[u64; 2]>().write_unaligned(pair);
        }
        at += 2 * WORD;
    }
    if tail - at >= WORD {
        // SAFETY: `at + WORD <= tail <= len`, so the word lies inside both ranges; `src + lead` is aligned for a word and `at - lead` is a multiple of one; the destination is written unaligned
        unsafe {
            dst.add(at)
                .cast::<u64>()
                .write_unaligned(load::word(src.add(at).cast()));
        }
    }
    if tail < len {
        // SAFETY: `tail <= len`, which both ranges cover
        unsafe { edge(src, dst, tail..len) };
    }
}

/// Copies the bytes short of a word at either end of a copy: four with one load when there are as many, and the rest one by one.
///
/// # Safety
///
/// `src` is mapped for reading and `dst` valid for writes over `range`, which is shorter than a word.
#[inline(always)]
unsafe fn edge(src: *const u8, dst: *mut MaybeUninit<u8>, range: Range<usize>) {
    let Range { mut start, end } = range;
    if end - start >= HALF {
        // SAFETY: the four bytes from `start` lie inside the range, and the destination is written unaligned
        unsafe {
            dst.add(start)
                .cast::<u32>()
                .write_unaligned(load::half(src.add(start)));
        }
        start += HALF;
    }
    for at in start..end {
        // SAFETY: `at` lies inside the range
        unsafe { dst.add(at).write(MaybeUninit::new(load::byte(src.add(at)))) };
    }
}

#[cfg(test)]
mod tests {
    use {super::*, core::mem::MaybeUninit};

    const LONGEST: u8 = if cfg!(miri) { 80 } else { 200 };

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
        let source: Vec<u8> = (0..LONGEST)
            .map(|byte| byte.wrapping_mul(37) ^ 0xa5)
            .collect();
        for start in 0..WORD + 1 {
            for len in 0..source.len() - start + 1 {
                let range = &source[start..start + len];
                assert_eq!(copied(range), range, "start {start} len {len}");
            }
        }
    }

    #[test]
    fn bytes_behind_a_shared_reference_are_copied_without_a_permission_to_write_them() {
        static SOURCE: [u8; 41] = [0x3c; 41];
        let shared: &[u8] = &SOURCE;

        assert_eq!(copied(shared), SOURCE);
        assert_eq!(copied(&shared[3..38]), SOURCE[3..38]);
    }

    #[cfg(all(target_os = "linux", not(miri)))]
    #[test]
    fn a_mapping_that_may_only_be_read_is_copied_and_its_words_are_loaded() {
        const LEN: usize = 4096;
        let mapping = |protection, flags, file| {
            // SAFETY: a fresh mapping of one page, anonymous or of the descriptor given, that aliases nothing
            let mapped =
                unsafe { libc::mmap(std::ptr::null_mut(), LEN, protection, flags, file, 0) };
            assert_ne!(mapped, libc::MAP_FAILED);
            mapped.cast::<u8>()
        };
        // SAFETY: the name is a C string and the flags are valid
        let file = unsafe { libc::memfd_create(c"racy".as_ptr(), libc::MFD_CLOEXEC) };
        assert!(file >= 0);
        // SAFETY: the descriptor was just made
        assert_eq!(unsafe { libc::ftruncate(file, LEN as libc::off_t) }, 0);
        let written = mapping(libc::PROT_READ | libc::PROT_WRITE, libc::MAP_SHARED, file);
        let contents: Vec<u8> = (0..LEN).map(|at| (at % 251) as u8).collect();
        // SAFETY: the writable mapping holds `LEN` bytes and the vector is no part of it
        unsafe { std::ptr::copy_nonoverlapping(contents.as_ptr(), written, LEN) };
        let read_only = mapping(libc::PROT_READ, libc::MAP_SHARED, file);

        for (start, len) in [(0, LEN), (1, LEN - 1), (5, 70), (LEN - 9, 9), (64, 0)] {
            let mut out = vec![MaybeUninit::<u8>::uninit(); len];
            // SAFETY: the range lies inside the read-only mapping, which nothing writes during the call, and the vector is this test's own
            unsafe { atomic_copy_relaxed(read_only.add(start), out.as_mut_ptr(), len) };
            // SAFETY: the copy initialised every byte
            let out: Vec<u8> = out
                .into_iter()
                .map(|byte| unsafe { byte.assume_init() })
                .collect();
            assert_eq!(out, contents[start..start + len], "start {start} len {len}");
        }

        for at in [0, 64, LEN - 8] {
            let word = contents[at..at + 8].try_into().unwrap();
            // SAFETY: the word lies inside the read-only mapping, which starts on a page, and nothing writes it
            let loaded = unsafe { load_u64(read_only, at) };
            assert_eq!(loaded, u64::from_ne_bytes(word), "at {at}");
        }
        for at in [0, 68, LEN - 4] {
            let half = contents[at..at + 4].try_into().unwrap();
            // SAFETY: the four bytes lie inside the read-only mapping, aligned, and nothing writes them
            let loaded = unsafe { load_u32(read_only, at) };
            assert_eq!(loaded, u32::from_ne_bytes(half), "at {at}");
        }

        // SAFETY: both mappings and the descriptor are this test's own and are not used again
        unsafe {
            libc::munmap(read_only.cast(), LEN);
            libc::munmap(written.cast(), LEN);
            libc::close(file);
        }
    }

    #[test]
    fn a_copy_long_enough_for_vector_loads_copies_the_same_bytes_and_nothing_past_them() {
        let source: Vec<u8> = (0..5000u32)
            .map(|at| (at as u8).wrapping_mul(37) ^ 0xa5)
            .collect();
        for len in [255, 256, 257, 300, 319, 320, 1100, 4097] {
            for start in 0..WORD + 1 {
                let mut out = vec![MaybeUninit::new(0u8); len + 2];
                // SAFETY: the source holds `start + len` bytes and the output `len` bytes after its first, and nothing else touches either
                unsafe {
                    atomic_copy_relaxed(source.as_ptr().add(start), out.as_mut_ptr().add(1), len)
                };
                // SAFETY: the vector was initialised whole before the copy
                let out: Vec<u8> = out
                    .into_iter()
                    .map(|byte| unsafe { byte.assume_init() })
                    .collect();
                assert_eq!(
                    &out[1..1 + len],
                    &source[start..start + len],
                    "start {start} len {len}"
                );
                assert_eq!((out[0], out[1 + len]), (0, 0), "start {start} len {len}");
            }
        }
    }

    #[test]
    fn nothing_past_the_length_is_written() {
        for len in [0, 5, 13, 32, 77] {
            let source = [0xffu8; 96];
            let mut out = [MaybeUninit::new(0u8); 96];
            // SAFETY: both arrays hold more than the bytes copied from offset 3 to offset 1
            unsafe { atomic_copy_relaxed(source.as_ptr().add(3), out.as_mut_ptr().add(1), len) };
            // SAFETY: the array was initialised whole before the copy
            let out = out.map(|byte| unsafe { byte.assume_init() });
            assert_eq!(out[0], 0, "len {len}");
            assert!(
                out[1..1 + len].iter().all(|byte| *byte == 0xff),
                "len {len}"
            );
            assert!(out[1 + len..].iter().all(|byte| *byte == 0), "len {len}");
        }
    }
}
