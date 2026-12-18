//! The word that tells the writer whether a reader may be asleep.
//!
//! A reader that sleeps stores a flag and then loads the head, and the writer stores the head and then loads the flag. One of the two sees the other's store only when a full memory barrier lies between each side's store and its load, and on the writer that barrier waits for every store of the payload to leave the store buffer, which is most of what a publish costs.
//!
//! So the writer runs the barrier only while this word is not [`UNARMED`], and a reader that finds it unarmed arms it and then makes the writer's thread pass a barrier from outside, through [`Barrier::cross`], before it loads the head. A publish that loaded the word before that barrier stored its head before it, so the head is in memory when the reader loads it; a publish that loads the word after it finds it armed and runs its own barrier.
//!
//! The order on each side:
//!
//! - writer: store the head; load the word; when armed: barrier, load the flags, wake.
//! - reader: store the flag; barrier; load the word, and when it is not [`ARMED`]: arm it, cross; load the head; sleep.
//!
//! The word also counts its armings, and a reader says the writer crossed a barrier only of the arming it crossed for.
//!
//! The writer disarms after [`DISARM_AFTER`] publishes in a row that found no flag: it stores [`UNARMED`], runs a barrier, loads the flags, and arms the word again when one is set. A reader stores its flag before it loads the word, with a barrier between, so it finds the word unarmed and arms it, or the writer finds its flag and takes the disarm back before it publishes again.

use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

/// No reader may be asleep: the writer publishes without a barrier and looks at no flag.
pub(super) const UNARMED: u64 = 0;
/// A reader armed the word and has not yet seen the writer cross a barrier: the writer runs its barrier, and a reader crosses one of its own.
pub(super) const ARMING: u64 = 1;
/// The writer crossed a barrier after the word was armed: a reader need not cross another.
pub(super) const ARMED: u64 = 2;
/// The writer runs its barrier with every publish for as long as the journal lives, because nothing here makes it cross one from outside.
pub(super) const PINNED: u64 = 3;

/// The bits of the word that hold its state. The rest count the times it was armed from unarmed, so that a reader which crossed a barrier for one arming says so of no later one: it may be held up between its barrier and its store for as long as the writer takes to disarm and another reader to arm again, and that arming has no barrier behind it yet.
const STATE: u64 = 0b11;
const ARMING_STEP: u64 = STATE + 1;

/// How many publishes in a row find no reader to wake before the writer disarms.
pub(super) const DISARM_AFTER: u32 = 1024;

/// The state of a word, without the count of its armings.
#[inline(always)]
pub(super) const fn state(word: u64) -> u64 {
    word & STATE
}

/// What makes the writer's thread pass a full memory barrier from another thread or process.
pub(crate) trait Barrier {
    /// Returns once the thread of the writer has passed a full memory barrier after this call was made, or `false` when that could not be had.
    fn cross(&self) -> bool;
}

/// Arms `word` for a reader whose flag is stored, with a barrier after the store. `false` when the writer could not be made to cross a barrier: the reader must not sleep.
pub(super) fn arm<B: Barrier>(word: &AtomicU64, barrier: &B) -> bool {
    loop {
        let seen = word.load(SeqCst);
        let arming = match state(seen) {
            ARMED | PINNED => return true,
            UNARMED => {
                let claimed = (seen | ARMING).wrapping_add(ARMING_STEP);
                if word
                    .compare_exchange(seen, claimed, SeqCst, SeqCst)
                    .is_err()
                {
                    continue;
                }
                claimed
            }
            _ => seen,
        };
        if !barrier.cross() {
            return false;
        }
        let _ = word.compare_exchange(arming, arming ^ ARMING ^ ARMED, SeqCst, SeqCst);
        return true;
    }
}

/// The writer's half of a disarm: `true` when the word was armed or being armed and is now unarmed, after which the writer runs a barrier, loads the flags of its readers and calls [`rearm`] when one is set.
///
/// A word left as [`ARMING`] by a reader that died before its barrier is disarmed like an armed one. A reader that still lives stored its flag before it armed, so the writer finds the flag and takes the disarm back, or cleared it earlier and woke the reader with that.
pub(super) fn disarm(word: &AtomicU64) -> bool {
    let seen = word.load(SeqCst);
    matches!(state(seen), ARMING | ARMED)
        && word
            .compare_exchange(seen, seen & !STATE, SeqCst, SeqCst)
            .is_ok()
}

/// Takes a disarm back. Only the writer calls it, from the publish that disarmed, so every publish it made without a barrier stored its head before the disarm, which is a barrier, and a reader that finds the word armed by this call has those heads in memory.
pub(super) fn rearm(word: &AtomicU64) {
    let seen = word.load(SeqCst);
    if state(seen) == UNARMED {
        let _ = word.compare_exchange(seen, seen | ARMED, SeqCst, SeqCst);
    }
}

/// The barrier of a reader in the writer's process: `membarrier` with `MEMBARRIER_CMD_PRIVATE_EXPEDITED`, which interrupts every processor that runs a thread of this process and returns when each has passed a barrier. A thread that is not running passed one when it was switched out.
pub(crate) struct InProcess;

#[cfg(all(target_os = "linux", not(miri)))]
mod membarrier {
    use std::sync::OnceLock;

    const QUERY: libc::c_int = 0;
    const PRIVATE_EXPEDITED: libc::c_int = 1 << 3;
    const REGISTER_PRIVATE_EXPEDITED: libc::c_int = 1 << 4;

    fn call(command: libc::c_int) -> libc::c_long {
        // SAFETY: `membarrier` takes a command, flags and a processor that is unused without flags, and touches no memory of the caller
        unsafe { libc::syscall(libc::SYS_membarrier, command, 0, 0) }
    }

    /// Whether this process is registered for the expedited barrier, which it asks for once. A kernel before 4.14, or a filter that refuses the call, leaves it unregistered.
    pub(super) fn registered() -> bool {
        static REGISTERED: OnceLock<bool> = OnceLock::new();
        *REGISTERED.get_or_init(|| {
            let supported = call(QUERY);
            supported > 0
                && supported & libc::c_long::from(PRIVATE_EXPEDITED) != 0
                && call(REGISTER_PRIVATE_EXPEDITED) == 0
        })
    }

    pub(super) fn cross() -> bool {
        registered() && call(PRIVATE_EXPEDITED) == 0
    }
}

#[cfg(not(all(target_os = "linux", not(miri))))]
mod membarrier {
    pub(super) fn registered() -> bool {
        false
    }

    pub(super) fn cross() -> bool {
        false
    }
}

impl InProcess {
    /// The state a journal's word starts in: unarmed where the writer can be made to cross a barrier, and pinned elsewhere.
    pub(super) fn initial() -> u64 {
        match membarrier::registered() {
            true => UNARMED,
            false => PINNED,
        }
    }
}

impl Barrier for InProcess {
    fn cross(&self) -> bool {
        membarrier::cross()
    }
}

#[cfg(test)]
mod tests;
