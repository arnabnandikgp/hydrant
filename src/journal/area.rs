use {
    super::large::{LargePool, SMALLEST_CLASS},
    std::io,
};

const MEMORY_COPIES: u128 = 2;
const USER_ADDRESS_BYTES: u128 = 1 << 47;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Octaves {
    pub(super) count: usize,
    pub(super) bytes: usize,
}

impl Octaves {
    pub(super) fn sized(memory: u64, largest_draft: usize, open_drafts: usize) -> io::Result<Self> {
        let count = Self::octave_of(LargePool::class_of(largest_draft)) + 1;
        let last = Self::bound(count - 1) as u128;
        let wanted = MEMORY_COPIES * u128::from(memory) + open_drafts as u128 * last;
        let bytes = wanted.next_multiple_of(last);
        let total = bytes * count as u128;
        if total > USER_ADDRESS_BYTES {
            return Err(io::Error::other(
                "the large area of the journal does not fit the address space",
            ));
        }
        Ok(Self {
            count,
            bytes: bytes as usize,
        })
    }

    pub(super) fn bound(octave: usize) -> usize {
        SMALLEST_CLASS << octave
    }

    pub(super) fn octave_of(class: usize) -> usize {
        (class.next_power_of_two() / SMALLEST_CLASS).ilog2() as usize
    }

    pub(super) fn slots(&self, octave: usize) -> usize {
        self.bytes / Self::bound(octave)
    }

    pub(super) fn total_bytes(&self) -> usize {
        self.count * self.bytes
    }
}

#[cfg(all(target_os = "linux", not(miri)))]
pub(super) fn machine_memory() -> io::Result<u64> {
    let mut info = std::mem::MaybeUninit::<libc::sysinfo>::uninit();
    // SAFETY: `sysinfo` writes one `sysinfo` structure through the pointer it is given
    if unsafe { libc::sysinfo(info.as_mut_ptr()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the call succeeded, so the structure is initialised
    let info = unsafe { info.assume_init() };
    let memory: u64 = info.totalram.saturating_add(info.totalswap);
    Ok(memory.saturating_mul(u64::from(info.mem_unit)))
}

/// Miri has no `sysinfo`, so under it a journal is sized as on a machine that cannot say how much memory it has.
#[cfg(any(not(target_os = "linux"), miri))]
pub(super) fn machine_memory() -> io::Result<u64> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}

#[cfg(test)]
mod tests {
    use {super::*, crate::journal::INLINE_RESERVATION_MAX};

    const GIB: u64 = 1 << 30;
    const LARGEST: usize = 10 << 20;
    const DRAFTS: usize = 64;

    #[test]
    fn the_octaves_run_from_the_smallest_class_up_to_the_bound_of_the_largest_draft() {
        let octaves = Octaves::sized(GIB, LARGEST, DRAFTS).unwrap();

        assert_eq!(octaves.count, 10);
        assert_eq!(Octaves::bound(0), SMALLEST_CLASS);
        assert_eq!(Octaves::bound(octaves.count - 1), 16 << 20);
        assert_eq!(Octaves::octave_of(SMALLEST_CLASS), 0);
        assert_eq!(Octaves::octave_of(SMALLEST_CLASS + 1), 1);
        assert_eq!(Octaves::octave_of(LARGEST), 9);
    }

    #[test]
    fn every_octave_holds_twice_the_memory_plus_the_open_drafts_in_slots_of_its_bound() {
        for memory in [GIB, 16 * GIB, 129 * GIB, 512 * GIB] {
            let octaves = Octaves::sized(memory, LARGEST, DRAFTS).unwrap();
            for octave in 0..octaves.count {
                let bound = Octaves::bound(octave) as u64;
                let needed = 2 * memory / bound + DRAFTS as u64;

                assert!(octaves.slots(octave) as u64 >= needed, "{memory} {octave}");
                assert_eq!(
                    octaves.slots(octave) * Octaves::bound(octave),
                    octaves.bytes
                );
            }
        }
    }

    #[test]
    fn the_virtual_size_is_twenty_times_the_memory_for_ten_octaves() {
        let memory = 138 * GIB;
        let octaves = Octaves::sized(memory, LARGEST, DRAFTS).unwrap();

        let total = octaves.total_bytes() as u64;

        assert!(total >= 20 * memory);
        assert!(total <= 20 * memory + 10 * DRAFTS as u64 * (16 << 20));
    }

    #[test]
    fn a_machine_past_the_address_space_is_refused() {
        assert!(Octaves::sized(7 << 40, LARGEST, DRAFTS).is_err());
        assert!(Octaves::sized(6 << 40, LARGEST, DRAFTS).is_ok());
    }

    #[test]
    fn a_class_always_fits_the_slot_of_its_octave_and_exceeds_half_of_its_bound() {
        for class in (SMALLEST_CLASS..=LARGEST).step_by(4096) {
            let class = LargePool::class_of(class);
            let bound = Octaves::bound(Octaves::octave_of(class));

            assert!(class <= bound);
            assert!(class > bound / 2);
        }
    }

    #[test]
    fn the_smallest_large_draft_writes_into_at_least_half_the_pages_of_its_slot() {
        const PAGE: usize = 4096;
        const SUFFIX_ROOM: usize = 128;
        let smallest_room = INLINE_RESERVATION_MAX + 1;
        let class = LargePool::class_of(smallest_room);
        let written_to = smallest_room - SUFFIX_ROOM;

        assert_eq!(class, SMALLEST_CLASS);
        assert!(written_to.next_multiple_of(PAGE) >= Octaves::bound(0) / 2);
    }
}
