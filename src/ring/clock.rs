use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mapping {
    Wall,
    Offset(i64),
}

/// Turns the publish stamp of a cell, which is of the monotonic clock, into wall-clock time without a system call for every update: it holds the difference of the two clocks, which the reader samples every 64 cells and when the ring is idle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SweepClock(Mapping);

impl SweepClock {
    /// A clock that reads the system time at every call and ignores the stamp.
    pub fn wall() -> Self {
        Self(Mapping::Wall)
    }

    /// A clock that adds this difference, the real-time clock less the monotonic one in nanoseconds, to a stamp.
    pub fn with_offset(realtime_minus_monotonic_ns: i64) -> Self {
        Self(Mapping::Offset(realtime_minus_monotonic_ns))
    }

    /// A clock with the difference of the two clocks as they are now.
    #[cfg(target_os = "linux")]
    pub fn sample() -> Self {
        let realtime = i128::from(clock_ns(libc::CLOCK_REALTIME));
        let monotonic = i128::from(clock_ns(libc::CLOCK_MONOTONIC));
        Self::with_offset(i64::try_from(realtime - monotonic).unwrap_or_default())
    }

    /// A clock that reads the system time at every call: off Linux a stamp is of no clock this process can read.
    #[cfg(not(target_os = "linux"))]
    pub fn sample() -> Self {
        Self::wall()
    }

    /// The wall-clock time of a stamp, in nanoseconds since the Unix epoch. A stamp of 0 stands for none and gives the time now, and a time that does not fit gives 0.
    pub fn realtime_ns(&self, published_at_ns: u64) -> u64 {
        match self.0 {
            Mapping::Offset(offset) if published_at_ns != 0 => {
                u64::try_from(i128::from(published_at_ns) + i128::from(offset)).unwrap_or_default()
            }
            _ => wall_ns(),
        }
    }
}

fn wall_ns() -> u64 {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since_epoch.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(target_os = "linux")]
fn clock_ns(clock: libc::clockid_t) -> u64 {
    let mut now = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `now` is a valid, writable timespec and both clocks exist on Linux
    unsafe { libc::clock_gettime(clock, &mut now) };
    now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stamped_update_is_mapped_by_the_offset() {
        let clock = SweepClock::with_offset(1_700_000_000_000_000_000);
        assert_eq!(clock.realtime_ns(5_000_000_001), 1_700_000_005_000_000_001);
    }

    #[test]
    fn a_negative_offset_and_an_underflow_do_not_wrap() {
        let clock = SweepClock::with_offset(-10);
        assert_eq!(clock.realtime_ns(15), 5);
        assert_eq!(clock.realtime_ns(3), 0);
    }

    #[test]
    fn an_unstamped_update_and_a_wall_clock_read_the_realtime_clock() {
        let before = wall_ns();
        let mapped = SweepClock::with_offset(7).realtime_ns(0);
        let wall = SweepClock::wall().realtime_ns(123);
        let after = wall_ns();
        assert!((before..=after).contains(&mapped));
        assert!((before..=after).contains(&wall));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn the_sampled_offset_maps_the_monotonic_clock_onto_the_realtime_clock() {
        let clock = SweepClock::sample();
        let stamp = clock_ns(libc::CLOCK_MONOTONIC);
        let mapped = clock.realtime_ns(stamp);
        let now = wall_ns();
        assert!(
            mapped <= now && now - mapped < 1_000_000_000,
            "{mapped} {now}"
        );
    }
}
