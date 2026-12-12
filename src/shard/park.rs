use std::time::{Duration, Instant};

use crate::ring::reader::SPIN_BEFORE_PARK;

/// What a shard does when its port has nothing to read.
///
/// A later version may add a setting: start from `default()` and change settings with the `with_` methods or by assigning the fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ParkPolicy {
    /// How long the shard keeps polling the port, yielding to its runtime between polls, before it parks on the journal. 12 µs by default. Zero parks at once, which costs a wake-up on the next event and no core while idle.
    pub spin: Duration,
}

impl Default for ParkPolicy {
    fn default() -> Self {
        Self {
            spin: SPIN_BEFORE_PARK,
        }
    }
}

impl ParkPolicy {
    /// The policy with this spin.
    pub fn with_spin(self, spin: Duration) -> Self {
        Self { spin }
    }

    fn spin_from(&self, now: Instant) -> Option<SpinEnd> {
        match self.spin {
            Duration::ZERO => None,
            spin => Some(now.checked_add(spin).map_or(SpinEnd::Never, SpinEnd::At)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SpinEnd {
    At(Instant),
    Never,
}

impl SpinEnd {
    fn passed(self, now: Instant) -> bool {
        matches!(self, Self::At(at) if now >= at)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Rest {
    Draining,
    Spinning(SpinEnd),
    Dormant,
}

impl Rest {
    pub(super) fn next_spin(self, policy: ParkPolicy, now: Instant) -> Option<SpinEnd> {
        match self {
            Self::Draining | Self::Dormant => policy.spin_from(now),
            Self::Spinning(end) => (!end.passed(now)).then_some(end),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHORT: Duration = Duration::from_micros(5);

    #[test]
    fn parking_at_once_never_spins() {
        assert_eq!(
            Rest::Draining.next_spin(
                ParkPolicy {
                    spin: Duration::ZERO
                },
                Instant::now()
            ),
            None
        );
    }

    #[test]
    fn a_spin_lasts_until_its_budget_is_spent() {
        let now = Instant::now();
        let policy = ParkPolicy { spin: SHORT };
        let Some(end) = Rest::Draining.next_spin(policy, now) else {
            panic!("the spin should start");
        };
        assert_eq!(Rest::Spinning(end).next_spin(policy, now), Some(end));
        assert_eq!(Rest::Spinning(end).next_spin(policy, now + SHORT), None);
    }

    #[test]
    fn a_shard_that_never_parks_keeps_spinning() {
        let now = Instant::now();
        let never = ParkPolicy {
            spin: Duration::MAX,
        };
        let end = Rest::Draining.next_spin(never, now);
        assert_eq!(end, Some(SpinEnd::Never));
        assert_eq!(
            Rest::Spinning(SpinEnd::Never).next_spin(never, now + SHORT),
            end
        );
    }
}
