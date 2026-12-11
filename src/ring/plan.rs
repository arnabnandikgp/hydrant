use {
    super::publishable::Publishable, crate::journal::JournalConfig,
    agave_event_system::StreamConfig, std::time::Duration,
};

pub(super) const SUBSCRIBER_SLOTS: usize = 1;
pub(super) const ONLY_SUBSCRIBER_SLOT: usize = 0;
const MILLIS_PER_SECOND: u128 = 1_000;

/// A later version may add a setting: start from `DEFAULT` and change settings with the `with_` methods or by assigning the fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RingPlan {
    pub publishing_threads: usize,
    pub peak_cells_per_second: u64,
    pub worst_reader_stall: Duration,
}

impl RingPlan {
    pub const DEFAULT: Self = Self {
        publishing_threads: 1,
        peak_cells_per_second: 100_000,
        worst_reader_stall: Duration::from_millis(100),
    };

    pub const fn with_publishing_threads(self, publishing_threads: usize) -> Self {
        Self {
            publishing_threads,
            ..self
        }
    }

    pub const fn with_peak_cells_per_second(self, peak_cells_per_second: u64) -> Self {
        Self {
            peak_cells_per_second,
            ..self
        }
    }

    pub const fn with_worst_reader_stall(self, worst_reader_stall: Duration) -> Self {
        Self {
            worst_reader_stall,
            ..self
        }
    }

    pub const fn burst_cells(&self) -> usize {
        (self.peak_cells_per_second as u128 * self.worst_reader_stall.as_millis()
            / MILLIS_PER_SECOND) as usize
    }

    pub const fn needed_cells<E: Publishable>(&self) -> usize {
        E::MAX_CHUNKS as usize + self.burst_cells()
    }

    pub const fn stream_config<E: Publishable>(&self) -> StreamConfig {
        StreamConfig {
            capacity: self.needed_cells::<E>().next_power_of_two(),
            publisher_slots: self.publishing_threads,
            subscriber_slots: SUBSCRIBER_SLOTS,
        }
    }

    pub const fn covers<E: Publishable>(&self, config: &StreamConfig) -> bool {
        config.publisher_slots == self.publishing_threads
            && config.subscriber_slots == SUBSCRIBER_SLOTS
            && config.capacity.is_power_of_two()
            && config.capacity >= self.needed_cells::<E>()
    }

    pub fn journal_config<E: Publishable>(&self) -> JournalConfig {
        JournalConfig::sized_for(E::MAX_PAYLOAD, self.publishing_threads)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            journal::{ConfigError, LARGEST_UPDATES_RESIDENT, Share, open},
            ring::toy::{Toy, ToyMeta},
        },
    };

    const PLAN: RingPlan = RingPlan {
        publishing_threads: 5,
        peak_cells_per_second: 1_000,
        worst_reader_stall: Duration::from_millis(250),
    };

    #[test]
    fn the_burst_is_the_peak_rate_over_the_worst_reader_stall() {
        assert_eq!(PLAN.burst_cells(), 250);
        assert_eq!(
            RingPlan {
                worst_reader_stall: Duration::ZERO,
                ..PLAN
            }
            .burst_cells(),
            0
        );
    }

    #[test]
    fn the_capacity_holds_the_largest_update_plus_the_burst_rounded_up_to_a_power_of_two() {
        let config = PLAN.stream_config::<Toy>();
        let cells = crate::ring::toy::TOY_MAX_PAYLOAD.div_ceil(Toy::CHUNK_CAPACITY) + 250;
        assert_eq!(config.capacity, cells.next_power_of_two());
        assert_eq!(config.publisher_slots, 5);
        assert_eq!(config.subscriber_slots, 1);
        assert!(PLAN.covers::<Toy>(&config));
    }

    #[test]
    fn a_configuration_that_misses_a_term_is_not_covered() {
        let config = PLAN.stream_config::<Toy>();
        for broken in [
            StreamConfig {
                capacity: config.capacity / 2,
                ..config
            },
            StreamConfig {
                publisher_slots: 6,
                ..config
            },
            StreamConfig {
                subscriber_slots: 2,
                ..config
            },
            StreamConfig {
                capacity: config.capacity + 1,
                ..config
            },
        ] {
            assert!(!PLAN.covers::<Toy>(&broken), "{broken:?}");
        }
    }

    #[test]
    fn a_journal_configured_for_an_event_refuses_a_budget_below_its_resident_updates() {
        let config = PLAN.journal_config::<Toy>();
        assert_eq!(config.largest_update, Toy::MAX_PAYLOAD);
        assert_eq!(config.open_drafts, PLAN.publishing_threads);
        let minimum = LARGEST_UPDATES_RESIDENT * Toy::MAX_PAYLOAD;
        let refused = open::<ToyMeta>(JournalConfig {
            budget: minimum - 1,
            ..config.clone()
        });
        assert!(matches!(
            refused.err(),
            Some(ConfigError::BudgetTooSmall { minimum: refused_minimum }) if refused_minimum == minimum
        ));
        assert!(
            open::<ToyMeta>(JournalConfig {
                budget: minimum,
                ..config
            })
            .is_ok()
        );
    }

    #[test]
    fn a_journal_configured_for_an_event_is_shared_by_naming_a_directory_and_a_schema() {
        let shared = PLAN
            .journal_config::<Toy>()
            .shared_at("/run/hydrant", 7)
            .unwrap();

        assert_eq!(shared.largest_update, Toy::MAX_PAYLOAD);
        assert_eq!(shared.open_drafts, PLAN.publishing_threads);
        assert_eq!(
            shared.share,
            Some(Share {
                dir: "/run/hydrant".into(),
                schema: 7
            })
        );
    }

    #[test]
    fn a_plan_without_publishing_threads_cannot_be_shared() {
        let plan = RingPlan {
            publishing_threads: 0,
            ..PLAN
        };

        let refused = plan.journal_config::<Toy>().shared_at("/run/hydrant", 7);

        assert!(matches!(refused, Err(ConfigError::SharedWithoutOpenDrafts)));
    }

    #[test]
    fn a_config_without_a_largest_update_cannot_be_shared_and_a_literal_that_is_shared_anyway_is_refused_at_open()
     {
        assert!(matches!(
            JournalConfig::default().shared_at("/run/hydrant", 7),
            Err(ConfigError::SharedWithoutLargestUpdate)
        ));
        let literal = JournalConfig {
            largest_update: 1,
            share: Some(Share {
                dir: "/run/hydrant".into(),
                schema: 7,
            }),
            ..JournalConfig::default()
        };

        assert!(matches!(
            open::<ToyMeta>(literal).err(),
            Some(ConfigError::SharedWithoutOpenDrafts)
        ));
    }
}
