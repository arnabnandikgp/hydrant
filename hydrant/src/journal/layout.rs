use {
    super::{
        ADDRESSABLE_BYTES, ConfigError, DRAFT_SLACK, JournalConfig, LARGEST_SEGMENT_BYTES,
        LARGEST_UPDATES_RESIDENT, MIN_SEGMENT_BYTES, PIN_SLOTS, SEGMENTS_TARGET,
        area::{Octaves, machine_memory},
        header::{Control, Header},
        large::{Area, Returns, Seating},
        record_bytes,
        region::{
            Array, Backing, CONTROL_BYTES, Followers, HEADER_BYTES, LINE_BYTES, Plan, Region,
            SegmentHead,
        },
        segment::Segment,
    },
    std::{
        io,
        sync::{
            Arc,
            atomic::{AtomicU32, AtomicU64},
        },
    },
};

const MOST_SEGMENTS: usize = 2 * SEGMENTS_TARGET - 1;
pub(super) const MOST_PORTS: usize = (MOST_SEGMENTS - 2) / PIN_SLOTS;

pub(super) const LARGEST_BUDGET: u64 = (2 * SEGMENTS_TARGET * LARGEST_SEGMENT_BYTES - 1) as u64;

const _: () = {
    assert!(
        LARGEST_SEGMENT_BYTES <= u32::MAX as usize,
        "a record names an offset into its segment in a u32"
    );
    assert!(LARGEST_SEGMENT_BYTES.is_power_of_two() && MIN_SEGMENT_BYTES <= LARGEST_SEGMENT_BYTES);
};

const _: () = {
    let table = MOST_SEGMENTS.next_power_of_two();
    let horizons_at = (HEADER_BYTES + table * size_of::<AtomicU32>()).next_multiple_of(LINE_BYTES);
    let heads_at = (horizons_at + table * size_of::<AtomicU64>()).next_multiple_of(LINE_BYTES);
    assert!(
        heads_at + MOST_SEGMENTS * size_of::<SegmentHead>() <= CONTROL_BYTES,
        "the control words of the largest pool a budget yields fit their region"
    );
    assert!(PIN_SLOTS * MOST_PORTS + 2 <= MOST_SEGMENTS);
    assert!(PIN_SLOTS * (MOST_PORTS + 1) + 2 > MOST_SEGMENTS);
};

#[repr(C)]
pub(crate) struct Layout {
    pub(super) table: Array<AtomicU32>,
    pub(super) pool: Box<[Segment]>,
    pub(super) heads: Array<SegmentHead>,
    pub(super) first_horizon: Array<AtomicU64>,
    pub(super) table_mask: u64,
    pub(super) shift: u32,
    pub(super) segment_bytes: usize,
    pub(super) record_bytes: usize,
    pub(super) live: usize,
    pub(super) control: Control,
    pub(super) region: Arc<Region>,
    pub(super) area: Option<Area>,
    pub(super) returns: Arc<Returns>,
    pub(super) seating: Seating,
    #[cfg(all(test, target_os = "linux"))]
    pub(super) plan: Plan,
}

impl Layout {
    pub(super) fn for_config<M>(config: &JournalConfig) -> Result<Self, ConfigError> {
        let memory = machine_memory().unwrap_or(ADDRESSABLE_BYTES);
        let segment_bytes = segment_bytes_within(config, memory)?;
        Self::build::<M>(
            segment_bytes,
            config.budget / segment_bytes,
            config.ports,
            Site::of(config)?,
        )
        .map_err(ConfigError::Share)
    }

    pub(super) fn build<M>(
        segment_bytes: usize,
        pool: usize,
        ports: usize,
        site: Site,
    ) -> io::Result<Self> {
        assert!(
            segment_bytes <= LARGEST_SEGMENT_BYTES,
            "a record names an offset into its segment in a u32"
        );
        let record_bytes = record_bytes::<M>();
        let shift = (segment_bytes / record_bytes).ilog2();
        let live = pool - PIN_SLOTS * ports;
        let plan = Plan::new(live.next_power_of_two(), pool, segment_bytes, site.octaves);
        assert!(
            plan.table_len.is_power_of_two(),
            "the table is indexed by mask"
        );
        let region = Arc::new(Region::new(site.backing, plan.file_len, Followers::Read)?);
        region.advise_hugepages(plan.segments_at);
        let heads = region.heads(&plan);
        let header = Header::new(&plan, shift, record_bytes, site.schema);
        let area = site
            .octaves
            .map(|octaves| Area::new(&region, plan, octaves));
        let seating = Seating::over(plan.pool, plan.segment_bytes);
        Ok(Self {
            table_mask: plan.table_len as u64 - 1,
            shift,
            segment_bytes,
            record_bytes,
            live,
            table: region.table(&plan),
            pool: segments(&region, &plan, &seating),
            heads,
            first_horizon: region.horizons(&plan),
            control: Control::init(&region, header),
            returns: Arc::new(Returns::keeping(area.as_ref())),
            area,
            region,
            seating,
            #[cfg(all(test, target_os = "linux"))]
            plan,
        })
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn heads_end(&self) -> usize {
        self.plan.heads_at + self.plan.pool * size_of::<SegmentHead>()
    }

    pub(super) fn mask(&self) -> u64 {
        (1u64 << self.shift) - 1
    }

    pub(super) fn capacity(&self) -> u64 {
        1 << self.shift
    }

    pub(super) fn live_bytes_limit(&self) -> usize {
        self.live * self.segment_bytes
    }

    pub(super) fn table_index(&self, number: u64) -> usize {
        table_slot(self.table_mask, number)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Site {
    pub(super) backing: Backing,
    pub(super) schema: u64,
    pub(super) octaves: Option<Octaves>,
}

impl Site {
    pub(super) const PRIVATE: Self = Self {
        backing: Backing::Private,
        schema: 0,
        octaves: None,
    };

    pub(super) fn of(config: &JournalConfig) -> Result<Self, ConfigError> {
        let Some(share) = &config.share else {
            return Ok(Self::PRIVATE);
        };
        config.check_shareable()?;
        let largest_draft = config.largest_update.saturating_add(DRAFT_SLACK);
        let octaves = machine_memory()
            .and_then(|memory| Octaves::sized(memory, largest_draft, config.open_drafts))
            .map_err(ConfigError::Share)?;
        Ok(Self {
            backing: Backing::Shared,
            schema: share.schema,
            octaves: Some(octaves),
        })
    }
}

fn segment_bytes_within(config: &JournalConfig, memory: u64) -> Result<usize, ConfigError> {
    if config.ports > MOST_PORTS {
        return Err(ConfigError::TooManyPorts {
            maximum: MOST_PORTS,
        });
    }
    let segment_bytes = segment_bytes_for(config.budget);
    let minimum = minimum_budget(config, segment_bytes);
    if config.budget < minimum {
        return Err(ConfigError::BudgetTooSmall { minimum });
    }
    let maximum = memory.min(LARGEST_BUDGET);
    if config.budget as u64 > maximum {
        return Err(ConfigError::BudgetTooLarge { maximum });
    }
    Ok(segment_bytes)
}

fn segment_bytes_for(budget: usize) -> usize {
    match budget / SEGMENTS_TARGET {
        0 => MIN_SEGMENT_BYTES,
        target => (1usize << target.ilog2()).max(MIN_SEGMENT_BYTES),
    }
}

fn minimum_budget(config: &JournalConfig, segment_bytes: usize) -> usize {
    (PIN_SLOTS * config.ports + 2)
        .saturating_mul(segment_bytes)
        .max(LARGEST_UPDATES_RESIDENT.saturating_mul(config.largest_update))
}

pub(super) fn table_slot(mask: u64, number: u64) -> usize {
    (number & mask) as usize
}

fn segments(region: &Region, plan: &Plan, seating: &Seating) -> Box<[Segment]> {
    (0..plan.pool)
        .map(|slot| {
            let base = region.at(plan.segment_at(slot));
            Segment::new(base, plan.segment_bytes, seating.of(slot))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEGMENT: usize = 4096;
    const NUMBERS: u64 = 200;

    #[test]
    fn no_budget_yields_more_segments_than_the_control_region_was_checked_for() {
        let budgets = (0..usize::BITS).flat_map(|bit| {
            let power = 1usize << bit;
            [power - 1, power, power + power / 2, power + (power - 1)]
        });
        for budget in budgets.chain([usize::MAX]) {
            let segments = budget / segment_bytes_for(budget);
            assert!(segments <= MOST_SEGMENTS, "budget {budget}");
        }
        let widest = (MOST_SEGMENTS + 1) * MIN_SEGMENT_BYTES - 1;
        assert_eq!(widest / segment_bytes_for(widest), MOST_SEGMENTS);
    }

    fn budgeted(budget: u64) -> JournalConfig {
        JournalConfig {
            budget: budget as usize,
            ..JournalConfig::default()
        }
    }

    #[test]
    fn a_budget_whose_segments_a_record_could_not_name_an_offset_into_is_refused() {
        let largest = segment_bytes_within(&budgeted(LARGEST_BUDGET), u64::MAX);
        let beyond = segment_bytes_within(&budgeted(LARGEST_BUDGET + 1), u64::MAX);

        assert!(matches!(largest, Ok(LARGEST_SEGMENT_BYTES)));
        assert!(
            matches!(beyond, Err(ConfigError::BudgetTooLarge { maximum }) if maximum == LARGEST_BUDGET)
        );
        assert!(segment_bytes_for(LARGEST_BUDGET as usize + 1) > u32::MAX as usize);
    }

    #[test]
    fn every_budget_a_machine_of_any_size_accepts_has_segments_a_u32_names_every_offset_of() {
        let budgets = (0..usize::BITS).flat_map(|bit| {
            let power = 1usize << bit;
            [power - 1, power, power + power / 2, power + (power - 1)]
        });
        for budget in budgets.chain([usize::MAX]) {
            if let Ok(segment_bytes) = segment_bytes_within(&budgeted(budget as u64), u64::MAX) {
                assert!(u32::try_from(segment_bytes).is_ok(), "budget {budget}");
                assert!(segment_bytes >= MIN_SEGMENT_BYTES, "budget {budget}");
                assert!(budget / segment_bytes <= MOST_SEGMENTS, "budget {budget}");
            }
        }
    }

    #[test]
    fn a_machine_smaller_than_the_largest_budget_still_names_its_own_memory_as_the_maximum() {
        const MEMORY: u64 = 1 << 34;

        let refused = segment_bytes_within(&budgeted(MEMORY + 1), MEMORY);

        assert!(
            matches!(refused, Err(ConfigError::BudgetTooLarge { maximum }) if maximum == MEMORY)
        );
    }

    #[test]
    fn the_table_is_a_power_of_two_and_a_mask_indexes_it_like_a_modulo_for_any_live_count() {
        for live in 1..=20 {
            let layout = Layout::build::<u64>(SEGMENT, live + PIN_SLOTS, 1, Site::PRIVATE)
                .expect("a private region");

            assert_eq!(layout.live, live);
            assert!(layout.table.len().is_power_of_two() && layout.table.len() >= live);
            for number in 0..NUMBERS {
                assert_eq!(
                    layout.table_index(number),
                    (number % layout.table.len() as u64) as usize
                );
            }
        }
    }
}
