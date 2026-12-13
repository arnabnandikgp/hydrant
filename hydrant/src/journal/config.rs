use {
    super::DEFAULT_BUDGET,
    std::{io, path::PathBuf},
};

/// The size of a journal, and whether it is shared with other processes.
///
/// A later version may add a setting: start from `default()` or [`sized_for`](Self::sized_for) and change settings with the `with_` methods or by assigning the fields.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct JournalConfig {
    /// The bytes of memory the journal keeps records and payloads in, 1 GiB by default. It is cut into at most 511 segments of a power-of-two size, each at least 256 KiB, and the oldest is evicted when the journal would hold more.
    ///
    /// The least is two segments more than the ports can pin, and four times `largest_update`. The most is the memory of the machine, swap included, and just under 1 TiB.
    pub budget: usize,
    /// How many [`Port`](super::Port)s the journal is opened with, 1 by default and at most 254. Each port can pin two segments, which are taken out of what the budget retains.
    pub ports: usize,
    /// The longest payload, in bytes, the journal is to hold, or 0, the default, to name none. It raises the least budget to four times itself, and a shared journal sizes from it the area that holds payloads above 16 KiB.
    pub largest_update: usize,
    /// The most drafts above 16 KiB that are open at once, 0 by default: for the reader of a ring, one for each publishing thread. A shared journal sizes its large area from it.
    pub open_drafts: usize,
    /// The directory and the schema tag the journal is shared under, or `None`, the default, for a journal private to the process.
    pub share: Option<Share>,
}

impl JournalConfig {
    /// The default config with this largest update, in bytes, and this many open drafts: the two a shared journal cannot do without.
    pub fn sized_for(largest_update: usize, open_drafts: usize) -> Self {
        Self {
            largest_update,
            open_drafts,
            ..Self::default()
        }
    }

    /// The config with this budget, in bytes.
    pub fn with_budget(self, budget: usize) -> Self {
        Self { budget, ..self }
    }

    /// The config with this many ports.
    pub fn with_ports(self, ports: usize) -> Self {
        Self { ports, ..self }
    }

    /// The config with this largest update, in bytes.
    pub fn with_largest_update(self, largest_update: usize) -> Self {
        Self {
            largest_update,
            ..self
        }
    }

    /// The config with this many open drafts.
    pub fn with_open_drafts(self, open_drafts: usize) -> Self {
        Self {
            open_drafts,
            ..self
        }
    }

    /// The config of a journal shared in the directory `dir` under the tag `schema`, which a follower presents to attach. Opening the journal creates the directory if it is missing and replaces the links of an earlier journal in it.
    ///
    /// # Errors
    ///
    /// [`ConfigError::SharedWithoutLargestUpdate`] or [`ConfigError::SharedWithoutOpenDrafts`] when the one or the other is still 0.
    pub fn shared_at(self, dir: impl Into<PathBuf>, schema: u64) -> Result<Self, ConfigError> {
        let shared = Self {
            share: Some(Share::new(dir, schema)),
            ..self
        };
        shared.check_shareable()?;
        Ok(shared)
    }

    pub(super) fn check_shareable(&self) -> Result<(), ConfigError> {
        match (self.largest_update, self.open_drafts) {
            (0, _) => Err(ConfigError::SharedWithoutLargestUpdate),
            (_, 0) => Err(ConfigError::SharedWithoutOpenDrafts),
            _ => Ok(()),
        }
    }
}

impl Default for JournalConfig {
    fn default() -> Self {
        Self {
            budget: DEFAULT_BUDGET,
            ports: 1,
            largest_update: 0,
            open_drafts: 0,
            share: None,
        }
    }
}

/// Where a journal is shared.
///
/// A later version may add a field: it is built by `JournalConfig::shared_at`, or with `new` to compare with one.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Share {
    /// The directory the links to the journal and to its bell are made in.
    pub dir: PathBuf,
    /// The tag of the record layout. A follower with another tag is refused.
    pub schema: u64,
}

impl Share {
    /// A share in `dir` under `schema`.
    pub fn new(dir: impl Into<PathBuf>, schema: u64) -> Self {
        Self {
            dir: dir.into(),
            schema,
        }
    }
}

/// Why a journal could not be opened or shared, or why a pump refused it.
///
/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum ConfigError {
    /// The budget cannot hold two segments more than the ports can pin, or four times the largest update.
    BudgetTooSmall {
        /// The least budget for this config, in bytes.
        minimum: usize,
    },
    /// The budget is above the memory of the machine, swap included, or above what a record can address.
    BudgetTooLarge {
        /// The largest budget this machine accepts, in bytes.
        maximum: u64,
    },
    /// The config asks for more ports than any journal has.
    TooManyPorts {
        /// The most ports of a journal.
        maximum: usize,
    },
    /// A source drafts rooms the journal has no place for. [`Writer::holds`](super::Writer::holds) and [`Pump::new`](crate::pump::Pump::new) answer with it.
    DraftTooLarge {
        /// The largest room the source drafts, in bytes.
        room: usize,
        /// The largest room the journal holds, in bytes.
        largest: usize,
    },
    /// The config shares the journal and names no largest update.
    SharedWithoutLargestUpdate,
    /// The config shares the journal and names no count of open drafts.
    SharedWithoutOpenDrafts,
    /// The journal's memory could not be mapped or its links could not be made. Off Linux every shared journal fails with it.
    Share(io::Error),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::BudgetTooSmall { minimum } => write!(
                out,
                "journal budget is below the minimum of {minimum} bytes"
            ),
            Self::BudgetTooLarge { maximum } => write!(
                out,
                "journal budget is above the maximum of {maximum} bytes"
            ),
            Self::TooManyPorts { maximum } => write!(
                out,
                "a journal has at most {maximum} ports, whatever its budget"
            ),
            Self::DraftTooLarge { room, largest } => write!(
                out,
                "the source drafts updates of up to {room} bytes and the journal was opened for drafts of at most {largest}"
            ),
            Self::SharedWithoutLargestUpdate => {
                write!(
                    out,
                    "a shared journal needs the largest update to size its large area"
                )
            }
            Self::SharedWithoutOpenDrafts => {
                write!(
                    out,
                    "a shared journal needs the most drafts open at once to size its large area"
                )
            }
            Self::Share(error) => write!(out, "the journal cannot be shared: {error}"),
        }
    }
}

impl std::error::Error for ConfigError {}
