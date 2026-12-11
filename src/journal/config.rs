use {
    super::DEFAULT_BUDGET,
    std::{io, path::PathBuf},
};

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct JournalConfig {
    pub budget: usize,
    pub ports: usize,
    pub largest_update: usize,
    pub open_drafts: usize,
    pub share: Option<Share>,
}

impl JournalConfig {
    pub fn sized_for(largest_update: usize, open_drafts: usize) -> Self {
        Self {
            largest_update,
            open_drafts,
            ..Self::default()
        }
    }

    pub fn with_budget(self, budget: usize) -> Self {
        Self { budget, ..self }
    }

    pub fn with_ports(self, ports: usize) -> Self {
        Self { ports, ..self }
    }

    pub fn with_largest_update(self, largest_update: usize) -> Self {
        Self {
            largest_update,
            ..self
        }
    }

    pub fn with_open_drafts(self, open_drafts: usize) -> Self {
        Self {
            open_drafts,
            ..self
        }
    }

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

/// A later version may add a field: it is built by `JournalConfig::shared_at`, or with `new` to compare with one.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Share {
    pub dir: PathBuf,
    pub schema: u64,
}

impl Share {
    pub fn new(dir: impl Into<PathBuf>, schema: u64) -> Self {
        Self {
            dir: dir.into(),
            schema,
        }
    }
}

/// A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum ConfigError {
    BudgetTooSmall { minimum: usize },
    BudgetTooLarge { maximum: u64 },
    TooManyPorts { maximum: usize },
    DraftTooLarge { room: usize, largest: usize },
    SharedWithoutLargestUpdate,
    SharedWithoutOpenDrafts,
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
