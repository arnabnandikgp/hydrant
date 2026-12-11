use {
    hydrant::journal::{Incomplete, Why},
    std::{fmt, io},
};

#[derive(Debug)]
pub enum ConnectError {
    NotServing,
    Mismatch(Why),
    Unauthenticated,
    /// Every seat the exporter keeps for readers that start from a slot is taken; one may be free later.
    Busy,
    Io(io::Error),
}

impl fmt::Display for ConnectError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotServing => out.write_str("no journal is being served behind the exporter"),
            Self::Mismatch(why) => {
                write!(
                    out,
                    "the exported journal is not one this reader can read: {why}"
                )
            }
            Self::Unauthenticated => {
                out.write_str("the exporter and this reader did not prove the same secret")
            }
            Self::Busy => {
                out.write_str("the exporter has no seat free for a reader that starts from a slot")
            }
            Self::Io(error) => write!(out, "the exporter cannot be followed: {error}"),
        }
    }
}

impl std::error::Error for ConnectError {}

impl From<io::Error> for ConnectError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Why a `Remote` did not move to a slot; it reads on where it was.
#[derive(Debug)]
pub enum SeekError {
    /// The journal no longer holds the slot.
    Incomplete(Incomplete),
    /// Every seat the exporter keeps for readers that start from a slot is taken; the same seek may succeed later.
    Busy,
    Failed(ConnectError),
}

impl fmt::Display for SeekError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Incomplete(_) => out.write_str("the journal no longer holds the slot"),
            Self::Busy => ConnectError::Busy.fmt(out),
            Self::Failed(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for SeekError {}

impl From<SeekError> for Incomplete {
    fn from(error: SeekError) -> Self {
        match error {
            SeekError::Incomplete(incomplete) => incomplete,
            SeekError::Busy | SeekError::Failed(_) => Self {
                complete_from: None,
            },
        }
    }
}
