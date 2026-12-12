use {
    hydrant::journal::{Incomplete, Why},
    std::{fmt, io},
};

/// Why a [`Remote`](crate::Remote) did not connect. A later version may add a variant: match it with a wildcard arm.
#[derive(Debug)]
#[non_exhaustive]
pub enum ConnectError {
    /// The exporter answered, and no journal is being served in the directory it exports.
    NotServing,
    /// The exported journal is not one this reader can read. The [`Why`] says what differs, for example the schema of the reader's type.
    Mismatch(Why),
    /// The two ends did not prove the same [`Secret`](crate::Secret): one was given a secret and the other none, or the secrets differ. A reader reports it when the exporter refused it, and when the exporter failed to prove the secret to the reader.
    Unauthenticated,
    /// Every seat the exporter keeps for readers that start from a slot is taken; one may be free later.
    Busy,
    /// Anything else: the address did not resolve or did not answer, no RDMA device carries the route to it, the handshake timed out or was not understood, as with a peer that speaks another version of it, or the exporter failed to attach the reader. On platforms other than Linux it is always this, with kind `Unsupported`.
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
#[non_exhaustive]
pub enum SeekError {
    /// The journal no longer holds the slot.
    Incomplete(Incomplete),
    /// Every seat the exporter keeps for readers that start from a slot is taken; the same seek may succeed later.
    Busy,
    /// Another connection is replacing this reader on its seat right now, and this reader did not open it: someone else showed the exporter this reader's token. Waiting cannot help, so the seek fails at once. The reader reads on where it was, until the exporter cuts it as the replaced one, which it does once the other connection has been up for the time `Binding::replaced_within` sets.
    ///
    /// With a secret only a caller that proved it can show a token, so this cannot happen unless another holder of the secret does it. Without one it means someone who can call the exporter from this reader's address knows its token. The caller should treat this connection as lost: connect again, which takes a fresh seat and a fresh token when a seat is free, and set a secret on both ends before it trusts the path again.
    Contested,
    /// The exporter no longer follows the journal this reader was admitted to: another was shared in its directory, of whatever shape. A slot of the one is no place in the other, so the reader is not moved and reads on where it was, to the end of its journal. A caller that wants the new journal connects again and starts it from a position of its own choosing.
    Reshared,
    /// The new connection failed for another reason, which the [`ConnectError`] says.
    Failed(ConnectError),
}

impl fmt::Display for SeekError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Incomplete(_) => out.write_str("the journal no longer holds the slot"),
            Self::Busy => ConnectError::Busy.fmt(out),
            Self::Contested => {
                out.write_str("another connection is replacing this reader on its seat")
            }
            Self::Reshared => {
                out.write_str("the exporter follows another journal than the one this reader reads")
            }
            Self::Failed(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for SeekError {}

impl From<SeekError> for Incomplete {
    fn from(error: SeekError) -> Self {
        match error {
            SeekError::Incomplete(incomplete) => incomplete,
            SeekError::Busy | SeekError::Contested | SeekError::Reshared | SeekError::Failed(_) => {
                Self {
                    complete_from: None,
                }
            }
        }
    }
}
