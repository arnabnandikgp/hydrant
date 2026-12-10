use {
    hydrant::journal::Why,
    std::{fmt, io},
};

#[derive(Debug)]
pub enum ConnectError {
    NotServing,
    Mismatch(Why),
    Unauthenticated,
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
