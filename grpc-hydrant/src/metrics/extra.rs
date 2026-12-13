use {
    super::Kind,
    std::{fmt, sync::Arc},
};

/// A series a process adds to its metrics endpoint beside the server's own: a name, a help text, and a reading taken at each scrape.
///
/// The name and the help text are written as given, so they must be a valid Prometheus metric name and a help text of one line. A clone reads the same value.
#[derive(Clone)]
pub struct Extra {
    name: &'static str,
    help: &'static str,
    kind: Kind,
    read: Arc<dyn Fn() -> u64 + Send + Sync>,
}

impl Extra {
    /// A counter, which only grows, read by `read` at each scrape.
    pub fn counter(
        name: &'static str,
        help: &'static str,
        read: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        Self::new(name, help, Kind::Counter, read)
    }

    /// A gauge, which goes up and down, read by `read` at each scrape.
    pub fn gauge(
        name: &'static str,
        help: &'static str,
        read: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        Self::new(name, help, Kind::Gauge, read)
    }

    fn new(
        name: &'static str,
        help: &'static str,
        kind: Kind,
        read: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            name,
            help,
            kind,
            read: Arc::new(read),
        }
    }

    pub(super) fn write(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        super::header(out, self.name, self.kind, self.help)?;
        writeln!(out, "{} {}", self.name, (self.read)())
    }
}

impl fmt::Debug for Extra {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Extra")
            .field("name", &self.name)
            .field("kind", &self.kind.to_string())
            .finish_non_exhaustive()
    }
}
