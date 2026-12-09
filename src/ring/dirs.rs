use std::path::{Path, PathBuf};

const STATE_SUFFIX: &str = ".hydrant";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RingDirs {
    events: PathBuf,
    state: PathBuf,
}

impl RingDirs {
    pub fn events(&self) -> &Path {
        &self.events
    }

    pub fn state(&self) -> &Path {
        &self.state
    }
}

impl<P: Into<PathBuf>> From<P> for RingDirs {
    fn from(events: P) -> Self {
        let events = events.into();
        let mut name = events.file_name().unwrap_or_default().to_owned();
        name.push(STATE_SUFFIX);
        Self {
            state: events.with_file_name(name),
            events,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_state_directory_is_a_sibling_named_after_the_events_directory() {
        let dirs = RingDirs::from("/mnt/ledger/events");
        assert_eq!(dirs.events(), Path::new("/mnt/ledger/events"));
        assert_eq!(dirs.state(), Path::new("/mnt/ledger/events.hydrant"));
        assert_eq!(
            RingDirs::from("events/").state(),
            Path::new("events.hydrant")
        );
    }
}
