use std::{
    fs,
    path::{Path, PathBuf},
};

const STATE_SUFFIX: &str = ".hydrant";

/// The events directory of a ring and the state directory beside it, named after it with `.hydrant` appended, in which the reader keeps its lock.
///
/// It is made from the path of the events directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RingDirs {
    events: PathBuf,
    state: PathBuf,
}

impl RingDirs {
    /// The events directory, in which the publisher creates the stream.
    pub fn events(&self) -> &Path {
        &self.events
    }

    /// The state directory, which the reader creates.
    pub fn state(&self) -> &Path {
        &self.state
    }

    /// Directories made before the events directory existed could not be resolved then.
    pub(super) fn resolved(self) -> Self {
        Self::from(self.events)
    }
}

/// An events directory that exists is resolved to its canonical path, so that every spelling of it, relative or through a link, names one state directory and one reader lock.
impl<P: Into<PathBuf>> From<P> for RingDirs {
    fn from(events: P) -> Self {
        let events = events.into();
        let events = fs::canonicalize(&events).unwrap_or(events);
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
    use {super::*, crate::ring::toy::ScratchDir};

    #[test]
    fn every_spelling_of_an_events_directory_that_exists_names_one_state_directory() {
        let scratch = ScratchDir::new("dirs-spellings");
        let events = scratch.path.join("events");
        fs::create_dir_all(events.join("inside")).unwrap();
        let link = scratch.path.join("link");
        std::os::unix::fs::symlink(&events, &link).unwrap();
        let canonical = RingDirs::from(fs::canonicalize(&events).unwrap());

        for spelling in [
            events.clone(),
            events.join("."),
            events.join("inside").join(".."),
            scratch.path.join("link"),
            link.join("inside/.."),
        ] {
            assert_eq!(RingDirs::from(&spelling), canonical, "{spelling:?}");
        }
        assert_eq!(canonical.state().parent(), canonical.events().parent());
        assert_eq!(canonical.clone().resolved(), canonical);
    }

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
