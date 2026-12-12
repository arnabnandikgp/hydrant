pub(crate) mod pidfd;

use {
    crate::pump::SourceState,
    std::{
        ffi::{OsStr, OsString},
        os::fd::OwnedFd,
        path::{Path, PathBuf},
        thread,
        time::{Duration, Instant},
    },
};

pub(super) const RESCAN_PERIOD: Duration = Duration::from_millis(20);
const STREAMS_DIRECTORY_NAME: &str = "event-streams";
pub(super) const QUEUE_FILE_NAME_PREFIX: &str = "queue-";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Watch {
    pub state: SourceState,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Liveness {
    Alive,
    Gone,
}

struct Published {
    name: OsString,
    publisher: Option<u32>,
}

enum Observed {
    Absent,
    Queue { name: OsString, liveness: Liveness },
}

pub struct StreamWatcher {
    stream_directory: PathBuf,
    observed: Observed,
    generation: u64,
    publisher: Option<OwnedFd>,
    next_rescan: Instant,
}

impl StreamWatcher {
    pub fn new(events_dir: &Path, stream: &str) -> Self {
        let mut watcher = Self {
            stream_directory: events_dir.join(STREAMS_DIRECTORY_NAME).join(stream),
            observed: Observed::Absent,
            generation: 0,
            publisher: None,
            next_rescan: Instant::now(),
        };
        watcher.refresh();
        watcher
    }

    pub fn watch(&self) -> Watch {
        let state = match self.observed {
            Observed::Absent => SourceState::Absent,
            Observed::Queue {
                liveness: Liveness::Alive,
                ..
            } => SourceState::Live,
            Observed::Queue {
                liveness: Liveness::Gone,
                ..
            } => SourceState::PublisherDead,
        };
        Watch {
            state,
            generation: self.generation,
        }
    }

    pub(crate) fn queue_name(&self) -> Option<&OsStr> {
        match &self.observed {
            Observed::Absent => None,
            Observed::Queue { name, .. } => Some(name),
        }
    }

    /// Where the stream directory names the file of `queue`.
    pub(super) fn queue_link(&self, queue: &OsStr) -> PathBuf {
        self.stream_directory.join(queue)
    }

    /// Reads the stream directory now, and leaves what the watcher last observed as it was.
    pub(super) fn publishes(&self, queue: &OsStr) -> bool {
        scan(&self.stream_directory).is_some_and(|published| published.name == queue)
    }

    pub fn observe(&mut self, now: Instant) -> Watch {
        if now >= self.next_rescan {
            self.rescan(now);
        }
        self.watch()
    }

    pub(crate) fn refresh(&mut self) -> Watch {
        self.rescan(Instant::now());
        self.watch()
    }

    pub fn wait(&mut self) -> Watch {
        thread::sleep(RESCAN_PERIOD);
        self.refresh()
    }

    fn rescan(&mut self, now: Instant) {
        self.next_rescan = now + RESCAN_PERIOD;
        match (scan(&self.stream_directory), &self.observed) {
            (None, Observed::Absent) => {}
            (None, Observed::Queue { .. }) => {
                self.observed = Observed::Absent;
                self.publisher = None;
            }
            (Some(published), Observed::Queue { name, .. }) if published.name == *name => {
                self.check_publisher();
            }
            (Some(published), _) => self.adopt(published),
        }
    }

    fn adopt(&mut self, published: Published) {
        self.generation += 1;
        let liveness = self.follow(published.publisher);
        self.observed = Observed::Queue {
            name: published.name,
            liveness,
        };
    }

    fn follow(&mut self, publisher: Option<u32>) -> Liveness {
        self.publisher = None;
        let Some(pid) = publisher else {
            return Liveness::Alive;
        };
        match pidfd::open(pid) {
            Ok(fd) => {
                self.publisher = Some(fd);
                Liveness::Alive
            }
            Err(error) if error.raw_os_error() == Some(libc::ESRCH) => Liveness::Gone,
            Err(_) => Liveness::Alive,
        }
    }

    fn check_publisher(&mut self) {
        if !self.publisher.as_ref().is_some_and(pidfd::exited) {
            return;
        }
        self.publisher = None;
        if let Observed::Queue { liveness, .. } = &mut self.observed {
            *liveness = Liveness::Gone;
        }
    }
}

fn scan(stream_directory: &Path) -> Option<Published> {
    let entry = std::fs::read_dir(stream_directory)
        .ok()?
        .filter_map(Result::ok)
        .find(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with(QUEUE_FILE_NAME_PREFIX))
        })?;
    Some(Published {
        name: entry.file_name(),
        publisher: publisher_of(&entry.path()),
    })
}

fn publisher_of(queue: &Path) -> Option<u32> {
    pidfd::owner_of(&std::fs::read_link(queue).ok()?)
}

#[cfg(test)]
mod tests;
