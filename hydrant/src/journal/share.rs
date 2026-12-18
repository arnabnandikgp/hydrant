use {
    super::{
        Journal,
        arm::InProcess,
        bell::{BELL_LINK, BELL_TEMPORARY_LINK, Ring, serve_arms, serve_wakes},
        futex::{ALL, Futex, Kernel, low_half},
        record::Meta,
        region::Region,
    },
    std::{
        fs, io,
        os::unix::fs::symlink,
        path::{Path, PathBuf},
        process,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering::Release},
        },
        thread::{self, JoinHandle},
    },
};

pub(super) const LINK: &str = "journal";
const TEMPORARY_LINK: &str = "journal.tmp";
const THREAD_NAME: &str = "hydrant-ringer";
const ARMER_THREAD_NAME: &str = "hydrant-armer";

pub(crate) struct Shared {
    _journal: Published,
    _bell: Published,
    _ringer: Ringer,
    _armer: Armer,
}

impl Shared {
    pub(super) fn start<M: Meta>(dir: &Path, journal: &Arc<Journal<M>>) -> io::Result<Self> {
        let ringer = Ringer::spawn(Arc::clone(journal))?;
        let armer = Armer::spawn(Arc::clone(journal))?;
        let bell = Published::named(dir, BELL_LINK, BELL_TEMPORARY_LINK, journal.bell.region())?;
        let link = Published::new(dir, &journal.layout.region)?;
        Ok(Self {
            _journal: link,
            _bell: bell,
            _ringer: ringer,
            _armer: armer,
        })
    }
}

pub(crate) struct Ringer {
    ring: Arc<Ring>,
    thread: Option<JoinHandle<()>>,
}

impl Ringer {
    pub(super) fn spawn<M: Meta>(journal: Arc<Journal<M>>) -> io::Result<Self> {
        let ring = journal.bell.ring();
        let served = Arc::clone(&ring);
        let thread = thread::Builder::new()
            .name(THREAD_NAME.into())
            .spawn(move || serve_wakes(&Kernel, &served, low_half(&journal.control.head)))?;
        Ok(Self {
            ring,
            thread: Some(thread),
        })
    }
}

impl Drop for Ringer {
    fn drop(&mut self) {
        self.ring.stopped.store(true, Release);
        self.ring.word.fetch_add(1, Release);
        Kernel.wake(&self.ring.word, ALL);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The thread that makes the writer cross a barrier for the followers that ask: a follower is another process, and the barrier the kernel gives without privilege reaches only the threads of the process that calls it.
pub(crate) struct Armer {
    stopped: Arc<AtomicBool>,
    rouse: Box<dyn Fn() + Send>,
    thread: Option<JoinHandle<()>>,
}

impl Armer {
    pub(super) fn spawn<M: Meta>(journal: Arc<Journal<M>>) -> io::Result<Self> {
        let stopped = Arc::new(AtomicBool::new(false));
        let (served, stop) = (Arc::clone(&journal), Arc::clone(&stopped));
        let thread = thread::Builder::new()
            .name(ARMER_THREAD_NAME.into())
            .spawn(move || {
                let bell = &served.bell;
                serve_arms(&Kernel, &InProcess, bell.asked(), bell.served(), &stop);
            })?;
        let rouse = move || {
            let asked = journal.bell.asked();
            asked.fetch_add(1, Release);
            Kernel.wake(asked, ALL);
        };
        Ok(Self {
            stopped,
            rouse: Box::new(rouse),
            thread: Some(thread),
        })
    }
}

impl Drop for Armer {
    fn drop(&mut self) {
        self.stopped.store(true, Release);
        (self.rouse)();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

pub(crate) struct Published {
    link: PathBuf,
    target: PathBuf,
}

impl Published {
    pub(super) fn new(dir: &Path, region: &Region) -> io::Result<Self> {
        Self::named(dir, LINK, TEMPORARY_LINK, region)
    }

    pub(super) fn named(
        dir: &Path,
        name: &str,
        temporary_name: &str,
        region: &Region,
    ) -> io::Result<Self> {
        let descriptor = region
            .descriptor()
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        fs::create_dir_all(dir)?;
        let target = PathBuf::from(format!("/proc/{}/fd/{descriptor}", process::id()));
        let temporary = dir.join(temporary_name);
        remove_if_present(&temporary)?;
        symlink(&target, &temporary)?;
        let link = dir.join(name);
        fs::rename(&temporary, &link)?;
        Ok(Self { link, target })
    }

    fn is_ours(&self) -> bool {
        fs::read_link(&self.link).is_ok_and(|target| target == self.target)
    }
}

impl Drop for Published {
    fn drop(&mut self) {
        if self.is_ours() {
            let _ = fs::remove_file(&self.link);
        }
    }
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

#[cfg(all(test, target_os = "linux", not(miri)))]
mod tests;

#[cfg(all(test, not(target_os = "linux")))]
mod tests {
    use crate::journal::{ConfigError, JournalConfig, Share, open};

    #[test]
    fn sharing_is_refused_where_there_is_no_memfd() {
        let result = open::<u8>(JournalConfig {
            budget: 2 << 20,
            largest_update: 256 << 10,
            open_drafts: 1,
            share: Some(Share {
                dir: std::env::temp_dir(),
                schema: 0,
            }),
            ..JournalConfig::default()
        });

        assert!(matches!(result, Err(ConfigError::Share(_))));
    }
}
