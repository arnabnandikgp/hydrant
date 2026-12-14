use {
    super::watcher::QUEUE_FILE_NAME_PREFIX,
    std::{
        ffi::OsStr,
        fs::{File, OpenOptions, TryLockError},
        io::{self, Read},
        os::unix::fs::FileExt,
        path::{Path, PathBuf},
    },
};

const FILE_PREFIX: &str = "reader-";
const FILE_SUFFIX: &str = ".lock";
const WORD: usize = size_of::<u64>();
const RECORD_LEN: usize = 2 * WORD;
const ATTACHING: u64 = u64::MAX;
const ATTACHED: u64 = 1;
/// A join recorded by a reader built on the earlier ring pins, whose slot word may carry the owner tag: the ring's recovery takes that word for an interrupted join and rejoins every lane at its newest message, so the record is read as an intent and the skip is reported.
const ATTACHED_ON_EARLIER_PINS: u64 = 0;

#[derive(Debug)]
pub(super) enum LockError {
    Held,
    Io(io::Error),
}

#[derive(Debug, PartialEq, Eq)]
enum Stage {
    Attaching,
    Attached,
}

#[derive(Debug, PartialEq, Eq)]
struct Record {
    queue: u64,
    stage: Stage,
}

impl Record {
    fn decode(bytes: &[u8]) -> Option<Self> {
        let (record, padding) = bytes.split_at_checked(RECORD_LEN)?;
        let (queue, stage) = record.split_at(WORD);
        padding.iter().all(|byte| *byte == 0).then_some(())?;
        let stage = match u64::from_le_bytes(stage.try_into().ok()?) {
            ATTACHING | ATTACHED_ON_EARLIER_PINS => Stage::Attaching,
            ATTACHED => Stage::Attached,
            _ => return None,
        };
        Some(Self {
            queue: u64::from_le_bytes(queue.try_into().ok()?),
            stage,
        })
    }

    fn encode_over(&self, earlier_len: usize) -> Vec<u8> {
        let stage = match self.stage {
            Stage::Attaching => ATTACHING,
            Stage::Attached => ATTACHED,
        };
        let mut bytes = Vec::with_capacity(earlier_len.max(RECORD_LEN));
        bytes.extend_from_slice(&self.queue.to_le_bytes());
        bytes.extend_from_slice(&stage.to_le_bytes());
        bytes.resize(earlier_len.max(RECORD_LEN), 0);
        bytes
    }
}

fn queue_id(queue: &OsStr) -> io::Result<u64> {
    queue
        .to_str()
        .and_then(|name| name.strip_prefix(QUEUE_FILE_NAME_PREFIX))
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "not a queue file name"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Inheritance {
    Nothing,
    Attached,
    Interrupted,
}

pub(super) struct ReaderLock {
    file: File,
    inherited: Option<Record>,
    replaced: Option<Record>,
}

impl ReaderLock {
    pub(super) fn acquire(state_dir: &Path, stream: &str) -> Result<Self, LockError> {
        std::fs::create_dir_all(state_dir).map_err(LockError::Io)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path_of(state_dir, stream))
            .map_err(LockError::Io)?;
        file.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => LockError::Held,
            TryLockError::Error(error) => LockError::Io(error),
        })?;
        let inherited = inherited(&file).map_err(LockError::Io)?;
        Ok(Self {
            file,
            inherited,
            replaced: None,
        })
    }

    pub(super) fn begin_attach(&mut self, queue: &OsStr) -> io::Result<Inheritance> {
        let queue = queue_id(queue)?;
        let inheritance = self.inherit(queue);
        if inheritance != Inheritance::Attached {
            self.write(&Record {
                queue,
                stage: Stage::Attaching,
            })?;
        }
        Ok(inheritance)
    }

    /// Undoes the `begin_attach` of an attach that made no subscriber.
    /// The lock inherits again what it inherited before, and an intent that replaced no record is removed: one left behind would be read by the next holder as an attach interrupted after its connect, which speaks for a slot this reader never took.
    pub(super) fn abandon_attach(&mut self) -> io::Result<()> {
        self.inherited = self.replaced.take();
        match &self.inherited {
            Some(record) => self.write(record),
            None => self.file.set_len(0),
        }
    }

    pub(super) fn record_attached(&mut self, queue: &OsStr) -> io::Result<()> {
        self.write(&Record {
            queue: queue_id(queue)?,
            stage: Stage::Attached,
        })
    }

    fn inherit(&mut self, queue: u64) -> Inheritance {
        self.replaced = self.inherited.take();
        match &self.replaced {
            Some(record) if record.queue == queue => match record.stage {
                Stage::Attached => Inheritance::Attached,
                Stage::Attaching => Inheritance::Interrupted,
            },
            _ => Inheritance::Nothing,
        }
    }

    fn write(&self, record: &Record) -> io::Result<()> {
        let earlier_len = self.file.metadata()?.len() as usize;
        self.file.write_all_at(&record.encode_over(earlier_len), 0)
    }
}

pub(super) fn path_of(state_dir: &Path, stream: &str) -> PathBuf {
    state_dir.join(format!("{FILE_PREFIX}{stream}{FILE_SUFFIX}"))
}

fn inherited(mut file: &File) -> io::Result<Option<Record>> {
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(Record::decode(&bytes))
}

#[cfg(test)]
mod tests;
