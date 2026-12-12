use {
    super::{plan::ONLY_SUBSCRIBER_SLOT, watcher::QUEUE_FILE_NAME_PREFIX},
    std::{
        collections::hash_map::RandomState,
        ffi::OsStr,
        fs::{File, OpenOptions, TryLockError},
        hash::BuildHasher,
        io::{self, Read},
        num::NonZeroU32,
        os::unix::fs::FileExt,
        path::{Path, PathBuf},
    },
};

const FILE_PREFIX: &str = "reader-";
const FILE_SUFFIX: &str = ".lock";
const WORD: usize = size_of::<u64>();
const RECORD_LEN: usize = 2 * WORD;
const OWNED_RECORD_LEN: usize = RECORD_LEN + WORD;
const ATTACHING: u64 = u64::MAX;
const ATTACHED: u64 = ONLY_SUBSCRIBER_SLOT as u64;
/// The format of a record that names the owner its reader joined the slot with, in the high half of the word after the stage. The first format names none and ends after the stage, where a record of it has only zeros.
const OWNED_FORMAT: u32 = 2;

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

/// The record of the last attach of the reader that held the lock: the queue, how far the attach got, and the owner tag it joins the slot with.
/// `owner` is `None` only in a record written before readers joined with an owner, which a reader then recovers as those readers did.
#[derive(Debug, PartialEq, Eq)]
struct Record {
    queue: u64,
    stage: Stage,
    owner: Option<NonZeroU32>,
}

impl Record {
    fn decode(bytes: &[u8]) -> Option<Self> {
        let (record, rest) = bytes.split_at_checked(RECORD_LEN)?;
        let (queue, stage) = record.split_at(WORD);
        let (owner, padding) = match rest.split_at_checked(WORD) {
            Some((word, padding)) if word.iter().any(|byte| *byte != 0) => (
                Some(owner_of(u64::from_le_bytes(word.try_into().ok()?))?),
                padding,
            ),
            _ => (None, rest),
        };
        padding.iter().all(|byte| *byte == 0).then_some(())?;
        let stage = match u64::from_le_bytes(stage.try_into().ok()?) {
            ATTACHING => Stage::Attaching,
            ATTACHED => Stage::Attached,
            _ => return None,
        };
        Some(Self {
            queue: u64::from_le_bytes(queue.try_into().ok()?),
            stage,
            owner,
        })
    }

    fn encode_over(&self, earlier_len: usize) -> Vec<u8> {
        let stage = match self.stage {
            Stage::Attaching => ATTACHING,
            Stage::Attached => ATTACHED,
        };
        let len = match self.owner {
            Some(_) => OWNED_RECORD_LEN,
            None => RECORD_LEN,
        };
        let mut bytes = Vec::with_capacity(earlier_len.max(len));
        bytes.extend_from_slice(&self.queue.to_le_bytes());
        bytes.extend_from_slice(&stage.to_le_bytes());
        if let Some(owner) = self.owner {
            let word = (u64::from(OWNED_FORMAT) << 32) | u64::from(owner.get());
            bytes.extend_from_slice(&word.to_le_bytes());
        }
        bytes.resize(earlier_len.max(len), 0);
        bytes
    }
}

/// The owner tag of a word in the owned format, `None` for any other word: a word of a later format is not read as an owner of this one.
fn owner_of(word: u64) -> Option<NonZeroU32> {
    (word >> 32 == u64::from(OWNED_FORMAT)).then_some(())?;
    NonZeroU32::new(word as u32)
}

/// A random tag, drawn as the lanes draw their nonce. It needs to be unique only among the readers of one queue, which the claim on the queue already keeps from holding the slot at once: the tag tells a slot a reader of this state directory joined from one joined by any other subscriber, which joins with no tag or a tag of its own.
fn fresh_owner() -> NonZeroU32 {
    loop {
        if let Some(owner) = NonZeroU32::new(RandomState::new().hash_one(()) as u32) {
            return owner;
        }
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

/// What `begin_attach` hands the attach: what it inherited, and the owner tag to join the slot with and to recover it on.
/// The tag is the one of the record inherited for the same queue, so that a reader recovers the slot only on the tag its predecessor joined with, and a fresh one otherwise. `None` only when that record is of the format that named no owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Intent {
    pub(super) inheritance: Inheritance,
    pub(super) owner: Option<NonZeroU32>,
}

pub(super) struct ReaderLock {
    file: File,
    inherited: Option<Record>,
    replaced: Option<Record>,
    owner: Option<NonZeroU32>,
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
            owner: None,
        })
    }

    /// Writes the intent to attach to `queue` with the owner tag it returns, before the attach joins, so that a reader killed in the join leaves its tag to the next holder.
    pub(super) fn begin_attach(&mut self, queue: &OsStr) -> io::Result<Intent> {
        let queue = queue_id(queue)?;
        let (inheritance, inherited_owner) = self.inherit(queue);
        let owner = match inheritance {
            Inheritance::Nothing => Some(fresh_owner()),
            Inheritance::Attached | Inheritance::Interrupted => inherited_owner,
        };
        self.owner = owner;
        if inheritance != Inheritance::Attached {
            self.write(&Record {
                queue,
                stage: Stage::Attaching,
                owner,
            })?;
        }
        Ok(Intent { inheritance, owner })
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

    /// Records the attach to `queue` that the last `begin_attach` began, with its owner tag.
    pub(super) fn record_attached(&mut self, queue: &OsStr) -> io::Result<()> {
        self.write(&Record {
            queue: queue_id(queue)?,
            stage: Stage::Attached,
            owner: self.owner,
        })
    }

    fn inherit(&mut self, queue: u64) -> (Inheritance, Option<NonZeroU32>) {
        self.replaced = self.inherited.take();
        match &self.replaced {
            Some(record) if record.queue == queue => match record.stage {
                Stage::Attached => (Inheritance::Attached, record.owner),
                Stage::Attaching => (Inheritance::Interrupted, record.owner),
            },
            _ => (Inheritance::Nothing, None),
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
