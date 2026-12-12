use {
    super::reader_lock::LockError,
    std::{
        ffi::{OsStr, OsString},
        fs::{self, File, Metadata, TryLockError},
        os::unix::fs::MetadataExt,
        path::Path,
    },
};

/// A reader's claim to the only subscriber slot of one queue: an exclusive lock on the queue's own file, taken before the reader writes its intent and kept for as long as it may hold the slot.
///
/// The reader lock excludes the readers that keep their state in one directory. The queue's file is one for every reader of the queue, wherever it keeps its state and in whatever namespace it runs, so the claim is the owner of the slot written where every reader looks for it. The kernel holds it for the reader and lets it go when the reader dies and not before: a claim that is held belongs to a live reader, one that can be taken belongs to none, and no pid is recorded that another process could come to have.
pub(super) struct SlotClaim {
    queue: OsString,
    _file: File,
}

impl SlotClaim {
    /// `None` means the queue cannot be claimed as the one its stream publishes: its file cannot be opened, or its link names another file by the time the lock is held.
    pub(super) fn lay(link: &Path, queue: &OsStr) -> Result<Option<Self>, LockError> {
        let Ok(file) = File::open(link) else {
            return Ok(None);
        };
        file.try_lock().map_err(|error| match error {
            TryLockError::WouldBlock => LockError::Held,
            TryLockError::Error(error) => LockError::Io(error),
        })?;
        let locked = file.metadata().map_err(LockError::Io)?;
        let published = fs::metadata(link).is_ok_and(|named| same_file(&named, &locked));
        Ok(published.then(|| Self {
            queue: queue.to_owned(),
            _file: file,
        }))
    }

    pub(super) fn is_to(&self, queue: &OsStr) -> bool {
        self.queue == queue
    }
}

fn same_file(left: &Metadata, right: &Metadata) -> bool {
    left.dev() == right.dev() && left.ino() == right.ino()
}
