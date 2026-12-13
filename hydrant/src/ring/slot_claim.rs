use {
    super::reader_lock::LockError,
    std::{
        ffi::{OsStr, OsString},
        fs::{self, File, Metadata, TryLockError},
        io,
        os::unix::fs::MetadataExt,
        path::Path,
    },
};

/// A reader's claim to the only subscriber slot of one queue: an exclusive lock on the queue's own file, taken before the reader writes its intent and kept for as long as it may hold the slot.
///
/// The reader lock excludes the readers that keep their state in one directory. The queue's file is one for every reader of the queue, wherever it keeps its state and in whatever namespace it runs, so the claim is the owner of the slot written where every reader looks for it. The kernel holds it for the reader and lets it go when the reader dies and not before: a claim that is held belongs to a live reader, one that can be taken belongs to none, and no pid is recorded that another process could come to have.
///
/// The lock belongs to the open file, not to the process: the file is opened close-on-exec, so a child the reader spawns lets it go at its exec, but a child it forks and that does not exec holds it on after the reader dies, and the next reader is refused as running until that child exits too. That errs towards a refusal, never towards a slot recovered from a live reader.
pub(super) struct SlotClaim {
    queue: OsString,
    _file: File,
}

impl SlotClaim {
    /// `None` means the queue cannot be claimed as the one its stream publishes: its file is gone, or its link names another file by the time the lock is held.
    pub(super) fn lay(link: &Path, queue: &OsStr) -> Result<Option<Self>, LockError> {
        let file = match File::open(link) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(LockError::Io(error)),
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

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use {
        super::SlotClaim,
        crate::ring::toy::{ScratchDir, without_forks},
        std::{
            ffi::OsStr,
            fs,
            io::Read,
            process::{Command, Stdio},
        },
    };

    #[test]
    fn a_child_the_claimer_spawned_does_not_keep_its_claim_once_the_claimer_lets_it_go() {
        let scratch = ScratchDir::new("claim-spawned");
        let (queue, file) = (OsStr::new("queue-1"), scratch.path.join("queue-1"));
        fs::write(&file, b"").unwrap();

        // No other test forks while the claim is open, so the only process that can come to hold it is the claimer's own child, spawned here and not through `spawn`, which waits for the guard. `Command::spawn` returns as soon as the child's exec is past the point of no return, before the kernel closes its close-on-exec descriptors, so the child says it is running its new program, which it does only once they are closed.
        let (mut child, again) = without_forks(|| {
            let claim = SlotClaim::lay(&file, queue).unwrap().unwrap();
            let mut child = Command::new("sh")
                .args(["-c", "echo; exec sleep 60"])
                .stdout(Stdio::piped())
                .spawn()
                .unwrap();
            let mut running = [0; 1];
            child
                .stdout
                .take()
                .unwrap()
                .read_exact(&mut running)
                .unwrap();
            drop(claim);
            let again = SlotClaim::lay(&file, queue).map(|claim| claim.is_some());
            (child, again)
        });
        let _ = child.kill();
        let _ = child.wait();

        assert!(matches!(again, Ok(true)), "{again:?}");
    }

    #[test]
    fn a_queue_whose_file_is_gone_is_not_claimed_and_is_no_error() {
        let scratch = ScratchDir::new("claim-gone");
        let gone = SlotClaim::lay(&scratch.path.join("queue-1"), OsStr::new("queue-1"));

        assert!(matches!(gone, Ok(None)));
    }
}
