//! The reader lock's file as the `reader_lock` fuzz target drives it. It is built only with the `fuzzing` feature and is no part of the library's interface.

use {
    super::{
        reader_lock::{Inheritance, ReaderLock, path_of},
        watcher::QUEUE_FILE_NAME_PREFIX,
    },
    std::{ffi::OsStr, fs, path::Path},
};

/// The stream whose lock file the target writes.
pub const LOCK_STREAM: &str = "fuzz.stream";

/// Writes `lock_file` as the lock of [`LOCK_STREAM`] in `state_dir` and attaches as [`attach`] does. `None` when a file operation fails.
pub fn inherits_attachment(state_dir: &Path, lock_file: &[u8], queue: u64) -> Option<bool> {
    fs::create_dir_all(state_dir).ok()?;
    fs::write(path_of(state_dir, LOCK_STREAM), lock_file).ok()?;
    attach(state_dir, queue)
}

/// Takes the lock of [`LOCK_STREAM`] in `state_dir`, attaches to the queue numbered `queue` and records it. It answers whether the lock said the holder before was attached to that queue, which is when a reader takes over its subscriber slot, and `None` when the lock cannot be taken or written.
pub fn attach(state_dir: &Path, queue: u64) -> Option<bool> {
    let mut lock = ReaderLock::acquire(state_dir, LOCK_STREAM).ok()?;
    let name = format!("{QUEUE_FILE_NAME_PREFIX}{queue}");
    let intent = lock.begin_attach(OsStr::new(&name)).ok()?;
    lock.record_attached(OsStr::new(&name)).ok()?;
    Some(intent.inheritance == Inheritance::Attached)
}
