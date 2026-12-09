use {
    super::{
        reader_lock::{Inheritance, ReaderLock, path_of},
        watcher::QUEUE_FILE_NAME_PREFIX,
    },
    std::{ffi::OsStr, fs, path::Path},
};

pub const LOCK_STREAM: &str = "fuzz.stream";

pub fn inherits_attachment(state_dir: &Path, lock_file: &[u8], queue: u64) -> Option<bool> {
    fs::create_dir_all(state_dir).ok()?;
    fs::write(path_of(state_dir, LOCK_STREAM), lock_file).ok()?;
    attach(state_dir, queue)
}

pub fn attach(state_dir: &Path, queue: u64) -> Option<bool> {
    let mut lock = ReaderLock::acquire(state_dir, LOCK_STREAM).ok()?;
    let name = format!("{QUEUE_FILE_NAME_PREFIX}{queue}");
    let inheritance = lock.begin_attach(OsStr::new(&name)).ok()?;
    lock.record_attached(OsStr::new(&name)).ok()?;
    Some(inheritance == Inheritance::Attached)
}
