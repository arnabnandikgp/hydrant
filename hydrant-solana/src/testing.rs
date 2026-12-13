//! Support for the crate's tests.

use std::{
    env, fs,
    ops::Deref,
    path::{Path, PathBuf},
    process,
};

/// A path under the system's temporary directory, named after `name` and this process, at which nothing is left once the value drops, whether the test passed or is unwinding from a panic.
pub struct TempPath(PathBuf);

impl TempPath {
    /// The path, cleared of whatever an earlier run left at it. Nothing is created there.
    pub fn new(name: &str) -> Self {
        let path = env::temp_dir().join(format!("hydrant-{name}-{}", process::id()));
        remove(&path);
        Self(path)
    }
}

impl Deref for TempPath {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.0
    }
}

impl AsRef<Path> for TempPath {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        remove(&self.0);
    }
}

/// Removes what is at `path`: a directory with everything under it, or a file, link or socket.
fn remove(path: &Path) {
    let _ = fs::remove_dir_all(path).or_else(|_| fs::remove_file(path));
}
