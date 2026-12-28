// SPDX-License-Identifier: MIT OR Apache-2.0
//! A file that is there while somebody is at work, so that nobody else begins the same work.
//!
//! What counts is that the file is locked ([`crate::folder_lock`]). If whoever was at work has been killed, the file is
//! still there, but its lock is gone, and the next one takes it over.

use crate::folder_lock::{is_at, lock};
use std::fs::File;
use std::io;
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

/// So often others may come and go while this one tries. After that, something is wrong with the file system.
const TRIES: u32 = 100;

/// As long as this exists, nobody else gets the same one. At the end the file is removed.
#[derive(Debug)]
pub struct LockFile {
    file: File,
    path: PathBuf,
}

impl LockFile {
    /// Create the file at `path`, and lock it. `None`: somebody else has it.
    ///
    /// # Errors
    ///
    /// The file cannot be created, or its file system knows no locks.
    pub fn take(path: &Path) -> io::Result<Option<Self>> {
        let mut options = File::options();
        // Other users can't open it, so they can't lock it, either.
        options.append(true).create(true).mode(0o600);
        for _ in 0..TRIES {
            let file = options.open(path)?;
            let is_free = lock(&file).inspect_err(|_| {
                let _ = std::fs::remove_file(path);
            })?;
            if !is_free {
                return Ok(None);
            }
            // Whoever had it may have ended since this one was opened, and then this is a file that nobody else finds.
            if is_at(&file, path) {
                let path = path.to_owned();
                return Ok(Some(Self { file, path }));
            }
        }
        Err(io::Error::other("another file is there each time"))
    }
}

impl Drop for LockFile {
    fn drop(&mut self) {
        // It is still locked, so nobody else has it yet.
        if is_at(&self.file, &self.path) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt as _;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn folder(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ic-lock-file-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_file_is_there_as_long_as_somebody_has_it() {
        let dir = folder("there");
        let path = dir.join("lock");
        // The second time, the file is one that somebody has left who was killed.
        for _ in 0..2 {
            let first = LockFile::take(&path).unwrap().unwrap();
            assert!(LockFile::take(&path).unwrap().is_none());
            assert!(LockFile::take(&dir.join("other")).unwrap().is_some());
            drop(first);
            assert!(!path.exists());
            File::create(&path).unwrap();
        }
        std::fs::remove_file(&path).unwrap();
        assert!(LockFile::take(&dir.join("none").join("lock")).is_err());

        let first = LockFile::take(&path).unwrap().unwrap();
        let mode = path.metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "nobody else can lock it");
        // Somebody has removed it by hand, and somebody else has begun: that one keeps its file.
        std::fs::remove_file(&path).unwrap();
        let second = LockFile::take(&path).unwrap().unwrap();
        drop(first);
        assert!(LockFile::take(&path).unwrap().is_none());
        drop(second);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn many_at_once_get_it_one_after_the_other() {
        let dir = folder("many");
        let path = dir.join("lock");
        let is_at_work = AtomicBool::new(false);
        let work = || {
            for _ in 0..200 {
                let _only_one = loop {
                    if let Some(lock) = LockFile::take(&path).unwrap() {
                        break lock;
                    }
                    std::thread::yield_now();
                };
                assert!(!is_at_work.swap(true, Ordering::SeqCst), "two at once");
                std::thread::yield_now();
                is_at_work.store(false, Ordering::SeqCst);
            }
        };
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(work);
            }
        });
        assert!(!path.exists());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
