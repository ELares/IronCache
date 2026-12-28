// SPDX-License-Identifier: MIT OR Apache-2.0
//! A folder that only one process at a time may use.
//!
//! What is locked is the folder itself (`flock`), so nothing is left behind in it. The system lets go of the lock when
//! the process has ended, however that has happened. On a network drive it only keeps away the processes of the same
//! machine.

use std::fs::File;
use std::io;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd};
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;

/// As long as this exists, nobody else can lock the same folder.
#[derive(Debug)]
pub struct FolderLock {
    folder: File,
}

impl FolderLock {
    /// Lock the folder at `path`. `None`: somebody else has locked it.
    ///
    /// # Errors
    ///
    /// The folder cannot be opened, or its file system knows no locks.
    pub fn take(path: &Path) -> io::Result<Option<Self>> {
        let folder = File::open(path)?;
        Ok(lock(&folder)?.then_some(FolderLock { folder }))
    }

    /// Whether this is the lock of the folder at `path`.
    #[must_use]
    pub fn is_of(&self, path: &Path) -> bool {
        is_at(&self.folder, path)
    }

    /// The same lock once more, for a program that this process starts while the result exists. That program gets it
    /// with [`Self::lent`], under the number of this file. The folder is free when neither of the two has it any more.
    ///
    /// # Errors
    ///
    /// This process has too many open files.
    pub fn lend(&self) -> io::Result<OwnedFd> {
        // All other files that Rust opens or copies are closed in a program that is started.
        // SAFETY: this takes the number of a file that is open, and touches no memory.
        let copy = unsafe { libc::dup(self.folder.as_raw_fd()) };
        if copy < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: it is open, and nobody else knows of it.
        Ok(unsafe { OwnedFd::from_raw_fd(copy) })
    }

    /// The lock that the process that has started this one has lent to it under `number` ([`Self::lend`]). `None`: there
    /// is no such one.
    #[must_use]
    pub fn lent(number: RawFd) -> Option<Self> {
        // SAFETY: this only asks about the number, which may be that of no file at all.
        let flags = unsafe { libc::fcntl(number, libc::F_GETFD) };
        // What this process has opened itself would be closed in a program that it starts.
        if flags < 0 || flags & libc::FD_CLOEXEC != 0 {
            return None;
        }
        // SAFETY: the file is open, and nobody in this process has opened it, or knows of it.
        let lent = unsafe { File::from_raw_fd(number) };
        // Unlike this one, its copy is not passed on to the programs that this process starts.
        let folder = lent.try_clone().ok()?;
        lock(&folder).ok()?.then_some(FolderLock { folder })
    }
}

/// Lock this file or folder until it is closed. Returns whether nobody else has locked it.
pub(crate) fn lock(file: &File) -> io::Result<bool> {
    // SAFETY: this takes the number of a file that is open, and touches no memory.
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        return Ok(true);
    }
    match io::Error::last_os_error() {
        e if e.kind() == io::ErrorKind::WouldBlock => Ok(false),
        e => Err(e),
    }
}

/// Whether this open file or folder is the one at `path`.
pub(crate) fn is_at(file: &File, path: &Path) -> bool {
    match (file.metadata(), path.metadata()) {
        (Ok(this), Ok(that)) => (this.dev(), this.ino()) == (that.dev(), that.ino()),
        _ => false,
    }
}

/// Whether there is a folder at `path`, not only a link to one, and it belongs to the user of this process, so that
/// nobody else can have made it.
#[must_use]
pub fn is_our_folder(path: &Path) -> bool {
    // SAFETY: it has no conditions, and always succeeds.
    let our_user = unsafe { libc::geteuid() };
    path.symlink_metadata()
        .is_ok_and(|found| found.is_dir() && found.uid() == our_user)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::IntoRawFd as _;
    use std::path::PathBuf;
    use std::process::{Child, Command, Stdio};

    fn folder(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ic-lock-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn is_free(folder: &Path) -> bool {
        FolderLock::take(folder).unwrap().is_some()
    }

    /// A program that goes on until it is told to end.
    fn program() -> Child {
        let mut cat = Command::new("cat");
        cat.stdin(Stdio::piped()).stdout(Stdio::null());
        cat.spawn().unwrap()
    }

    fn end(mut program: Child) {
        program.kill().unwrap();
        program.wait().unwrap();
    }

    #[test]
    fn what_others_can_have_made_is_not_our_folder() {
        let dir = folder("ours");
        assert!(is_our_folder(&dir));
        let link = dir.join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        let file = dir.join("file");
        File::create(&file).unwrap();
        assert!(!is_our_folder(&link) && !is_our_folder(&file));
        assert!(!is_our_folder(&dir.join("nothing")));
        // This one belongs to the administrator, who may run this test.
        let is_admin = file.metadata().unwrap().uid() == 0;
        assert_eq!(is_our_folder(Path::new("/")), is_admin);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn only_one_at_a_time_has_a_folder() {
        let dir = folder("one");
        let other = dir.join("other");
        std::fs::create_dir_all(&other).unwrap();
        let lock = FolderLock::take(&dir).unwrap().unwrap();
        assert!(lock.is_of(&dir) && !lock.is_of(&other) && !lock.is_of(&dir.join("none")));
        assert!(!is_free(&dir));
        assert!(is_free(&other), "a folder in it is another one");
        // The same folder under another name.
        let link = dir.join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        assert!(lock.is_of(&link) && !is_free(&link));
        drop(lock);
        assert!(is_free(&dir));
        assert!(FolderLock::take(&dir.join("none")).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// This is one test, because a program also gets what another thread lends at this moment.
    #[test]
    fn only_a_program_that_it_was_lent_to_has_it_too() {
        let dir = folder("lent");
        let lock = || FolderLock::take(&dir).unwrap().unwrap();
        let first = lock();
        let other = program();
        drop(first);
        assert!(is_free(&dir), "it was not lent to that one");
        end(other);

        let first = lock();
        let lent = first.lend().unwrap();
        let other = program();
        drop((first, lent));
        assert!(!is_free(&dir), "the other one still has it");
        end(other);
        assert!(is_free(&dir));

        // How the other one gets it. Here it is this process, too.
        let first = lock();
        assert!(FolderLock::lent(first.folder.as_raw_fd()).is_none());
        for number in [-1, 1 << 20] {
            assert!(FolderLock::lent(number).is_none(), "{number}");
        }
        let lent = first.lend().unwrap();
        let found = FolderLock::lent(lent.into_raw_fd()).unwrap();
        assert!(found.is_of(&dir));
        drop(first);
        assert!(!is_free(&dir));
        let other = program();
        drop(found);
        assert!(is_free(&dir), "it was not passed on");
        end(other);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
