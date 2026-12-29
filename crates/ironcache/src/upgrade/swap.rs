// SPDX-License-Identifier: MIT OR Apache-2.0
//! How `ironcache upgrade` puts the new program in the place of the old one (docs/design/UPGRADE.md, "Atomic swap with one
//! retained slot").
//!
//! 1. The new one is copied to `<target>.new`, so that it is in the same folder ([`Staged`]). Whatever is checked is checked
//!    there: what was checked is what is installed. Up to here, the server has not noticed anything.
//! 2. `<target>.old` becomes a second name of the old program, or a copy of it where a file can't have two names. One
//!    predecessor is kept, not all of them. If the new program is the one that is there already, `<target>.old` stays as it
//!    is: it is the last one that was different, and so the only way back.
//! 3. `<target>.new` is renamed to `<target>`. For the file system this is one step. So whatever happens, even if the machine
//!    loses its power, there is one of the two programs at the place where systemd looks for it, and it is complete.
//!
//! Nobody writes to the old program, which Linux would not allow while it runs. To go back takes a copy of it, so that the
//! next one who writes to the program does not change both. If there is no room for that, because the new version has filled
//! the disk, the old program gets a second name instead.

use std::ffi::OsString;
use std::fs::{File, Permissions};
use std::io::{self, Write as _};
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};

/// Why a program could not be put in its place.
#[derive(Debug, thiserror::Error)]
pub enum SwapError {
    /// There is no copy of it. Often this command may not write to the folder, or the disk is full.
    #[error("copying {} to {}: {why}", from.display(), to.display())]
    Copy {
        /// The program.
        from: PathBuf,
        /// Where the copy should be.
        to: PathBuf,
        /// What went wrong.
        why: io::Error,
    },
    /// The last step has failed.
    #[error("renaming {} to {}: {why}", from.display(), to.display())]
    Rename {
        /// The program.
        from: PathBuf,
        /// Where it should be.
        to: PathBuf,
        /// What went wrong.
        why: io::Error,
    },
    /// The link would become a file, and what it points at would stay as it is.
    #[error(
        "the target {} is a symlink; point --target at the real binary it resolves to \
         (refusing to clobber a symlink into a regular file)",
        target.display()
    )]
    SymlinkTarget {
        /// The link.
        target: PathBuf,
    },
}

/// `<target>.new`: the new program until it is in its place.
#[must_use]
pub fn new_path(target: &Path) -> PathBuf {
    next_to(target, ".new")
}

/// `<target>.lock`: it is there while an upgrade is at work.
#[must_use]
pub fn lock_path(target: &Path) -> PathBuf {
    next_to(target, ".lock")
}

/// `<target>.old`: the program that was replaced last.
#[must_use]
pub fn old_path(target: &Path) -> PathBuf {
    next_to(target, ".old")
}

fn next_to(target: &Path, ending: &str) -> PathBuf {
    let mut path = OsString::from(target);
    path.push(ending);
    path.into()
}

/// See [`SwapError::SymlinkTarget`].
///
/// # Errors
/// If `target` is a symlink.
pub fn refuse_symlink(target: &Path) -> Result<(), SwapError> {
    // This does not follow the link.
    match std::fs::symlink_metadata(target) {
        Ok(meta) if meta.file_type().is_symlink() => Err(SwapError::SymlinkTarget {
            target: target.to_owned(),
        }),
        _ => Ok(()),
    }
}

/// A program next to the one that it is to replace. It is removed again unless it gets there.
#[derive(Debug)]
pub struct Staged {
    path: PathBuf,
    target: PathBuf,
}

impl Staged {
    /// Copy the new program to [`new_path`]. Nobody can run the copy before it is approved.
    ///
    /// # Errors
    /// [`SwapError::Copy`].
    pub fn new(program: &Path, target: &Path) -> Result<Self, SwapError> {
        // From here on, half a file is removed as well.
        let copy = Self {
            path: new_path(target),
            target: target.to_owned(),
        };
        write_copy(program, &copy.path).map_err(|why| copy.failed(program, why))?;
        Ok(copy)
    }

    /// Where the copy is.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The copy is what it should be. It can be run from now on, and is on the disk for certain.
    ///
    /// # Errors
    /// [`SwapError::Copy`].
    pub fn approve(&self) -> Result<(), SwapError> {
        make_runnable(&self.path).map_err(|why| self.failed(&self.target, why))
    }

    fn failed(&self, from: &Path, why: io::Error) -> SwapError {
        SwapError::Copy {
            from: from.to_owned(),
            to: self.path.clone(),
            why,
        }
    }

    /// Keep the program at the target as [`old_path`], unless it is the same as this one, and put the copy in its place.
    ///
    /// # Errors
    /// The old program is still in its place then.
    pub fn put_in_place(self) -> Result<(), SwapError> {
        let old = old_path(&self.target);
        if old.is_file() && are_the_same(&self.path, &self.target) {
            return self.replace();
        }
        // A link has to be new.
        let _ = std::fs::remove_file(&old);
        if std::fs::hard_link(&self.target, &old).is_err() {
            let kept = write_copy(&self.target, &old).and_then(|()| make_runnable(&old));
            kept.map_err(|why| SwapError::Copy {
                from: self.target.clone(),
                to: old,
                why,
            })?;
        }
        self.replace()
    }

    fn replace(self) -> Result<(), SwapError> {
        std::fs::rename(&self.path, &self.target).map_err(|why| SwapError::Rename {
            from: self.path.clone(),
            to: self.target.clone(),
            why,
        })?;
        sync_folder(&self.target);
        Ok(())
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        // Usually it has another name by now.
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Put the program that was replaced last back in its place. It also stays at [`old_path`], for the next upgrade that fails.
///
/// # Errors
/// The program at `target` is still in its place then.
pub fn rollback(target: &Path) -> Result<(), SwapError> {
    let old = old_path(target);
    // From here on, half a file is removed as well.
    let program = Staged {
        path: next_to(target, ".restore"),
        target: target.to_owned(),
    };
    let copy = write_copy(&old, &program.path).and_then(|()| make_runnable(&program.path));
    if let Err(why) = copy {
        let _ = std::fs::remove_file(&program.path);
        let link = std::fs::hard_link(&old, &program.path);
        link.map_err(|_| program.failed(&old, why))?;
        let _ = std::fs::set_permissions(&program.path, Permissions::from_mode(0o755));
    }
    program.replace()
}

/// Whether two programs are the same, byte by byte. If one of them can't be read, they are not.
fn are_the_same(one: &Path, other: &Path) -> bool {
    let length = |path: &Path| path.metadata().map(|file| file.len()).ok();
    if length(one) != length(other) {
        return false;
    }
    match (std::fs::read(one), std::fs::read(other)) {
        (Ok(one), Ok(other)) => one == other,
        _ => false,
    }
}

/// Copy a file. Only its owner can do anything with the copy.
fn write_copy(from: &Path, to: &Path) -> io::Result<()> {
    let program = std::fs::read(from)?;
    // What an upgrade has left that was ended by force.
    let _ = std::fs::remove_file(to);
    let mut file = File::options()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(to)?;
    file.write_all(&program)
}

/// Anybody can run this file from now on, and it is on the disk for certain.
fn make_runnable(path: &Path) -> io::Result<()> {
    std::fs::set_permissions(path, Permissions::from_mode(0o755))?;
    File::open(path)?.sync_all()?;
    sync_folder(path);
    Ok(())
}

/// Have the names of the files in this folder on the disk, too. Some file systems can't do this, and do well without.
fn sync_folder(file: &Path) {
    let folder = file
        .parent()
        .filter(|folder| !folder.as_os_str().is_empty());
    if let Ok(folder) = File::open(folder.unwrap_or(Path::new("."))) {
        let _ = folder.sync_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::MetadataExt as _;

    /// A folder with a program in it.
    struct Folder(PathBuf);

    impl Folder {
        fn new(name: &str) -> Self {
            let name = format!("ic-upgrade-swap-{name}-{}", std::process::id());
            let folder = Self(std::env::temp_dir().join(name));
            std::fs::remove_dir_all(&folder.0).ok();
            std::fs::create_dir_all(&folder.0).unwrap();
            folder.write("ironcache", "1");
            folder
        }

        fn write(&self, file: &str, text: &str) {
            std::fs::write(self.0.join(file), text).unwrap();
        }

        fn target(&self) -> PathBuf {
            self.0.join("ironcache")
        }

        /// Put a program with this text in the place of the one that is there.
        fn swap(&self, text: &str) -> Result<(), SwapError> {
            self.write("candidate", text);
            let staged = Staged::new(&self.0.join("candidate"), &self.target())?;
            assert_eq!(staged.path(), self.0.join("ironcache.new"));
            staged.approve()?;
            staged.put_in_place()
        }

        /// Its files, and what is in them.
        fn has(&self) -> String {
            let mut files: Vec<String> = std::fs::read_dir(&self.0)
                .unwrap()
                .map(|file| file.unwrap().path())
                .filter(|path| path.is_file() && !path.ends_with("candidate"))
                .map(|path| {
                    let name = path.file_name().unwrap().to_str().unwrap();
                    format!("{name} {}", std::fs::read_to_string(&path).unwrap())
                })
                .collect();
            files.sort();
            files.join(", ")
        }
    }

    impl Drop for Folder {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).ok();
        }
    }

    #[test]
    fn the_program_before_the_last_swap_is_kept() {
        let folder = Folder::new("kept");
        let first = folder.target().metadata().unwrap().ino();
        folder.swap("2").unwrap();
        assert_eq!(folder.has(), "ironcache 2, ironcache.old 1");
        // To copy it would take longer, and the clients are waiting.
        let kept = old_path(&folder.target()).metadata().unwrap().ino();
        assert_eq!(kept, first);
        folder.swap("3").unwrap();
        assert_eq!(folder.has(), "ironcache 3, ironcache.old 2");
        for _ in 0..2 {
            rollback(&folder.target()).unwrap();
            assert_eq!(folder.has(), "ironcache 2, ironcache.old 2");
        }
        folder.swap("4").unwrap();
        assert_eq!(folder.has(), "ironcache 4, ironcache.old 2");
        let mode = folder.target().metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o755);
    }

    /// Whoever writes to a program that is not running does not change the other one. But without room for a copy it has to
    /// be the same file.
    #[test]
    fn to_go_back_works_without_a_copy() {
        let folder = Folder::new("nocopy");
        folder.swap("2").unwrap();
        let old = old_path(&folder.target());
        let is_one_file = || {
            let number = |path: &Path| path.metadata().unwrap().ino();
            number(&folder.target()) == number(&old)
        };
        rollback(&folder.target()).unwrap();
        assert!(!is_one_file());
        // Nobody can read it, so nobody can copy it, except the administrator.
        std::fs::set_permissions(&old, Permissions::from_mode(0o000)).unwrap();
        if std::fs::read(&old).is_ok() {
            return;
        }
        folder.swap("3").unwrap();
        std::fs::set_permissions(&old, Permissions::from_mode(0o000)).unwrap();
        rollback(&folder.target()).unwrap();
        assert!(is_one_file());
        assert_eq!(folder.has(), "ironcache 1, ironcache.old 1");
        let mode = folder.target().metadata().unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o755);
    }

    /// Why there is no copy says more than why there is no link, either.
    #[test]
    fn who_cannot_go_back_hears_why() {
        let folder = Folder::new("noway");
        let old = old_path(&folder.target());
        std::fs::create_dir(&old).unwrap();
        let why = std::fs::read(&old).unwrap_err().to_string();
        let failed = rollback(&folder.target()).unwrap_err().to_string();
        assert!(failed.ends_with(&why), "{failed}");
    }

    /// Another server may share the program, or the last upgrade was ended by force before anybody knew whether the new
    /// version runs.
    #[test]
    fn the_same_program_does_not_take_the_place_of_the_last_one() {
        let folder = Folder::new("same");
        // There has to be one to go back to.
        folder.swap("1").unwrap();
        assert_eq!(folder.has(), "ironcache 1, ironcache.old 1");
        folder.swap("2").unwrap();
        folder.swap("2").unwrap();
        assert_eq!(folder.has(), "ironcache 2, ironcache.old 1");
        rollback(&folder.target()).unwrap();
        assert_eq!(folder.has(), "ironcache 1, ironcache.old 1");
        // This one is as long as the other one.
        folder.swap("3").unwrap();
        folder.swap("4").unwrap();
        assert_eq!(folder.has(), "ironcache 4, ironcache.old 3");
    }

    /// Nobody can run it before somebody has looked at it.
    #[test]
    fn a_copy_that_is_not_used_leaves_nothing_behind() {
        let folder = Folder::new("unused");
        folder.write("candidate", "2");
        // From an upgrade that was ended by force. Everybody could write to it.
        folder.write("ironcache.new", "something else that is longer");
        let left = Permissions::from_mode(0o777);
        std::fs::set_permissions(new_path(&folder.target()), left).unwrap();

        let staged = Staged::new(&folder.0.join("candidate"), &folder.target()).unwrap();
        let mode = || staged.path().metadata().unwrap().permissions().mode() & 0o777;
        assert_eq!(folder.has(), "ironcache 1, ironcache.new 2");
        assert_eq!(mode(), 0o600);
        staged.approve().unwrap();
        assert_eq!(mode(), 0o755);
        drop(staged);
        assert_eq!(folder.has(), "ironcache 1");
    }

    #[test]
    fn if_something_goes_wrong_the_old_program_is_still_there() {
        let folder = Folder::new("wrong");
        let target = folder.target();
        let gone = folder.0.join("gone");
        let refused = Staged::new(&gone, &target).unwrap_err().to_string();
        let what = format!("copying {} to {}.new", gone.display(), target.display());
        assert!(refused.starts_with(&what), "{refused}");
        assert_eq!(folder.has(), "ironcache 1");

        // The old program can't be kept.
        let old = old_path(&target);
        std::fs::create_dir(&old).unwrap();
        let refused = folder.swap("2").unwrap_err().to_string();
        let what = format!("copying {} to {}", target.display(), old.display());
        assert!(refused.starts_with(&what), "{refused}");
        assert_eq!(folder.has(), "ironcache 1");
        let refused = rollback(&target).unwrap_err().to_string();
        assert!(refused.contains("ironcache.restore: "), "{refused}");
        assert_eq!(folder.has(), "ironcache 1");
        std::fs::remove_dir(&old).unwrap();

        // Neither can the new one be put in its place.
        folder.write("candidate", "2");
        let staged = Staged::new(&folder.0.join("candidate"), &target).unwrap();
        std::fs::remove_file(staged.path()).unwrap();
        let refused = staged.put_in_place().unwrap_err().to_string();
        assert!(refused.starts_with("renaming "), "{refused}");
        assert_eq!(folder.has(), "ironcache 1, ironcache.old 1");
    }

    #[test]
    fn a_link_is_no_program() {
        let folder = Folder::new("link");
        let link = folder.0.join("link");
        std::os::unix::fs::symlink(folder.target(), &link).unwrap();
        let refused = refuse_symlink(&link).unwrap_err().to_string();
        assert!(refused.contains("is a symlink"), "{refused}");
        refuse_symlink(&folder.target()).unwrap();
    }
}
