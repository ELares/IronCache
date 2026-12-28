// SPDX-License-Identifier: MIT OR Apache-2.0
//! A `data_dir` belongs to one server at a time. Of two servers with the same one, each would replace the snapshots of
//! the other, and at its next start it would load the data of whoever has saved last.

use std::path::Path;

use anyhow::bail;
use ironcache_config::Config;
use ironcache_runtime::folder_lock::FolderLock;

use crate::live_upgrade;

/// Keep other servers away from the `data_dir`, if there is one, as long as the result exists. This has to be done
/// before anything in it is read.
///
/// If that is not possible in this folder, the server starts all the same, and says so.
///
/// # Errors
///
/// Another process has it.
pub(crate) fn lock(config: &Config) -> anyhow::Result<Option<FolderLock>> {
    // The old process of a live upgrade has it, too, until it ends.
    let lent = live_upgrade::is_new_process(config).then(live_upgrade::start::lent_data_dir);
    let Some(path) = config.data_dir.as_deref() else {
        return Ok(None);
    };
    if let Some(lock) = lent.flatten().filter(|lock| lock.is_of(path)) {
        return Ok(Some(lock));
    }
    let data_dir = path.display();
    if let Err(why) = std::fs::create_dir_all(path) {
        // Otherwise the first save would be the first to notice.
        tracing::error!(%data_dir, %why, "ironcache: the data_dir cannot be created, so nothing will be saved");
        return Ok(None);
    }
    let lock = match FolderLock::take(path) {
        Ok(Some(lock)) => Some(lock),
        Ok(None) => {
            bail!(
                "another process uses the data_dir '{data_dir}': every server needs one of its own"
            )
        }
        Err(why) => {
            tracing::warn!(
                %data_dir,
                %why,
                "ironcache: the data_dir cannot be locked, so nobody will notice if another server uses it, too"
            );
            None
        }
    };
    if let Err(why) = make_a_file(path) {
        tracing::error!(%data_dir, %why, "ironcache: the data_dir cannot be written to, so nothing will be saved");
    }
    Ok(lock)
}

/// Can files be made in this folder? A volume of Docker may belong to another user, and a disk may be read-only.
fn make_a_file(folder: &Path) -> std::io::Result<()> {
    let file = folder.join("ironcache-may-write");
    std::fs::File::create(&file)?;
    std::fs::remove_file(file)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_log::log_of;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    #[test]
    fn a_data_dir_belongs_to_one_server() {
        let dir = std::env::temp_dir().join(format!("ic-data-dir-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let server = |data_dir: Option<PathBuf>| {
            lock(&Config {
                data_dir,
                ..Config::default()
            })
        };
        let data = dir.join("new").join("data");
        let first = server(Some(data.clone())).unwrap().unwrap();
        assert!(first.is_of(&data));
        let error = server(Some(data.clone())).unwrap_err().to_string();
        assert!(error.contains("another process uses"), "{error}");
        assert!(error.contains(&data.display().to_string()), "{error}");
        assert!(server(Some(dir.join("other"))).unwrap().is_some());
        assert!(server(None).unwrap().is_none());
        drop(first);
        assert!(server(Some(data)).unwrap().is_some());

        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Not being able to save is no reason not to serve, but one to say so before the first save.
    #[test]
    fn a_server_says_at_the_start_that_it_will_not_be_able_to_save() {
        let dir = std::env::temp_dir().join(format!("ic-no-data-dir-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        std::fs::create_dir(&dir).unwrap();
        let start = |data_dir: PathBuf| {
            let config = Config {
                data_dir: Some(data_dir),
                ..Config::default()
            };
            log_of(|| lock(&config).unwrap())
        };
        let file = dir.join("file");
        std::fs::write(&file, "").unwrap();
        let (lock, said) = start(file.join("data"));
        assert!(lock.is_none());
        assert!(said.contains("cannot be created"), "{said}");

        let (lock, said) = start(dir.clone());
        assert!(lock.is_some_and(|lock| lock.is_of(&dir)));
        assert_eq!(said, "");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1, "only the file");

        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let (lock, said) = start(dir.clone());
        assert!(lock.is_some_and(|lock| lock.is_of(&dir)));
        let error = "the data_dir cannot be written to, so nothing will be saved";
        assert!(said.contains(error) && said.contains("ERROR"), "{said}");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
