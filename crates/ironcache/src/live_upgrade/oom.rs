// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which process ends if the memory runs out while two of them have the data.
//!
//! Linux ends the largest one. That would be the old one, which has everything and serves, while the new one is still
//! getting its data. So whichever of the two the server can do without says that it should go first.
//!
//! This is not certain to save the other one. The memory of a process comes back some milliseconds after it was
//! ended, and Linux ends another one if somebody needs memory until then.

use std::io::ErrorKind;
use std::path::Path;

/// Linux adds this number (-1000 to 1000) to the share of the memory that a process has, in thousandths, and ends the
/// process with the largest sum. Everybody may raise their own, and lower it again to what it was at the start.
const FILE: &str = "/proc/self/oom_score_adj";

/// No other process has a larger sum, however large it is.
const FIRST: &str = "1000";

/// From now on this process goes first. Returns the number that it had before, if this is Linux.
pub(super) fn goes_first() -> Option<String> {
    change(Path::new(FILE), FIRST)
}

/// It is needed again, and gets back the number that [`goes_first`] has returned.
pub(super) fn is_needed(before: &str) {
    change(Path::new(FILE), before);
}

/// Returns what was there before.
fn change(file: &Path, number: &str) -> Option<String> {
    let before = std::fs::read_to_string(file)
        .and_then(|before| std::fs::write(file, number).map(|()| before));
    match before {
        Ok(before) => Some(before.trim_end().to_owned()),
        // Other systems have nothing like that.
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => {
            tracing::warn!(
                error = %e,
                number,
                "ironcache: live upgrade: cannot say which process the system should end if the memory runs out"
            );
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_log::log_of;

    #[test]
    fn the_number_is_kept_to_give_it_back() {
        let file = std::env::temp_dir().join(format!("ic-oom-{}", std::process::id()));
        std::fs::write(&file, "-200\n").unwrap();
        assert_eq!(change(&file, FIRST).as_deref(), Some("-200"));
        assert_eq!(change(&file, "-200").as_deref(), Some(FIRST));
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "-200");
        std::fs::remove_file(&file).unwrap();

        // It is no problem if there is no such file, and it must not be made.
        let (before, log) = log_of(|| change(&file, FIRST));
        assert_eq!((before, log.as_str()), (None, ""));
        assert!(!file.exists());
        std::fs::create_dir(&file).unwrap();
        let (before, log) = log_of(|| change(&file, FIRST));
        assert_eq!(before, None);
        assert!(log.contains("cannot say which process"), "{log}");
        std::fs::remove_dir(&file).unwrap();
    }
}
