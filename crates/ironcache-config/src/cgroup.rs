// SPDX-License-Identifier: MIT OR Apache-2.0
//! How much memory Linux lets a process have (control groups).
//!
//! A container is such a group, and so is a systemd unit. They are folders in a file system of their own. A group can
//! be in another one, and then what its processes take counts for both.

use std::path::Path;

/// Where the groups are. In a container this can be the group of the container, as if there were no others.
const ALL: &str = "/sys/fs/cgroup";

/// The files that say how many bytes a group can have, as far as there are any.
const LIMITS: [&str; 3] = [
    // Linux ends a process of the group if they need more (`MemoryMax=` in systemd).
    "memory.max",
    // Linux slows them down until they take less (`MemoryHigh=`). A server would just stand still.
    "memory.high",
    // The name of the first one where each resource has groups of its own (version 1).
    "memory.limit_in_bytes",
];

/// From here on it is no limit. Version 1 has a number close to 2^63 for that.
const NO_LIMIT: u64 = 1 << 62;

/// How many bytes this process can have, together with everybody else in its control groups. `None`: there is no limit,
/// or nobody knows, because this is not Linux, for example.
#[must_use]
pub fn memory_limit() -> Option<u64> {
    limit_of("self")
}

/// The same for the process with this number.
#[must_use]
pub fn memory_limit_of(process_id: u32) -> Option<u64> {
    limit_of(&process_id.to_string())
}

fn limit_of(process: &str) -> Option<u64> {
    let groups = std::fs::read_to_string(format!("/proc/{process}/cgroup"));
    lowest_limit(Path::new(ALL), &groups.unwrap_or_default())
}

/// `groups` is what Linux says about a process: a line for each hierarchy. There is one for everything,
/// `0::/system.slice/cache.service`, and on older systems one for each resource, `4:memory:/docker/3f1c`.
fn lowest_limit(all: &Path, groups: &str) -> Option<u64> {
    let group_for = |resource: &str| {
        groups.lines().find_map(|line| {
            let mut parts = line.splitn(3, ':').skip(1);
            let is_for_it = parts.next()?.split(',').any(|other| other == resource);
            parts.next().filter(|_| is_for_it)
        })
    };
    let (root, group) = match group_for("memory") {
        Some(group) => (all.join("memory"), group),
        None => (all.to_owned(), group_for("").unwrap_or_default()),
    };
    // A container may not see the group that it is in, but its own files at the root.
    let group = root.join(group.trim_start_matches('/'));
    let folders = group
        .ancestors()
        .take_while(|folder| folder.starts_with(&root));
    folders.filter_map(limit_in).min()
}

/// The limit of the group with this `folder`.
fn limit_in(folder: &Path) -> Option<u64> {
    let limits = LIMITS.iter().filter_map(|file| {
        // It says "max" if there is none.
        let says = std::fs::read_to_string(folder.join(file)).ok()?;
        let limit = says.trim().parse().ok()?;
        (1..NO_LIMIT).contains(&limit).then_some(limit)
    });
    limits.min()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `groups` can have where there are these files.
    fn limit(files: &[(&str, &str)], groups: &str) -> Option<u64> {
        let all = std::env::temp_dir().join(format!("ic-cgroup-{}", std::process::id()));
        std::fs::create_dir_all(&all).unwrap();
        for (file, says) in files {
            let file = all.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, format!("{says}\n")).unwrap();
        }
        let limit = lowest_limit(&all, groups);
        std::fs::remove_dir_all(&all).unwrap();
        limit
    }

    #[test]
    fn a_unit_has_the_limits_of_all_groups_that_it_is_in() {
        let cache = "0::/system.slice/cache.service\n";
        let unit = "system.slice/cache.service/memory.max";
        let slice = "system.slice/memory.max";
        let other = "system.slice/other.service/memory.max";
        assert_eq!(
            limit(&[(unit, "5000"), (slice, "max"), (other, "9")], cache),
            Some(5000)
        );
        assert_eq!(
            limit(&[(unit, "max"), (slice, "4000"), (other, "9")], cache),
            Some(4000)
        );
        assert_eq!(limit(&[(unit, "5000"), (slice, "6000")], cache), Some(5000));
        assert_eq!(limit(&[(unit, "max"), (slice, "max")], cache), None);
        // There is no other limit for the whole machine than what it has.
        assert_eq!(limit(&[], cache), None);

        let high = "system.slice/cache.service/memory.high";
        assert_eq!(limit(&[(unit, "5000"), (high, "3000")], cache), Some(3000));
        assert_eq!(limit(&[(unit, "5000"), (high, "max")], cache), Some(5000));
    }

    #[test]
    fn a_container_has_the_limit_that_it_sees() {
        // It sees nothing but its own group.
        assert_eq!(limit(&[("memory.max", "7000")], "0::/\n"), Some(7000));
        assert_eq!(limit(&[("memory.max", "max")], "0::/\n"), None);
        // It hears the name of its group, but only its own files are there.
        let docker = "0::/docker/3f1c\n";
        assert_eq!(limit(&[("memory.max", "7000")], docker), Some(7000));
        // The group is not below the one that it sees.
        assert_eq!(
            limit(&[("memory.max", "7000")], "0::/../3f1c\n"),
            Some(7000)
        );
        // Nobody says anything.
        assert_eq!(limit(&[("memory.max", "7000")], ""), Some(7000));
    }

    #[test]
    fn older_systems_have_groups_for_each_resource() {
        let groups = "12:cpu,cpuacct:/cpu\n4:pids,memory:/docker/3f1c\n1:name=systemd:/docker/3f1c\n0::/new\n";
        let ours = "memory/docker/3f1c/memory.limit_in_bytes";
        let root = "memory/memory.limit_in_bytes";
        let none = "9223372036854771712";
        assert_eq!(limit(&[(ours, "8000"), (root, none)], groups), Some(8000));
        assert_eq!(limit(&[(ours, none), (root, none)], groups), None);
        assert_eq!(limit(&[(root, "8000")], groups), Some(8000));
        // These are not about its memory.
        let others = [
            ("new/memory.max", "9"),
            ("cpu/memory.max", "9"),
            ("memory.max", "9"),
        ];
        assert_eq!(limit(&others, groups), None);
    }

    #[test]
    fn what_makes_no_sense_is_no_limit() {
        for says in [
            "",
            "0",
            "-1",
            "a lot",
            "18446744073709551615",
            "4611686018427387904",
        ] {
            assert_eq!(limit(&[("memory.max", says)], "0::/\n"), None, "{says}");
        }
        let highest = NO_LIMIT - 1;
        assert_eq!(
            limit(&[("memory.max", &highest.to_string())], "0::/\n"),
            Some(highest)
        );
        for groups in ["nothing", "0:", "0::", ":::", "0::/a\n0::/b\n", "\n\n"] {
            assert_eq!(
                limit(&[("memory.max", "7000")], groups),
                Some(7000),
                "{groups}"
            );
        }
    }
}
