// SPDX-License-Identifier: MIT OR Apache-2.0
//! How much memory Linux lets a process have, and what is left of it (control groups).
//!
//! A container is such a group, and so is a systemd unit. They are folders in a file system of their own. A group can
//! be in another one, and then what its processes take counts for both.

use std::path::{Path, PathBuf};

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

/// The files that say how many bytes a group has, in both versions.
const TAKEN: [&str; 2] = ["memory.current", "memory.usage_in_bytes"];

/// What programs can have, and what is left of it, in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Room {
    /// This is all that there is for them.
    pub limit: u64,
    /// They can still get this much.
    pub left: u64,
}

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

/// What is left for this process and everybody else in its control groups: that of the group which has the least.
/// `None`: there is no limit, or nobody knows.
#[must_use]
pub fn memory_left() -> Option<Room> {
    least_room(Path::new(ALL), &groups_of("self"))
}

fn limit_of(process: &str) -> Option<u64> {
    lowest_limit(Path::new(ALL), &groups_of(process))
}

/// What Linux says about the groups of a process.
fn groups_of(process: &str) -> String {
    std::fs::read_to_string(format!("/proc/{process}/cgroup")).unwrap_or_default()
}

fn lowest_limit(all: &Path, groups: &str) -> Option<u64> {
    let folders = folders(all, groups);
    folders.iter().filter_map(|folder| limit_in(folder)).min()
}

fn least_room(all: &Path, groups: &str) -> Option<Room> {
    let folders = folders(all, groups);
    let rooms = folders.iter().filter_map(|folder| room_in(folder));
    rooms.min_by_key(|room| room.left)
}

/// The folders of the group that has the memory of a process, and of all groups that this one is in.
///
/// `groups` has a line for each hierarchy. There is one for everything, `0::/system.slice/cache.service`, and on older
/// systems one for each resource, `4:memory:/docker/3f1c`.
fn folders(all: &Path, groups: &str) -> Vec<PathBuf> {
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
    let folders = group.ancestors();
    folders
        .take_while(|folder| folder.starts_with(&root))
        .map(Path::to_owned)
        .collect()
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

/// What is left in the group with this `folder`, if it has a limit.
fn room_in(folder: &Path) -> Option<Room> {
    let limit = limit_in(folder)?;
    let read = |file: &str| std::fs::read_to_string(folder.join(file)).ok();
    let taken: u64 = TAKEN.into_iter().find_map(read)?.trim().parse().ok()?;
    let files = read("memory.stat").map_or(0, |stat| of_files(&stat));
    let left = limit.saturating_sub(taken.saturating_sub(files));
    Some(Room { limit, left })
}

/// How much of what a group has is only there because somebody has read it from a file, or has written it to one. Linux
/// gives that to whoever needs memory.
fn of_files(stat: &str) -> u64 {
    let figure = |name: &str| {
        let mut lines = stat.lines();
        lines.find_map(|line| line.strip_prefix(name)?.trim().parse::<u64>().ok())
    };
    // In version 1 a name without "total" is only about the group itself, and not about those that are in it.
    let of = |name: &str| figure(&format!("total_{name} ")).or_else(|| figure(&format!("{name} ")));
    let [active, inactive] = ["active_file", "inactive_file"].map(|name| of(name).unwrap_or(0));
    active.saturating_add(inactive)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `find` says where there are these files.
    fn with_files<T>(files: &[(&str, &str)], find: impl FnOnce(&Path) -> T) -> T {
        let all = std::env::temp_dir().join(format!("ic-cgroup-{}", std::process::id()));
        std::fs::create_dir_all(&all).unwrap();
        for (file, says) in files {
            let file = all.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, format!("{says}\n")).unwrap();
        }
        let found = find(&all);
        std::fs::remove_dir_all(&all).unwrap();
        found
    }

    /// What `groups` can have where there are these files.
    fn limit(files: &[(&str, &str)], groups: &str) -> Option<u64> {
        with_files(files, |all| lowest_limit(all, groups))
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
    fn what_was_read_from_files_is_there_for_everybody() {
        let left = |files: &[(&str, &str)], groups: &str| {
            let room = with_files(files, |all| least_room(all, groups));
            room.map(|Room { limit, left }| (limit, left))
        };
        let cache = "0::/system.slice/cache.service\n";
        let limit = ("system.slice/cache.service/memory.max", "5000");
        let taken = ("system.slice/cache.service/memory.current", "4500");
        let stat = "anon 1000\nfile 3400\nshmem 400\ninactive_anon 700\nactive_anon 700\n\
                    inactive_file 2000\nactive_file 1000\nworkingset_refault_file 9";
        let stat = ("system.slice/cache.service/memory.stat", stat);
        assert_eq!(left(&[limit, taken, stat], cache), Some((5000, 3500)));
        assert_eq!(left(&[limit, taken], cache), Some((5000, 500)));
        assert_eq!(left(&[limit], cache), None, "nobody knows");
        assert_eq!(left(&[taken, stat], cache), None, "there is no limit");
        // What others take in the same slice counts.
        let slice = [
            ("system.slice/memory.max", "9000"),
            ("system.slice/memory.current", "8800"),
        ];
        let both = [&[limit, taken, stat][..], &slice].concat();
        assert_eq!(left(&both, cache), Some((9000, 200)));
        // There can be more than the limit after somebody has lowered it.
        let lowered = ("system.slice/cache.service/memory.max", "4000");
        assert_eq!(left(&[lowered, taken], cache), Some((4000, 0)));

        let older = [
            ("memory/docker/memory.limit_in_bytes", "8000"),
            ("memory/docker/memory.usage_in_bytes", "7000"),
            (
                "memory/docker/memory.stat",
                "inactive_file 1\nactive_file 2\ntotal_inactive_file 300\ntotal_active_file 40",
            ),
        ];
        assert_eq!(left(&older, "4:memory:/docker\n"), Some((8000, 1340)));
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
