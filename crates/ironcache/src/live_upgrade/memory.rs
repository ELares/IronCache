// SPDX-License-Identifier: MIT OR Apache-2.0
//! Is there enough memory for two processes with the same data?
//!
//! The old process looks before it starts the new one, and goes on looking until that one has taken over. If there is
//! too little left it calls the upgrade off. Otherwise Linux would end one of the two, and that can be the old one
//! ([`super::oom`]).

use std::fs::read_to_string;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use ironcache_config::cgroup::{self, Room};

const MB: u64 = 1 << 20;

/// Where Linux says how much memory the machine has. A systemd unit can hide it (`ProcSubset=pid`).
const MACHINE: &str = "/proc/meminfo";

/// Here it says the same for each part of a machine, and nobody hides that.
const PARTS: &str = "/sys/devices/system/node";

/// What programs can still get. That is up to the machine, and up to the container or the systemd unit. `None`: nobody
/// knows.
fn look(shards: usize) -> Option<Room> {
    let machine = of_machine(Path::new(MACHINE), Path::new(PARTS));
    smaller([cgroup::memory_left(), machine], shards)
}

/// The one of them that leaves less for an upgrade.
fn smaller(rooms: [Option<Room>; 2], shards: usize) -> Option<Room> {
    let known = rooms.into_iter().flatten();
    known.min_by_key(|room| usable(*room, shards))
}

/// How much of it has to stay. The server goes on meanwhile and needs some memory for that, and so does the system.
/// And whoever looks only knows how it was a moment ago.
fn reserve(room: Room, shards: usize) -> u64 {
    let share = (room.limit / 50).min(1024 * MB);
    // A shard of the new process reads a quarter of a MB at a time.
    share.max((32 + shards as u64) * MB)
}

/// How much of it an upgrade may use.
fn usable(room: Room, shards: usize) -> u64 {
    room.left.saturating_sub(reserve(room, shards))
}

/// What is left on a machine with these files.
fn of_machine(machine: &Path, parts: &Path) -> Option<Room> {
    if let Ok(says) = read_to_string(machine) {
        let limit = kilobytes(&says, "MemTotal:")?;
        let left = kilobytes(&says, "MemAvailable:")?;
        return Some(Room { limit, left });
    }
    let mut all = Room { limit: 0, left: 0 };
    for part in parts.read_dir().ok()? {
        let Ok(says) = read_to_string(part.ok()?.path().join("meminfo")) else {
            continue;
        };
        all.limit += kilobytes(&says, "MemTotal:")?;
        // This is what Linux would count as available, too.
        let names = [
            "MemFree:",
            "Active(file):",
            "Inactive(file):",
            "SReclaimable:",
        ];
        let free = names.map(|name| kilobytes(&says, name).unwrap_or(0));
        all.left += free.iter().sum::<u64>();
    }
    (all.limit > 0).then_some(all)
}

/// The figure with this `name` in one of the files, in bytes. A line is `MemFree:  1234 kB`, or `Node 0 MemFree:  1234 kB`.
fn kilobytes(says: &str, name: &str) -> Option<u64> {
    let mut lines = says.lines();
    let figure = lines.find_map(|line| {
        let mut words = line.split_whitespace().skip_while(|word| *word != name);
        words.nth(1)
    });
    figure?.parse::<u64>().ok()?.checked_mul(1024)
}

/// Why there cannot be a second process with the same data. This one has `used` bytes.
pub(super) fn obstacle(used: u64, shards: usize) -> Option<String> {
    is_too_little(used, shards, look(shards)?)
}

fn is_too_little(used: u64, shards: usize, room: Room) -> Option<String> {
    let usable = usable(room, shards);
    // The new process has buffers, and memory gets lost in between. This one has a list of what changes, and copies
    // the few tables that change while they are on their way.
    let needed = used + used / 4 + 32 * MB;
    (needed > usable).then(|| {
        format!(
            "not enough memory: the new process needs about {} MB, and it can have {} MB",
            needed / MB,
            usable / MB
        )
    })
}

/// Watches the memory as long as there are two processes. All threads of the old one that have to do with the upgrade
/// have this in common.
pub(super) struct Watch {
    look: Box<dyn Fn() -> Option<Room> + Send + Sync>,
    shards: usize,
    /// How many bytes have gone to the new process, or have come from it.
    moved: AtomicU64,
    /// And how many are on their way to it.
    under_way: AtomicU64,
    /// Both together can be this many before somebody has to look again.
    allowed: AtomicU64,
}

impl Watch {
    /// For a server with so many `shards`.
    pub(super) fn new(shards: usize) -> Self {
        Self::with(shards, move || look(shards))
    }

    /// The same, but this says how much is left.
    pub(super) fn with(
        shards: usize,
        look: impl Fn() -> Option<Room> + Send + Sync + 'static,
    ) -> Self {
        Watch {
            look: Box::new(look),
            shards,
            moved: AtomicU64::new(0),
            under_way: AtomicU64::new(0),
            allowed: AtomicU64::new(0),
        }
    }

    /// How many bytes have gone to the new process, or have come from it.
    pub(super) fn moved(&self) -> u64 {
        self.moved.load(Ordering::Relaxed)
    }

    /// So many bytes more have come from the new process.
    pub(super) fn has_come(&self, bytes: usize) {
        self.moved.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    /// Let `write` send so many bytes to the new process, and say how many of them it has sent. That can be very fast,
    /// so it is not enough to look now and then how much memory is left.
    ///
    /// # Errors
    ///
    /// There is not enough memory for them (`OutOfMemory`), or they cannot be sent.
    pub(super) fn send(
        &self,
        bytes: usize,
        write: impl FnOnce() -> io::Result<usize>,
    ) -> io::Result<usize> {
        let asked = bytes as u64;
        // Other threads do the same, and nobody sees yet what those need.
        let under_way = self.under_way.fetch_add(asked, Ordering::Relaxed) + asked;
        let is_possible = if self.moved() + under_way > self.allowed.load(Ordering::Relaxed) {
            self.is_enough_for(under_way)
        } else {
            Ok(())
        };
        let sent = match is_possible {
            Ok(()) => write(),
            Err(why) => Err(io::Error::new(io::ErrorKind::OutOfMemory, why)),
        };
        if let Ok(count) = sent {
            self.moved.fetch_add(count as u64, Ordering::Relaxed);
        }
        self.under_way.fetch_sub(asked, Ordering::Relaxed);
        sent
    }

    /// Whether there is enough memory to go on.
    ///
    /// # Errors
    ///
    /// Why there is not.
    pub(super) fn is_enough(&self) -> Result<(), String> {
        self.is_enough_for(0)
    }

    /// The same, if so many bytes are on their way.
    fn is_enough_for(&self, under_way: u64) -> Result<(), String> {
        let Some(room) = (self.look)() else {
            self.allowed.store(u64::MAX, Ordering::Relaxed);
            return Ok(());
        };
        // The new process has a long value twice for a moment: as it has come, and in its place.
        let needed = reserve(room, self.shards) + under_way * 2;
        let Some(more) = room.left.checked_sub(needed) else {
            return Err(format!(
                "not enough memory for two processes: {} of {} MB are left, and {} are needed",
                room.left / MB,
                room.limit / MB,
                needed.div_ceil(MB)
            ));
        };
        // Small keys take several times as much memory as what is sent for them.
        let allowed = self.moved() + under_way + more / 8;
        self.allowed.store(allowed, Ordering::Relaxed);
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use std::sync::Arc;

    /// Nobody knows how much there is.
    pub fn unlimited() -> Arc<Watch> {
        Arc::new(Watch::with(1, || None))
    }

    /// There is so much for one shard, and this many MB of it are left.
    pub fn with_left(limit_mb: u64, left_mb: &Arc<AtomicU64>) -> Arc<Watch> {
        let left_mb = Arc::clone(left_mb);
        let look = move || {
            let left = left_mb.load(Ordering::Relaxed) * MB;
            let limit = limit_mb * MB;
            Some(Room { limit, left })
        };
        Arc::new(Watch::with(1, look))
    }

    #[test]
    fn it_knows_what_a_machine_has_left() {
        let dir = std::env::temp_dir().join(format!("ic-memory-{}", std::process::id()));
        std::fs::remove_dir_all(&dir).ok();
        let write = |file: &str, says: &str| {
            let file = dir.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, says).unwrap();
        };
        let kilobytes = || {
            let room = of_machine(&dir.join("meminfo"), &dir.join("node"));
            room.map(|room| (room.limit / 1024, room.left / 1024))
        };
        assert_eq!(kilobytes(), None);
        write("node/possible", "0-1\n");
        assert_eq!(kilobytes(), None, "there is no part that says anything");
        write(
            "node/node0/meminfo",
            "Node 0 MemTotal:       1000 kB\nNode 0 MemFree:         100 kB\n\
             Node 0 MemUsed:         900 kB\nNode 0 Active:          500 kB\n\
             Node 0 Active(anon):    480 kB\nNode 0 Active(file):     20 kB\n\
             Node 0 Inactive(file):   30 kB\nNode 0 SReclaimable:      4 kB\n",
        );
        write(
            "node/node1/meminfo",
            "Node 1 MemTotal: 500 kB\nNode 1 MemFree: 7 kB\n",
        );
        assert_eq!(kilobytes(), Some((1500, 161)));
        // This one knows better.
        write(
            "meminfo",
            "MemTotal:        2000 kB\nMemFree:          300 kB\nMemAvailable:     700 kB\n",
        );
        assert_eq!(kilobytes(), Some((2000, 700)));
        write("meminfo", "MemTotal: 2000 kB\nMemFree: 300 kB\n");
        assert_eq!(kilobytes(), None, "Linux before 3.14 does not say it");
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(look(1).is_some(), cfg!(target_os = "linux"));
    }

    /// Linux can say it in two ways, and a systemd unit can only hide one of them.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_machine_says_the_same_in_both_ways() {
        let (machine, parts) = (Path::new(MACHINE), Path::new(PARTS));
        let known = of_machine(machine, parts).unwrap();
        if !parts.join("node0").exists() {
            // Not every Linux has that.
            return;
        }
        let found = of_machine(Path::new("/missing"), parts).unwrap();
        let share = |bytes: u64| bytes as f64 / known.limit as f64;
        let limit = share(known.limit.abs_diff(found.limit));
        let left = share(known.left.abs_diff(found.left));
        assert!(limit < 0.02 && left < 0.05, "{known:?}, and {found:?}");
    }

    #[test]
    fn who_has_less_to_give_counts() {
        let room = |limit, left| {
            let (limit, left) = (limit * MB, left * MB);
            Some(Room { limit, left })
        };
        assert_eq!(smaller([None, None], 1), None);
        let group = room(1_000, 500);
        assert_eq!(smaller([group, None], 1), group);
        for (left, is_less) in [(400, true), (1_480, true), (1_500, false)] {
            // 1 GB of this machine has to stay, but only 33 MB of the group.
            let machine = room(100_000, left);
            let less = if is_less { machine } else { group };
            assert_eq!(smaller([group, machine], 1), less, "{left} MB");
        }
    }

    #[test]
    fn there_has_to_be_room_for_the_data_twice() {
        // With 100 MB of data it needs 100 + 25 + 32 MB.
        let why = |left: u64, limit: u64| {
            let (limit, left) = (limit * MB, left * MB);
            is_too_little(100 * MB, 4, Room { limit, left })
        };
        // 32 MB and one for each shard have to stay.
        assert_eq!(why(157 + 36, 1_000), None);
        assert_eq!(
            why(156 + 36, 1_000).unwrap(),
            "not enough memory: the new process needs about 157 MB, and it can have 156 MB"
        );
        // Or 2 % of all that there is.
        assert_eq!(why(157 + 200, 10_000), None);
        assert!(why(156 + 200, 10_000).is_some());
        // Or 1 GB.
        assert_eq!(why(157 + 1024, 1_000_000), None);
        assert!(why(156 + 1024, 1_000_000).is_some());
        assert!(why(35, 1_000).unwrap().ends_with("it can have 0 MB"));
    }

    #[test]
    fn it_looks_often_enough_and_not_more() {
        const PIECE: u64 = 64 * 1024;
        let limit = 2_000 * MB;
        // So many bytes the new process takes for each one that it gets.
        for cost in [1, 4] {
            let [taken, looks] = [0, 1].map(|_| Arc::new(AtomicU64::new(0)));
            let watch = {
                let (taken, looks) = (Arc::clone(&taken), Arc::clone(&looks));
                Watch::with(4, move || {
                    looks.fetch_add(1, Ordering::Relaxed);
                    let left = limit - taken.load(Ordering::Relaxed);
                    Some(Room { limit, left })
                })
            };
            let send = || {
                watch.send(PIECE as usize, || {
                    taken.fetch_add(cost * PIECE, Ordering::Relaxed);
                    Ok(PIECE as usize)
                })
            };
            while send().is_ok() {}
            let taken = taken.load(Ordering::Relaxed);
            assert_eq!(watch.moved(), taken / cost);
            let left = (limit - taken) as f64 / MB as f64;
            assert!(
                (39.0..41.0).contains(&left),
                "{left} MB, and 40 have to stay"
            );
            let looks = looks.load(Ordering::Relaxed);
            assert!(looks < 100, "{looks} times");
        }
    }

    #[test]
    fn a_long_value_needs_room_twice() {
        let value = 100 * MB as usize;
        let left = Arc::new(AtomicU64::new(233));
        let watch = with_left(1_000, &left);
        let send = |bytes| {
            let sent = watch.send(bytes, || Ok(bytes));
            sent.map_err(|e| (e.kind(), e.to_string()))
        };
        assert_eq!(send(value), Ok(value));
        let no_room = |left, needed| {
            format!(
                "not enough memory for two processes: {left} of 1000 MB are left, and {needed} are needed"
            )
        };
        let too_much = (io::ErrorKind::OutOfMemory, no_room(233, 234));
        assert_eq!(send(value + 1), Err(too_much));
        assert_eq!(watch.moved(), value as u64);
        assert_eq!(watch.is_enough(), Ok(()));

        // Somebody else has taken it.
        left.store(33, Ordering::Relaxed);
        assert_eq!(watch.is_enough(), Ok(()));
        left.store(32, Ordering::Relaxed);
        assert_eq!(watch.is_enough(), Err(no_room(32, 33)));
        assert!(send(1).is_err());
    }

    /// One thread for each shard sends something, and all of that is in the new process at the same time.
    #[test]
    fn long_values_on_their_way_at_the_same_time_need_room_for_all_of_them() {
        let value = 100 * MB as usize;
        for (left, is_possible) in [(633, true), (632, false)] {
            let watch = with_left(1_000, &Arc::new(AtomicU64::new(left)));
            let begin = |others: &mut dyn FnMut()| {
                watch.send(value, || {
                    others();
                    Ok(value)
                })
            };
            let mut third = None;
            let mut second = || {
                let mut last = || third = Some(begin(&mut || ()).is_ok());
                begin(&mut last).unwrap();
            };
            begin(&mut second).unwrap();
            assert_eq!(third, Some(is_possible), "{left} MB");
            // They are through.
            assert_eq!(watch.under_way.load(Ordering::Relaxed), 0);
            assert!(begin(&mut || ()).is_ok());
        }
    }

    #[test]
    fn a_value_that_did_not_go_is_not_on_its_way() {
        let watch = unlimited();
        let broken = || io::Error::from(io::ErrorKind::BrokenPipe);
        assert!(watch.send(100, || Err(broken())).is_err());
        assert_eq!(watch.send(100, || Ok(60)).unwrap(), 60);
        watch.has_come(1);
        assert_eq!(watch.moved(), 61);
        assert_eq!(watch.under_way.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn what_nobody_knows_is_no_obstacle() {
        let watch = unlimited();
        for _ in 0..3 {
            assert_eq!(watch.is_enough(), Ok(()));
            assert_eq!(watch.send(1 << 40, || Ok(1 << 40)).unwrap(), 1 << 40);
        }
    }
}
