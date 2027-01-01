// SPDX-License-Identifier: MIT OR Apache-2.0
//! Neither a save nor a start needs memory for a copy of the data, however it is spread over the keys. The
//! allocator is the judge: it counts what the process has allocated.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use ironcache_persist::{
    check_snapshot, load_shard, save_frozen_delta, save_frozen_shard, write_manifest_v2,
};
use ironcache_storage::{EncodingThresholds, NewValueOwned, UnixMillis};
use ironcache_store::{BeginsWith, KvObj, ShardStore};

const MIB: usize = 1024 * 1024;
const NOW: UnixMillis = UnixMillis(0);

/// How many bytes are allocated now.
static ALLOCATED: AtomicUsize = AtomicUsize::new(0);
/// The highest number since [`needs`] has begun.
static MOST: AtomicUsize = AtomicUsize::new(0);

struct Counting;

#[global_allocator]
static GLOBAL: Counting = Counting;

// SAFETY: every call goes to the allocator of the system as it is.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let before = ALLOCATED.fetch_add(layout.size(), Ordering::Relaxed);
        MOST.fetch_max(before + layout.size(), Ordering::Relaxed);
        // SAFETY: the caller has to keep the rules of this function, and they are the same there.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        ALLOCATED.fetch_sub(layout.size(), Ordering::Relaxed);
        // SAFETY: as above.
        unsafe { System.dealloc(ptr, layout) }
    }
}

/// How much memory `work` needs at its peak, and how much of it is still in use afterwards.
fn needs<T>(work: impl FnOnce() -> T) -> (T, usize, usize) {
    let before = ALLOCATED.load(Ordering::Relaxed);
    MOST.store(before, Ordering::Relaxed);
    let result = work();
    let most = MOST.load(Ordering::Relaxed) - before;
    let after = ALLOCATED.load(Ordering::Relaxed);
    (result, most, after.saturating_sub(before))
}

/// All of it is one test, for only one thing at a time can be measured.
#[test]
fn a_save_and_a_start_need_no_copy_of_the_data() {
    let dir = std::env::temp_dir().join(format!("icpersist-memory-{}", std::process::id()));
    std::fs::remove_dir_all(&dir).ok();
    std::fs::create_dir_all(&dir).unwrap();
    // 24 MB each.
    let words = || (0..24_000).map(|i| format!("{i:01000}").into_bytes());
    let limits = &EncodingThresholds::defaults();
    let one = |value| vec![KvObj::from_new_owned(b"key", value, None, limits)];
    let kinds: [(&str, Vec<KvObj>); 5] = [
        (
            "strings",
            words()
                .map(|w| KvObj::from_bytes(&w[990..], &w, None))
                .collect(),
        ),
        ("a list", one(NewValueOwned::list(words().collect()))),
        ("a set", one(NewValueOwned::set(words().collect()))),
        (
            "a sorted set",
            one(NewValueOwned::zset(
                words().zip((0..).map(f64::from)).collect(),
            )),
        ),
        (
            "a hash",
            one(NewValueOwned::hash(
                words().map(|w| (w[990..].to_vec(), w)).collect(),
            )),
        ),
    ];
    for (kind, objects) in kinds {
        let mut store: ShardStore = ShardStore::new(1);
        let id = store.follow(BeginsWith::Everything);
        for object in objects {
            store.insert_object(0, object);
        }
        let changed = store.take_news(id).unwrap().changed;

        let frozen = store.freeze();
        let (delta, most, _) = needs(|| save_frozen_delta(&frozen, &changed, 0, (1, 1), &dir, NOW));
        assert!(most < MIB, "{kind}: a delta needs {most} bytes");
        let (full, most, _) = needs(|| save_frozen_shard(frozen, 0, 1, &dir, NOW));
        assert!(most < MIB, "{kind}: a full save needs {most} bytes");
        store.settle();
        write_manifest_v2(&dir, 1, 0, vec![full.unwrap()], vec![delta.unwrap()]).unwrap();
        let keys = store.len() as u64;
        drop(store);

        let (snapshot, most, _) = needs(|| check_snapshot(&dir, 1, |_| 0));
        assert_eq!(
            (snapshot.usable, snapshot.problems.as_slice()),
            (2 * keys, &[][..])
        );
        assert!(most < 2 * MIB, "{kind}: the check needs {most} bytes");
        // That goes for the delta, too. It has all keys again, with values as large as before.
        for is_damaged in [false, true] {
            if is_damaged {
                // This comes out at its end. So everything that is there by then has to go, and the start begins again.
                let delta = dir.join("dump-shard-0-1-delta-1.icsd");
                let mut bytes = std::fs::read(&delta).unwrap();
                *bytes.last_mut().unwrap() ^= 1;
                std::fs::write(&delta, bytes).unwrap();
            }
            let mut store: ShardStore = ShardStore::new(1);
            let (loaded, most, data) =
                needs(|| load_shard(&mut store, &dir, &snapshot, 0, NOW, |_| 0));
            let problems = usize::from(is_damaged);
            assert_eq!((loaded.keys, loaded.problems.len()), (keys, problems));
            assert!(data > 22 * MIB, "{kind}: {data} bytes are loaded");
            let extra = most - data;
            assert!(
                extra < 4 * MIB,
                "{kind}: loading {data} bytes needs {extra} more, damaged: {is_damaged}"
            );
        }
    }
    std::fs::remove_dir_all(&dir).ok();
}
