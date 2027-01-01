// SPDX-License-Identifier: MIT OR Apache-2.0
//! What was freed goes back to the system as soon as somebody asks for it.

#![cfg(not(target_env = "msvc"))]

use ironcache_store::give_back;
use std::thread;
use std::time::Duration;
use tikv_jemalloc_ctl::{epoch, raw};

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

const MB: usize = 1 << 20;

/// How many bytes are free in the arena of this thread, and could go back to the system.
fn free() -> usize {
    epoch::advance().unwrap();
    // SAFETY: the types are those that the allocator has for these names.
    unsafe {
        let arena: u32 = raw::read(b"thread.arena\0").unwrap();
        let pages: usize = raw::read(format!("stats.arenas.{arena}.pdirty\0").as_bytes()).unwrap();
        let page: usize = raw::read(b"arenas.page\0").unwrap();
        pages * page
    }
}

fn blocks(count: usize, size: usize) -> Vec<Vec<u8>> {
    (0..count).map(|_| vec![1; size]).collect()
}

fn until(is_so: impl Fn() -> bool) {
    for _ in 0..500 {
        if is_so() {
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    panic!("{} MB are still free", free() / MB);
}

#[test]
fn what_is_free_goes_back_to_the_system() {
    // The same thread does it for all, again and again.
    thread::scope(|threads| {
        for _ in 0..3 {
            threads.spawn(|| {
                drop(blocks(50_000, 1_000));
                // The allocator itself would keep it for ten seconds.
                assert!(free() > 30 * MB, "{} MB", free() / MB);
                for _ in 0..3 {
                    give_back();
                    until(|| free() < 5 * MB);
                    drop(blocks(50_000, 1_000));
                }
            });
        }
    });
}

/// That takes some milliseconds, and what somebody frees and asks for meanwhile has to go back as well.
#[test]
fn nothing_is_forgotten_that_is_freed_while_the_rest_goes_back() {
    for _ in 0..10 {
        let (first, second) = (blocks(100_000, 1_000), blocks(1_000, 16_000));
        drop(first);
        give_back();
        drop(second);
        give_back();
        until(|| free() < 5 * MB);
    }
}
