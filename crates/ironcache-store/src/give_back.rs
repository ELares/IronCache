// SPDX-License-Identifier: MIT OR Apache-2.0
//! Giving memory back to the system while a shard frees very much.
//!
//! The allocator keeps what is freed for a few seconds, because the next value may need it. Then it joins free blocks that
//! are next to each other, and gives them back. That is right for a shard that frees about as much as it allocates. But when
//! one frees hundreds of megabytes within moments, both take many milliseconds. The allocator does a part of it in the
//! shard's own thread, and the rest in a thread of its own, which has the lock of the shard's arena meanwhile. The shard
//! waits for that lock as soon as it needs another block.
//!
//! If somebody asks for this again and again meanwhile ([`give_back`]), there is never much to join or to give back. One
//! thread does it for all shards. It needs the same lock, but never for long. If the shard did it itself, its clients would
//! wait.

use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, OnceLock};
use std::thread;
use tikv_jemalloc_ctl::raw;

/// An arena of the allocator. That is where a thread gets its memory from, and where it goes when it is freed.
struct Arena {
    /// The allocator's name for giving back all that is free in it.
    purge: [usize; 3],
    /// Somebody has asked for that, and it has not begun yet.
    is_asked: AtomicBool,
}

impl Arena {
    fn of_this_thread() -> Option<Self> {
        // SAFETY: this is an `unsigned int` in the allocator.
        let number: u32 = unsafe { raw::read(b"thread.arena\0") }.ok()?;
        let mut purge = [0; 3];
        raw::name_to_mib(b"arena.0.purge\0", &mut purge).ok()?;
        purge[1] = number as usize;
        let is_asked = AtomicBool::new(false);
        Some(Arena { purge, is_asked })
    }

    fn give_back(&self) {
        // What is freed after this may have to wait for the next time.
        self.is_asked.store(false, Ordering::Relaxed);
        let (name, nothing) = (&self.purge, ptr::null_mut());
        // SAFETY: the allocator has made this name. What it stands for takes no value and returns none.
        unsafe {
            let (at, len) = (name.as_ptr(), name.len());
            tikv_jemalloc_sys::mallctlbymib(at, len, nothing, ptr::null_mut(), nothing, 0);
        }
    }
}

/// The way to the thread that does it. It is there from the first time on that somebody asks.
fn helper() -> Option<&'static Sender<Arc<Arena>>> {
    static HELPER: OnceLock<Option<Sender<Arc<Arena>>>> = OnceLock::new();
    let start = || {
        let (to_helper, asked) = mpsc::channel::<Arc<Arena>>();
        let work = move || {
            for arena in asked {
                arena.give_back();
            }
        };
        let thread = thread::Builder::new().name("ironcache-memory".into());
        // If there can't be one, the allocator still does all of this by itself.
        thread.spawn(work).ok().map(|_| to_helper)
    };
    HELPER.get_or_init(start).as_ref()
}

/// Ask for what this thread has freed to be given back to the system. This returns at once, and another thread does it.
pub fn give_back() {
    thread_local! {
        static ARENA: Option<Arc<Arena>> = Arena::of_this_thread().map(Arc::new);
    }
    ARENA.with(|arena| {
        let Some(arena) = arena else { return };
        if arena.is_asked.swap(true, Ordering::Relaxed) {
            return;
        }
        if let Some(helper) = helper() {
            // It never ends.
            let _ = helper.send(Arc::clone(arena));
        }
    });
}
