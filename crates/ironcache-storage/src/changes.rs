// SPDX-License-Identifier: MIT OR Apache-2.0
//! Telling the command layer which keys have changed, for `CLIENT TRACKING` (CLIENT_TRACKING.md).
//!
//! The store tells it, and not the commands. Every change passes through a few functions there, whatever
//! has caused it: a command, the end of a key's time, or a lack of memory. So nobody has to keep a list
//! of what changes which keys.
//!
//! The listener belongs to the shard and not to its store: a shard can get another store while clients
//! listen.

use std::cell::Cell;

/// What may have changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Changed<'a> {
    /// This key, in some database, because of a command.
    Key(&'a [u8]),
    /// This key, in some database. The store has removed it of its own accord, or something of it: its time
    /// was up, or its memory was needed.
    Dropped(&'a [u8]),
    /// Every key.
    Everything,
}

/// Hears of all changes. It is called in the middle of a write, so it must not use the store.
pub type Listener = fn(Changed<'_>);

thread_local! {
    static LISTENER: Cell<Option<Listener>> = const { Cell::new(None) };
}

/// Have `listener` hear of what changes on this shard from now on, or nobody.
pub fn listen(listener: Option<Listener>) {
    LISTENER.set(listener);
}

/// For the store: tell the listener, if there is one.
#[inline]
pub fn tell(changed: Changed<'_>) {
    if let Some(listener) = LISTENER.get() {
        listener(changed);
    }
}
