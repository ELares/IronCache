// SPDX-License-Identifier: MIT OR Apache-2.0
//! Telling the serve layer that there is something to pop (BLOCKING_COMMANDS.md).
//!
//! A client that is blocked in a `BLPOP` or the like waits for a list or a sorted set that does not
//! exist. (There are no empty ones.) So its wait can be over when one is CREATED, and many commands do
//! that: a push, `RENAME`, `RESTORE`, `SORT ... STORE`, `SWAPDB`. All of them end up in one of two
//! functions of the store, so nobody has to keep a list of commands.
//!
//! The listener belongs to the shard and not to its store: a shard can get another store while clients
//! wait.

use ironcache_storage::DataType;
use std::cell::Cell;

/// What may have something to pop now that had nothing before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Created<'a> {
    /// A list or a sorted set: the database, the key, and which of the two it is.
    Key(u32, &'a [u8], DataType),
    /// Any key of these two databases. They have changed places.
    Databases(u32, u32),
}

/// Hears of everything that is created. It is called in the middle of a write, so it must not use the
/// store.
pub type Listener = fn(Created<'_>);

thread_local! {
    static LISTENER: Cell<Option<Listener>> = const { Cell::new(None) };
}

/// Have `listener` hear of what is created on this shard from now on, or nobody.
pub fn listen(listener: Option<Listener>) {
    LISTENER.set(listener);
}

/// Tell the listener, if there is one.
#[inline]
pub(crate) fn tell(created: Created<'_>) {
    if let Some(listener) = LISTENER.get() {
        listener(created);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ShardStore;
    use ironcache_storage::{
        ExpireWrite, Keyspace, MoveMode, NewValue, NewValueOwned, RmwAction, RmwEntry, RmwStep,
        Store, UnixMillis,
    };
    use std::cell::RefCell;

    const NOW: UnixMillis = UnixMillis(1);

    thread_local! {
        static HEARD: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    fn hear(created: Created<'_>) {
        let heard = match created {
            Created::Key(db, key, data_type) => {
                format!("{db} {} {data_type:?}", key.escape_ascii())
            }
            Created::Databases(a, b) => format!("{a} {b}"),
        };
        HEARD.with_borrow_mut(|all| all.push(heard));
    }

    /// What has been heard since the last time.
    fn heard() -> Vec<String> {
        HEARD.take()
    }

    fn a_list() -> NewValueOwned {
        NewValueOwned::List(vec![b"1".to_vec()])
    }

    fn a_sorted_set() -> NewValueOwned {
        NewValueOwned::ZSet(vec![(b"1".to_vec(), 1.0)])
    }

    /// Give `key` this value, whatever it had before.
    fn store_at(store: &mut ShardStore, db: u32, key: &[u8], value: NewValueOwned) {
        store.rmw_mut(db, key, NOW, |entry| RmwStep {
            action: match entry {
                RmwEntry::Vacant => RmwAction::Insert(value),
                _ => RmwAction::Replace(value),
            },
            expire: ExpireWrite::Clear,
            reply: (),
        });
    }

    #[test]
    fn a_list_or_a_sorted_set_is_heard_of_when_it_appears() {
        listen(Some(hear));
        let mut store = ShardStore::new(2);
        store_at(&mut store, 1, b"l", a_list());
        assert_eq!(heard(), ["1 l List"]);
        store_at(&mut store, 0, b"z", a_sorted_set());
        assert_eq!(heard(), ["0 z ZSet"]);

        // More of it, or another list in its place: it was there before.
        store.rmw_mut(1, b"l", NOW, |entry| {
            let RmwEntry::OccupiedMut(mut entry) = entry else {
                panic!("the list is there")
            };
            let limits = entry.thresholds();
            let list = entry.as_list_mut().expect("it is a list");
            list.push_back(b"2", &limits);
            RmwStep {
                action: RmwAction::Mutated,
                expire: ExpireWrite::Unchanged,
                reply: (),
            }
        });
        store_at(&mut store, 1, b"l", a_list());
        assert_eq!(heard(), [""; 0]);

        // Something else was there before.
        store_at(&mut store, 1, b"l", a_sorted_set());
        assert_eq!(heard(), ["1 l ZSet"]);
        store.upsert(1, b"l", NewValue::Bytes(b"v"), ExpireWrite::Clear, NOW);
        store_at(&mut store, 1, b"s", NewValueOwned::Set(vec![b"1".to_vec()]));
        assert_eq!(heard(), [""; 0], "nobody can wait for these");
        store_at(&mut store, 1, b"l", a_list());
        assert_eq!(heard(), ["1 l List"]);

        listen(None);
        store_at(&mut store, 0, b"m", a_list());
        assert_eq!(heard(), [""; 0]);
    }

    #[test]
    fn a_list_that_comes_from_elsewhere_is_heard_of_too() {
        let mut store = ShardStore::new(3);
        store_at(&mut store, 0, b"l", a_list());
        listen(Some(hear));
        store.move_object(0, b"l", 0, b"renamed", MoveMode::Rename, false, NOW);
        store.move_object(0, b"renamed", 1, b"l", MoveMode::Copy, false, NOW);
        assert_eq!(heard(), ["0 renamed List", "1 l List"]);
        let mut copy = store.copy_object(1, b"l", NOW).expect("it is there");
        copy.key = b"restored".as_slice().into();
        store.insert_object(2, copy);
        assert_eq!(heard(), ["2 restored List"]);
        store.swap_db(1, 2);
        store.swap_db(1, 1);
        assert_eq!(heard(), ["1 2"]);
    }
}
