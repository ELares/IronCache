// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;
use std::pin::{Pin, pin};
use std::task::{Context, Poll, Waker};

fn reads(keys: &[&'static str]) -> LockSet {
    set(keys, &[])
}

fn writes(keys: &[&'static str]) -> LockSet {
    set(&[], keys)
}

fn set(reads: &[&'static str], writes: &[&'static str]) -> LockSet {
    let mut set = LockSet::default();
    for key in reads {
        set.add_key(Bytes::from_static(key.as_bytes()), Access::Read);
    }
    for key in writes {
        set.add_key(Bytes::from_static(key.as_bytes()), Access::Write);
    }
    set
}

/// Look whether a request has its locks by now.
fn poll<F: Future + ?Sized>(future: Pin<&mut F>) -> Option<F::Output> {
    match future.poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => Some(output),
        Poll::Pending => None,
    }
}

/// Nobody holds or waits for anything, and nothing was left behind.
fn assert_unused() {
    assert!(!in_use());
    TABLE.with_borrow(|table| {
        assert!(table.keys.is_empty(), "{table:?}");
        assert!(table.waiting.is_empty(), "{table:?}");
        assert!(table.shard.places.is_empty(), "{table:?}");
        assert_eq!(table.shard.all.0, [0; 4]);
        assert_eq!(table.shard.granted.0, [0; 4]);
    });
}

#[test]
fn readers_share_a_key_and_a_writer_does_not() {
    let one = try_take(reads(&["k"])).expect("nobody else is there");
    let two = try_take(reads(&["k"])).expect("both only read");
    assert!(try_take(writes(&["k"])).is_none());
    drop(one);
    assert!(
        try_take(writes(&["k"])).is_none(),
        "there is one reader left"
    );
    drop(two);
    let writer = try_take(writes(&["k"])).expect("the readers are gone");
    assert!(try_take(reads(&["k"])).is_none());
    assert!(try_take(writes(&["other"])).is_some());
    drop(writer);
    assert_unused();
}

#[test]
fn nobody_overtakes_a_request_they_exclude() {
    let reader = try_take(reads(&["k"])).unwrap();
    let mut writer = Box::pin(take(writes(&["k"])));
    assert!(poll(writer.as_mut()).is_none());

    // One more reader would fit next to the first, but then readers could keep the writer out forever.
    assert!(try_take(reads(&["k"])).is_none());
    let mut late = Box::pin(take(reads(&["k"])));
    assert!(poll(late.as_mut()).is_none());

    drop(reader);
    assert!(poll(late.as_mut()).is_none(), "it is the writer's turn");
    let held = poll(writer.as_mut()).expect("the reader is gone");
    drop(held);
    drop(poll(late.as_mut()).expect("the writer is gone"));
    assert_unused();
}

#[test]
fn a_request_has_its_place_before_anybody_waits_for_it() {
    let reader = try_take(reads(&["k"])).expect("nobody else is there");
    let mut writer = pin!(take(writes(&["k"])));
    assert!(try_take(reads(&["k"])).is_none(), "the writer came first");
    drop(reader);
    assert!(poll(writer.as_mut()).is_some());
    assert_unused();
}

#[test]
fn a_request_has_its_turn_once_every_key_is_free() {
    let a = try_take(writes(&["a"])).unwrap();
    let b = try_take(writes(&["b"])).unwrap();
    let mut both = Box::pin(take(writes(&["a", "b"])));
    assert!(poll(both.as_mut()).is_none());
    drop(b);
    assert!(poll(both.as_mut()).is_none());
    drop(a);
    drop(poll(both.as_mut()).expect("both are free"));
    assert_unused();
}

#[test]
fn naming_the_keys_in_another_order_is_no_deadlock() {
    let first = try_take(writes(&["a", "b"])).unwrap();
    let mut second = Box::pin(take(writes(&["b", "a"])));
    let mut third = Box::pin(take(writes(&["a", "b"])));
    assert!(poll(second.as_mut()).is_none());
    assert!(poll(third.as_mut()).is_none());
    drop(first);
    let held = poll(second.as_mut()).expect("it is next");
    assert!(poll(third.as_mut()).is_none());
    drop(held);
    drop(poll(third.as_mut()).expect("it is next"));
    assert_unused();
}

#[test]
fn the_whole_shard_and_its_keys_keep_each_other_out() {
    let reader = try_take(reads(&["k"])).unwrap();
    let all = try_take(LockSet::whole(Access::Read)).expect("everybody only reads");
    assert!(try_take(writes(&["other"])).is_none());
    drop(reader);
    drop(all);

    let writer = try_take(writes(&["k"])).unwrap();
    assert!(try_take(LockSet::whole(Access::Read)).is_none());
    let mut flush = Box::pin(take(LockSet::whole(Access::Write)));
    assert!(poll(flush.as_mut()).is_none());
    assert!(try_take(reads(&["other"])).is_none(), "the flush is next");
    drop(writer);
    let held = poll(flush.as_mut()).expect("the writer is gone");
    assert!(try_take(reads(&["other"])).is_none());
    drop(held);
    assert_unused();
}

#[test]
fn a_request_that_gives_up_lets_the_others_through() {
    let reader = try_take(reads(&["k"])).unwrap();
    let mut writer = Box::pin(take(writes(&["k", "other"])));
    assert!(poll(writer.as_mut()).is_none());
    let mut late = Box::pin(take(reads(&["k"])));
    assert!(poll(late.as_mut()).is_none());
    drop(writer);
    drop(poll(late.as_mut()).expect("only a reader is ahead"));
    drop(reader);
    assert_unused();
}

#[test]
fn a_refused_request_leaves_nothing_behind() {
    let writer = try_take(writes(&["b"])).unwrap();
    assert!(try_take(writes(&["a", "b", "c"])).is_none());
    assert!(try_take(writes(&["a", "c"])).is_some());
    drop(writer);
    assert_unused();
}

#[test]
fn a_command_only_waits_for_locks_that_are_held() {
    assert!(!blocked(&writes(&["k"])));
    let reader = try_take(reads(&["k"])).unwrap();
    let mut writer = Box::pin(take(writes(&["k"])));
    assert!(poll(writer.as_mut()).is_none());

    assert!(!blocked(&reads(&["k"])), "the writer has to wait anyway");
    assert!(blocked(&writes(&["k"])));
    assert!(!blocked(&writes(&["other"])));
    assert!(blocked(&LockSet::whole(Access::Write)));
    assert!(!blocked(&LockSet::default()));

    let mut write = pin!(turn(writes(&["k"])));
    assert!(poll(write.as_mut()).is_none());
    drop(reader);
    drop(poll(writer.as_mut()).expect("it came first"));
    let turn = poll(write.as_mut()).expect("everybody else is gone");
    assert!(blocked(&reads(&["k"])), "it holds its locks while it runs");
    drop(turn);
    assert_unused();
}

#[test]
fn what_happens_under_a_lock_is_only_stopped_by_the_locks_of_others() {
    let held = try_take(set(&["r"], &["k"])).unwrap();
    let reader = try_take(reads(&["r"])).expect("both only read");
    assert!(blocked(&writes(&["k"])));
    assert!(!blocked_by_others(&writes(&["k", "other"]), Some(&held)));
    assert!(blocked_by_others(&writes(&["k"]), Some(&reader)));
    assert!(blocked_by_others(&writes(&["r"]), Some(&held)));
    drop(reader);
    assert!(!blocked_by_others(&writes(&["r"]), Some(&held)));

    // Who waits for the key does not have it yet.
    let mut next = Box::pin(take(writes(&["k"])));
    assert!(poll(next.as_mut()).is_none());
    assert!(!blocked_by_others(&writes(&["k"]), Some(&held)));
    drop(held);
    assert!(blocked(&writes(&["k"])));
    drop(next);
    assert_unused();
}

#[test]
fn a_key_that_is_read_and_written_is_locked_once_for_writing() {
    let both = try_take(set(&["k", "k"], &["k"])).unwrap();
    assert!(try_take(reads(&["k"])).is_none());
    drop(both);

    let mut all = reads(&["a"]);
    all.add_whole(Access::Read);
    all.add_key(Bytes::from_static(b"b"), Access::Write);
    let all = try_take(all).unwrap();
    assert!(try_take(reads(&["unrelated"])).is_none());
    drop(all);
    assert_unused();
}

/// A request has all its locks exactly when no earlier request that is still there excludes it. Check
/// that after every step of long random runs.
#[test]
fn random_requests_are_granted_like_in_a_simple_model() {
    const KEYS: [&str; 4] = ["a", "b", "c", "d"];

    struct Live {
        set: LockSet,
        waiting: Option<Pin<Box<dyn Future<Output = Held>>>>,
        held: Option<Held>,
    }

    fn exclude(one: &LockSet, other: &LockSet) -> bool {
        let use_of = |set: &LockSet, key: &str| {
            let named = set.keys.iter().filter(|(k, _)| k == key).map(|&(_, a)| a);
            named.chain(set.whole).max()
        };
        // "elsewhere" stands for all the keys that nobody names.
        KEYS.iter().chain(&["elsewhere"]).any(|key| {
            matches!(
                (use_of(one, key), use_of(other, key)),
                (Some(Access::Write), Some(_)) | (Some(_), Some(Access::Write))
            )
        })
    }

    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = |below: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % below
    };
    let mut live: Vec<Live> = Vec::new();
    let mut waited = 0;
    for _ in 0..20_000 {
        if live.len() < 8 && random(2) == 0 {
            let mut set = LockSet::default();
            for key in KEYS {
                let access = match random(6) {
                    0 | 1 => Access::Read,
                    2 => Access::Write,
                    _ => continue,
                };
                set.add_key(Bytes::from_static(key.as_bytes()), access);
            }
            // Reading everything and writing one key is a lock for writing everything.
            match random(20) {
                0 => set = LockSet::whole(Access::Write),
                1 => set = LockSet::whole(Access::Read),
                _ => {}
            }
            if set.is_empty() {
                continue;
            }
            let free = !live.iter().any(|other| exclude(&other.set, &set));
            if random(3) == 0 {
                let held = try_take(set.clone());
                assert_eq!(held.is_some(), free);
                if held.is_some() {
                    live.push(Live {
                        set,
                        waiting: None,
                        held,
                    });
                }
            } else {
                live.push(Live {
                    set: set.clone(),
                    waiting: Some(Box::pin(take(set))),
                    held: None,
                });
            }
        } else if !live.is_empty() {
            live.remove(usize::try_from(random(live.len() as u64)).unwrap());
        }
        for at in 0..live.len() {
            let free = !live[..at]
                .iter()
                .any(|earlier| exclude(&earlier.set, &live[at].set));
            let request = &mut live[at];
            if let Some(waiting) = &mut request.waiting {
                if let Some(held) = poll(waiting.as_mut()) {
                    request.held = Some(held);
                    request.waiting = None;
                } else {
                    waited += 1;
                }
            }
            assert_eq!(request.held.is_some(), free);
        }
    }
    assert!(waited > 1_000, "the run was too easy: {waited}");
    drop(live);
    assert_unused();
}

#[test]
fn commands_lock_what_they_touch() {
    let of = |command: &str| {
        let request = Request {
            args: command
                .split(' ')
                .map(|arg| Bytes::copy_from_slice(arg.as_bytes()))
                .collect(),
        };
        LockSet::of_all([&request])
    };
    assert_eq!(of("GET k"), reads(&["k"]));
    assert_eq!(of("SET k v"), writes(&["k"]));
    assert_eq!(of("SET k k"), writes(&["k"]));
    assert_eq!(of("MGET a b"), reads(&["a", "b"]));
    assert_eq!(of("MSET a 1 b 2"), writes(&["a", "b"]));
    assert_eq!(of("MSETNX a 1 b 2"), writes(&["a", "b"]));
    assert_eq!(of("RENAME a b"), writes(&["a", "b"]));
    assert_eq!(of("SMOVE a b m"), writes(&["a", "b"]));
    assert_eq!(of("BLMOVE a b LEFT RIGHT 0"), writes(&["a", "b"]));
    assert_eq!(of("LMPOP 2 a b LEFT"), writes(&["a", "b"]));
    assert_eq!(of("WATCH a b"), reads(&["a", "b"]));
    assert_eq!(of("BLPOP a b 0"), writes(&["a", "b"]));
    assert_eq!(of("PFCOUNT a b"), reads(&["a", "b"]));
    assert_eq!(of("PING"), LockSet::default());
    assert_eq!(of("SELECT 1"), LockSet::default());
    assert_eq!(of("NOSUCHCOMMAND k"), LockSet::default());
    assert_eq!(of("KEYS *"), LockSet::whole(Access::Read));
    assert_eq!(of("DBSIZE"), LockSet::whole(Access::Read));
    assert_eq!(of("FLUSHALL"), LockSet::whole(Access::Write));
    assert_eq!(of("SWAPDB 0 1"), LockSet::whole(Access::Write));

    // These write to one of their keys, and read the others.
    let to = |write: &'static str, read: &[&'static str]| set(read, &[write]);
    assert_eq!(of("COPY from to"), to("to", &["from"]));
    assert_eq!(of("BITOP AND to a b"), {
        let mut set = writes(&["to"]);
        set.add_key(Bytes::from_static(b"a"), Access::Read);
        set.add_key(Bytes::from_static(b"b"), Access::Read);
        set
    });
    for command in [
        "SINTERSTORE to a b",
        "SUNIONSTORE to a b",
        "SDIFFSTORE to a b",
        "ZINTERSTORE to 2 a b",
        "ZUNIONSTORE to 2 a b",
        "ZDIFFSTORE to 2 a b",
        "ZRANGESTORE to a 0 -1",
        "PFMERGE to a b",
    ] {
        let set = of(command);
        assert_eq!(
            set.keys[0],
            (Bytes::from_static(b"to"), Access::Write),
            "{command}"
        );
        assert!(
            set.keys[1..]
                .iter()
                .all(|(_, access)| *access == Access::Read),
            "{command}"
        );
    }

    // The patterns lead to keys that the command does not name.
    assert_eq!(of("SORT list"), reads(&["list"]));
    let mut sort = to("to", &["list"]);
    assert_eq!(of("SORT list STORE to"), sort);
    sort.add_whole(Access::Read);
    assert_eq!(of("SORT list BY w_* STORE to"), sort);
    assert!(!blocked(&sort));
}

#[test]
fn a_command_with_many_keys_finds_them_in_one_pass() {
    let mut args = vec![Bytes::from_static(b"MSET")];
    for i in 0..100_000 {
        args.push(Bytes::from(format!("key{i}")));
        args.push(Bytes::from_static(b"value"));
    }
    let request = Request { args };
    assert_eq!(keys_of(b"MSET", &request).count(), 100_000);
}
