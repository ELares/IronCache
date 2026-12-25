// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which commands of a client that keeps copies count as reads, and what it hears afterwards. Here
//! everything runs on one shard.

use super::*;
use crate::tracking::{self, Counts, Tracking};
use ironcache_observe::clients::Notice;
use ironcache_storage::changes::{self, Changed};

/// A shard with two clients. The first one has its keys tracked.
struct Shard {
    ctx: ServerContext,
    store: TestStore,
    now: UnixMillis,
    reader: ConnState,
    writer: ConnState,
}

impl Shard {
    fn new(tracking: Tracking) -> Self {
        let ctx = ctx(None);
        let [mut reader, writer] = [1, 2].map(|id| {
            let addr = || "127.0.0.1:1".to_owned();
            ConnState::new(id, ProtoVersion::Resp3, false, addr(), addr())
        });
        reader.track(Some(tracking));
        Shard {
            store: test_store(ctx.databases),
            ctx,
            now: UnixMillis(0),
            reader,
            writer,
        }
    }

    /// The first client sends a command.
    fn read(&mut self, command: &str) -> String {
        let words: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let (ctx, conn) = (&self.ctx, &mut self.reader);
        text(&run_on(ctx, conn, &mut self.store, self.now, &words))
    }

    /// The other one does.
    fn write(&mut self, command: &str) -> String {
        std::mem::swap(&mut self.reader, &mut self.writer);
        let answer = self.read(command);
        std::mem::swap(&mut self.reader, &mut self.writer);
        answer
    }

    /// The keys that the first client has heard of since the last time.
    fn heard(&self) -> String {
        let mail = self.reader.client.take_mail().into_iter();
        let keys = mail.map(|mail| match mail.notice {
            Notice::Key(key) => key.escape_ascii().to_string(),
            other => format!("{other:?}"),
        });
        keys.collect::<Vec<_>>().join(" ")
    }
}

#[test]
fn a_command_that_only_reads_counts_for_all_its_keys() {
    let mut shard = Shard::new(Tracking::default());
    shard.write("SET a 1");
    for (command, keys) in [
        ("GET a", "a"),
        ("get missing", "missing"),
        ("LLEN a", "a"), // An error, because it is no list.
        ("GET", ""),
        ("MGET a b a", "a b"),
        ("EXISTS b c", "b c"),
        ("TTL a", "a"),
        ("OBJECT ENCODING a", "a"),
        ("MEMORY USAGE a", "a"),
        ("SINTERCARD 2 b c LIMIT 1", "b c"),
        ("SORT_RO b", "b"),
        ("PFCOUNT b c", "b c"),
        // These could change something, or say nothing about a key.
        ("SORT b", ""),
        ("GETEX a", ""),
        ("GETDEL b", ""),
        ("SINTERSTORE c a b", ""),
        ("WATCH a", ""),
        ("UNWATCH", ""),
        ("KEYS a", ""),
        ("MEMORY STATS", ""),
        ("DEBUG OBJECT a", ""), // This is for no client that keeps copies.
        ("BOGUS a", ""),
    ] {
        shard.read(command);
        shard.heard();
        for key in ["a", "b", "c", "missing"] {
            changes::tell(Changed::Key(key.as_bytes()));
        }
        assert_eq!(shard.heard(), keys, "{command}");
    }
    shard.write("GET a");
    shard.write("SET a 2");
    assert_eq!(shard.heard(), "", "that was another client");
}

#[test]
fn a_client_hears_of_a_change_whatever_has_caused_it() {
    let mut shard = Shard::new(Tracking::default());
    for (command, keys) in [
        ("SET a 2", "a"),
        ("APPEND a 3", "a"),
        ("EXPIRE a 100", "a"),
        ("PERSIST a", "a"),
        ("RENAME a b", "b a"),
        ("COPY b a", "a"),
        ("DEL a", "a"),
        ("DEL a", ""),
        ("MSET a 1 b 1", "a b"),
        ("FLUSHDB", "All"),
        ("RPUSH a 1", "a"),
        ("RPOP a", "a"),
    ] {
        shard.read("MGET a b");
        shard.write(command);
        assert_eq!(shard.heard(), keys, "{command}");
        assert_eq!(shard.heard(), "", "{command}");
        shard.write("ECHO 1");
        changes::tell(Changed::Everything); // To begin again.
        shard.heard();
    }

    shard.write("SET a 1 PX 50");
    shard.read("GET a");
    shard.now = UnixMillis(1_000);
    shard.write("PING");
    assert_eq!(shard.heard(), "a", "its time is up");
}

#[test]
fn a_client_may_hear_of_its_own_changes() {
    for (noloop, heard) in [(false, "a"), (true, "")] {
        let mut shard = Shard::new(Tracking {
            noloop,
            ..Tracking::default()
        });
        shard.read("GET a");
        shard.read("SET a 1");
        assert_eq!(shard.heard(), heard);
        shard.read("GET a");
        for command in ["MULTI", "SET a 2", "EXEC"] {
            shard.read(command);
        }
        assert_eq!(shard.heard(), heard);
        shard.read("GET a");
        shard.write("SET a 3");
        assert_eq!(shard.heard(), "a");
    }
}

#[test]
fn a_transaction_can_change_how_its_client_is_tracked() {
    let mut shard = Shard::new(Tracking::default());
    for command in [
        "MULTI",
        "GET a",
        "CLIENT TRACKING OFF",
        "GET b",
        "CLIENT TRACKING ON OPTIN",
        "GET c",
        "CLIENT CACHING YES",
        "GET d",
        "GET e",
    ] {
        shard.read(command);
    }
    assert_eq!(tracking::counts().keys, 0, "nothing has run yet");
    shard.read("EXEC");
    shard.write("MSET a 1 b 1 c 1 d 1 e 1");
    // The first one was read in the time before. That it has changed is no news, but does no harm.
    assert_eq!(shard.heard(), "a d e");
}

#[test]
fn only_the_command_after_a_caching_counts_or_does_not() {
    for (options, keys) in [("OPTIN", "b c"), ("OPTOUT", "a d")] {
        let mut shard = Shard::new(Tracking::default());
        shard.read("CLIENT TRACKING OFF");
        shard.read(&format!("CLIENT TRACKING ON {options}"));
        let answer = if options == "OPTIN" { "YES" } else { "NO" };
        // The serve loop does this after each command.
        let mut read = |command: &str| {
            shard.read(command);
            let name = command.split(' ').next().unwrap();
            shard.reader.end_caching(name.as_bytes());
        };
        read("GET a");
        read(&format!("CLIENT CACHING {answer}"));
        read("CLIENT ID");
        read("MULTI");
        read("GET b");
        read("GET c");
        read("EXEC");
        read("GET d");
        shard.write("MSET a 1 b 1 c 1 d 1");
        assert_eq!(shard.heard(), keys, "{options}");
    }
}

#[test]
fn a_shard_remembers_as_much_as_it_may_and_needs() {
    let mut shard = Shard::new(Tracking::default());
    let count = |shard: &mut Shard, max_keys| {
        shard.ctx.runtime.set_tracking_table_max_keys(max_keys);
        tracking::tidy_up(&shard.ctx);
        let Counts { clients, keys, .. } = tracking::counts();
        (clients, keys)
    };
    shard.read("MGET a b c d e f");
    assert_eq!(count(&mut shard, 0), (1, 6), "there is no limit");
    assert_eq!(count(&mut shard, 5), (1, 5));
    assert_eq!(shard.heard(), "a", "from now on nobody would tell it");
    shard.read("GET g");
    assert_eq!(count(&mut shard, 5), (1, 5));
    // This shard has a third of the keys.
    shard.ctx.shards = 3;
    assert_eq!(count(&mut shard, 5), (1, 2));

    shard.read("RESET");
    assert_eq!(tracking::counts().clients, 0);
    shard.heard();
    assert_eq!(count(&mut shard, 5), (0, 0));
    shard.write("MSET a 1 b 1 c 1 d 1 e 1 f 1 g 1");
    assert_eq!(shard.heard(), "");
}
