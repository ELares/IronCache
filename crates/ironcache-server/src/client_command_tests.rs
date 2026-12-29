// SPDX-License-Identifier: MIT OR Apache-2.0
//! `CLIENT` on a connection that sees others. What it does to their connections is in
//! `crates/ironcache/tests/client_command.rs`.
//!
//! The answers are those of Redis 7.4.9.

use super::*;
use crate::command_spec::{Arity, check};
use crate::subcommands::subcommands_of;
use crate::tracking::Tracking;
use ironcache_env::Clock;
use ironcache_observe::ClientHandle;
use ironcache_observe::clients::{Activity, Buffers, Messages, Unblock};
use ironcache_storage::WatchEntry;
use std::sync::Arc;
use std::time::Duration;

/// A server, as one of its clients sees it. Client `n` comes from `1.1.1.1:n`, and this is the first one.
struct Server {
    ctx: ServerContext,
    conn: ConnState,
    env: TestEnv,
}

impl Server {
    fn new() -> Self {
        let ctx = ctx(None);
        let (addr, laddr) = ("1.1.1.1:1".to_owned(), "0.0.0.0:6379".to_owned());
        let client = ctx.clients.register(addr, laddr, 7, 0);
        Server {
            ctx,
            conn: ConnState::of(client, ProtoVersion::Resp2, false),
            env: TestEnv::new(1),
        }
    }

    fn now_ms(&self) -> u64 {
        self.env.now().as_millis()
    }

    /// Another client connects.
    fn connect(&self, laddr: &str, user: &str) -> Arc<ClientHandle> {
        let addr = format!("1.1.1.1:{}", self.ctx.clients.len() + 1);
        let clients = &self.ctx.clients;
        let client = clients.register(addr, laddr.to_owned(), -1, self.now_ms());
        user.clone_into(&mut client.names().user);
        client
    }

    /// The answer to a command, as text.
    fn ask(&mut self, command: &str) -> String {
        let command: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
        let command = req(&command);
        text(&match check(b"CLIENT", &command) {
            Ok(_) => cmd_client(&self.ctx, &mut self.conn, &self.env, &command),
            Err(error) => Value::error(error),
        })
    }
}

#[test]
fn every_subcommand_has_an_answer_and_a_line_of_help() {
    for sub in subcommands_of(b"CLIENT") {
        let name = String::from_utf8_lossy(sub.name);
        let (Arity::Exact(words) | Arity::Min(words)) = sub.arity;
        let answer = Server::new().ask(&format!("CLIENT {name}{}", " 1".repeat(words - 2)));
        assert!(!answer.contains("unknown subcommand"), "{name}: {answer}");
        assert!(Server::new().ask("CLIENT HELP").contains(&*name), "{name}");
    }
    assert_eq!(
        Server::new().ask("CLIENT BOGUS"),
        "-ERR unknown subcommand 'BOGUS'. Try CLIENT HELP."
    );
}

#[test]
fn wrong_arguments_get_the_errors_of_redis() {
    for (command, name) in [
        ("CLIENT", "client"),
        ("CLIENT ID 1", "client|id"),
        ("CLIENT INFO 1", "client|info"),
        ("CLIENT GetName 1", "client|getname"),
        ("CLIENT SETNAME", "client|setname"),
        ("CLIENT SETNAME a b", "client|setname"),
        ("CLIENT SETINFO LIB-NAME", "client|setinfo"),
        ("CLIENT KILL", "client|kill"),
        ("CLIENT PAUSE", "client|pause"),
        ("CLIENT UNPAUSE 1", "client|unpause"),
        ("CLIENT UNBLOCK", "client|unblock"),
        ("CLIENT NO-EVICT", "client|no-evict"),
        ("CLIENT NO-TOUCH", "client|no-touch"),
        ("CLIENT REPLY", "client|reply"),
        ("CLIENT TRACKING", "client|tracking"),
        ("CLIENT CACHING", "client|caching"),
        ("CLIENT HELP 1", "client|help"),
    ] {
        let error = format!("-ERR wrong number of arguments for '{name}' command");
        assert_eq!(Server::new().ask(command), error, "{command}");
    }

    let syntax = "syntax error";
    let [too_many_for_pause, too_many_for_unblock] = ["PAUSE", "UNBLOCK"].map(|sub| {
        format!("unknown subcommand or wrong number of arguments for '{sub}'. Try CLIENT HELP.")
    });
    for (command, error) in [
        ("CLIENT LIST BOGUS", syntax),
        ("CLIENT LIST TYPE", syntax),
        ("CLIENT LIST TYPE normal ID 1", syntax),
        ("CLIENT LIST TYPE bogus", "Unknown client type 'bogus'"),
        ("CLIENT LIST ID", syntax),
        ("CLIENT LIST ID 1 x", "Invalid client ID"),
        ("CLIENT KILL ID", "No such client"),
        ("CLIENT KILL ID 1 ADDR", syntax),
        ("CLIENT KILL BOGUS 1", syntax),
        ("CLIENT KILL ID 0", "client-id should be greater than 0"),
        ("CLIENT KILL ID x", "client-id should be greater than 0"),
        (
            "CLIENT KILL MAXAGE x",
            "maxage is not an integer or out of range",
        ),
        ("CLIENT KILL MAXAGE 0", "maxage should be greater than 0"),
        ("CLIENT KILL TYPE bogus", "Unknown client type 'bogus'"),
        ("CLIENT KILL USER bogus", "No such user 'bogus'"),
        ("CLIENT KILL SKIPME maybe", syntax),
        (
            "CLIENT PAUSE x BOGUS",
            "CLIENT PAUSE mode must be WRITE or ALL",
        ),
        (
            "CLIENT PAUSE x",
            "timeout is not an integer or out of range",
        ),
        ("CLIENT PAUSE -1", "timeout is negative"),
        ("CLIENT PAUSE 1 WRITE 1", too_many_for_pause.as_str()),
        (
            "CLIENT UNBLOCK x BOGUS",
            "CLIENT UNBLOCK reason should be TIMEOUT or ERROR",
        ),
        (
            "CLIENT UNBLOCK x",
            "value is not an integer or out of range",
        ),
        ("CLIENT UNBLOCK 1 ERROR 1", too_many_for_unblock.as_str()),
        ("CLIENT NO-EVICT maybe", syntax),
        ("CLIENT NO-TOUCH maybe", syntax),
        ("CLIENT REPLY maybe", syntax),
        ("CLIENT SETINFO bogus 1", "Unrecognized option 'bogus'"),
        (
            "CLIENT SETINFO Lib-Name a\nb",
            "Lib-Name cannot contain spaces, newlines or special characters.",
        ),
        (
            "CLIENT SETNAME \x7f",
            "Client names cannot contain spaces, newlines or special characters.",
        ),
    ] {
        let error = format!("-ERR {error}");
        assert_eq!(Server::new().ask(command), error, "{command}");
    }
}

#[test]
fn a_pause_has_to_end_at_a_time_that_redis_can_tell() {
    let mut server = Server::new();
    server.env.set_unix_millis(1000);
    for (ms, answer) in [
        (i64::MAX, "-ERR timeout is out of range"),
        (i64::MAX - 999, "-ERR timeout is out of range"),
        (i64::MAX - 1000, "OK"),
    ] {
        assert_eq!(server.ask(&format!("CLIENT PAUSE {ms}")), answer, "{ms}");
    }
}

#[test]
fn a_client_has_a_name_and_says_what_software_it_is() {
    let mut server = Server::new();
    for (command, answer) in [
        ("CLIENT GETNAME", "nil"),
        ("CLIENT SETNAME app", "OK"),
        ("CLIENT GETNAME", "app"),
        ("CLIENT SETNAME ", "OK"),
        ("CLIENT GETNAME", "nil"),
        ("CLIENT SETNAME worker-1", "OK"),
        ("CLIENT SETINFO LIB-NAME redis-py", "OK"),
        ("CLIENT SETINFO lib-ver 5.0.1", "OK"),
    ] {
        assert_eq!(server.ask(command), answer, "{command}");
    }
    let info = server.ask("CLIENT INFO");
    assert!(info.contains(" name=worker-1 "), "{info}");
    let library = " lib-name=redis-py lib-ver=5.0.1\n";
    assert!(info.ends_with(library), "{info}");

    server.conn.reset(false);
    let info = server.ask("CLIENT INFO");
    assert!(info.contains(" name= "), "{info}");
    assert!(info.ends_with(library), "{info}");
}

#[test]
fn a_client_is_shown_as_in_redis() {
    let mut server = Server::new();
    assert_eq!(server.ask("CLIENT ID"), "1");
    server.env.advance(Duration::from_millis(5900));
    assert_eq!(
        server.ask("CLIENT INFO"),
        "id=1 addr=1.1.1.1:1 laddr=0.0.0.0:6379 fd=7 name= age=5 idle=5 flags=N db=0 sub=0 psub=0 \
         ssub=0 multi=-1 watch=0 qbuf=0 qbuf-free=0 argv-mem=0 multi-mem=0 rbs=0 rbp=0 obl=0 oll=0 \
         omem=0 tot-mem=0 events=r cmd=client|info user=default redir=-1 resp=2 lib-name= lib-ver=\n"
    );

    let target = server.connect("0.0.0.0:6379", "default");
    let conn = &mut server.conn;
    conn.proto = ProtoVersion::Resp3;
    conn.db = 3;
    conn.sub_channels.insert(Bytes::from_static(b"channel"));
    for pattern in ["a*", "b*"] {
        conn.sub_patterns.insert(pattern.into());
    }
    for channel in ["1", "2", "3"] {
        conn.sub_shard_channels.insert(channel.into());
    }
    conn.in_multi = true;
    for _ in 0..4 {
        conn.queue(&req(&[b"GET", b"a"]), 0).unwrap();
    }
    let queued = 4 * (2 * size_of::<Bytes>() + b"GETa".len());
    let watched = WatchEntry {
        db: 0,
        key: Box::from(&b"a"[..]),
        version: 1,
        present_at_watch: true,
    };
    conn.watch = vec![watched.clone(); 2];
    conn.watch_elsewhere = vec![(1, watched); 3];
    conn.readonly = true;
    conn.track(Some(Tracking {
        bcast: true,
        redirect: Some(target),
        redirect_is_gone: true,
        ..Tracking::default()
    }));
    let client = Arc::clone(&conn.client);
    client.touch(4000);
    client.sends(50);
    client.publish_buffers(Buffers {
        qbuf: 10,
        qbuf_free: 200,
        rbs: 30_000,
        rbp: 77,
    });
    client.publish_messages(Messages {
        count: 3,
        bytes: 1_000,
    });
    let _waits = client.waits();
    assert_eq!(server.ask("CLIENT NO-EVICT on"), "OK");
    assert_eq!(server.ask("CLIENT NO-TOUCH on"), "OK");
    let line = format!(
        "id=1 addr=1.1.1.1:1 laddr=0.0.0.0:6379 fd=7 name= age=5 idle=1 flags=PxbtRBreT db=3 sub=1 \
         psub=2 ssub=3 multi=4 watch=5 qbuf=10 qbuf-free=200 argv-mem=0 multi-mem={queued} rbs=30000 \
         rbp=77 obl=50 oll=3 omem=1000 tot-mem={} events=rw cmd=client|list user=default redir=2 resp=3 \
         lib-name= lib-ver=\n",
        10 + 200 + queued + 30_000 + 1_000
    );
    assert_eq!(server.ask("CLIENT LIST ID 1"), line);

    // What it does not do any more is gone.
    assert_eq!(server.ask("CLIENT NO-EVICT off"), "OK");
    assert_eq!(server.ask("CLIENT NO-TOUCH OFF"), "OK");
    let info = server.ask("CLIENT INFO");
    assert!(info.contains(" flags=PxbtRBr "), "{info}");
}

/// What a client sends after `CLIENT`, what `CLIENT TRACKINGINFO` says then, and the error if it is one.
const TRACKING: &[(&str, &str, &str)] = &[
    ("TRACKING OFF", "[off] redirect -1 prefixes []", ""),
    ("TRACKING ON", "[on] redirect 0 prefixes []", ""),
    (
        "TRACKING on NoLoop REDIRECT 2",
        "[on noloop] redirect 2 prefixes []",
        "",
    ),
    ("TRACKING ON OPTIN", "[on optin] redirect 0 prefixes []", ""),
    (
        "CACHING yes",
        "[on optin caching-yes] redirect 0 prefixes []",
        "",
    ),
    (
        "TRACKING ON OPTOUT",
        "[on optin caching-yes] redirect 0 prefixes []",
        "You can't switch OPTIN/OPTOUT mode before disabling tracking for this client, and then \
         re-enabling it with a different mode.",
    ),
    (
        "TRACKING ON BCAST",
        "[on optin caching-yes] redirect 0 prefixes []",
        "You can't switch BCAST mode on/off before disabling tracking for this client, and then \
         re-enabling it with a different mode.",
    ),
    (
        "CACHING NO",
        "[on optin caching-yes] redirect 0 prefixes []",
        "CLIENT CACHING NO is only valid when tracking is enabled in OPTOUT mode.",
    ),
    ("TRACKING ON", "[on] redirect 0 prefixes []", ""),
    (
        "CACHING YES",
        "[on] redirect 0 prefixes []",
        "CLIENT CACHING YES is only valid when tracking is enabled in OPTIN mode.",
    ),
    // There has been no other command since the CACHING, so it still counts.
    (
        "TRACKING ON OPTOUT",
        "[on optout caching-no] redirect 0 prefixes []",
        "",
    ),
    ("TRACKING OFF", "[off] redirect -1 prefixes []", ""),
    (
        "TRACKING ON BCAST PREFIX b PREFIX a",
        "[on bcast] redirect 0 prefixes [a b]",
        "",
    ),
    (
        "TRACKING ON BCAST PREFIX c NOLOOP REDIRECT 1",
        "[on bcast noloop] redirect 1 prefixes [a b c]",
        "",
    ),
    (
        "TRACKING ON BCAST PREFIX x PREFIX bc",
        "[on bcast noloop] redirect 1 prefixes [a b c]",
        "Prefix 'bc' overlaps with an existing prefix 'b'. Prefixes for a single client must not \
         overlap.",
    ),
    (
        "TRACKING ON BCAST",
        "[on bcast] redirect 0 prefixes [ a b c]",
        "",
    ),
    (
        "TRACKING ON BCAST PREFIX b2",
        "[on bcast] redirect 0 prefixes [ a b c]",
        "Prefix 'b2' overlaps with an existing prefix ''. Prefixes for a single client must not \
         overlap.",
    ),
    ("TRACKING OFF", "[off] redirect -1 prefixes []", ""),
    ("TRACKING ON BCAST", "[on bcast] redirect 0 prefixes []", ""),
];

#[test]
fn tracking_goes_from_one_state_to_the_next_as_in_redis() {
    let mut server = Server::new();
    server.connect("0.0.0.0:6379", "default");
    for &(command, info, error) in TRACKING {
        let answer = match error {
            "" => "OK".to_owned(),
            error => format!("-ERR {error}"),
        };
        assert_eq!(
            server.ask(&format!("CLIENT {command}")),
            answer,
            "{command}"
        );
        let is = server.ask("CLIENT TRACKINGINFO");
        assert_eq!(is, format!("[flags {info}]"), "{command}");
        let (_, redirect) = info.split_once("redirect ").unwrap();
        let (redirect, _) = redirect.split_once(' ').unwrap();
        assert_eq!(server.ask("CLIENT GETREDIR"), redirect, "{command}");
    }

    // The other shards have to hear of a change, and only of a change.
    let conn = &mut server.conn;
    assert!(std::mem::take(&mut conn.tracking_changed));
    conn.reset(false);
    assert!(std::mem::take(&mut conn.tracking_changed));
    conn.reset(false);
    assert!(!conn.tracking_changed);
    assert_eq!(server.ask("CLIENT GETREDIR"), "-1");
}

#[test]
fn wrong_options_of_tracking_get_the_errors_of_redis() {
    let syntax = "syntax error";
    let no_client = "The client ID you want redirect to does not exist";
    let not_tracked = "CLIENT CACHING can be called only when the client is in tracking mode with \
                       OPTIN or OPTOUT mode enabled";
    for (command, error) in [
        ("TRACKING maybe", syntax),
        ("TRACKING maybe REDIRECT 9", no_client),
        ("TRACKING OFF BOGUS", syntax),
        ("TRACKING ON BOGUS", syntax),
        ("TRACKING ON REDIRECT", syntax),
        ("TRACKING ON BCAST PREFIX", syntax),
        (
            "TRACKING ON REDIRECT x",
            "value is not an integer or out of range",
        ),
        ("TRACKING ON REDIRECT 0", no_client),
        ("TRACKING ON REDIRECT -1", no_client),
        (
            "TRACKING ON REDIRECT 1 REDIRECT x",
            "A client can only redirect to a single other client",
        ),
        (
            "TRACKING ON OPTIN OPTOUT PREFIX a",
            "PREFIX option requires BCAST mode to be enabled",
        ),
        (
            "TRACKING ON OPTIN OPTOUT BCAST",
            "OPTIN and OPTOUT are not compatible with BCAST",
        ),
        (
            "TRACKING ON OPTOUT OPTIN",
            "You can't specify both OPTIN mode and OPTOUT mode",
        ),
        (
            "TRACKING ON BCAST PREFIX ab PREFIX x PREFIX a",
            "Prefix 'ab' overlaps with another provided prefix 'a'. Prefixes for a single client \
             must not overlap.",
        ),
        ("CACHING yes", not_tracked),
        ("CACHING maybe", not_tracked),
    ] {
        let mut server = Server::new();
        let error = format!("-ERR {error}");
        assert_eq!(server.ask(&format!("CLIENT {command}")), error, "{command}");
        assert!(server.conn.tracking.is_none(), "{command}");
    }
    let mut server = Server::new();
    assert_eq!(server.ask("CLIENT TRACKING ON OPTIN"), "OK");
    assert_eq!(server.ask("CLIENT CACHING maybe"), "-ERR syntax error");
}

#[test]
fn a_list_has_the_clients_that_were_asked_for() {
    let mut server = Server::new();
    let others = [(); 4].map(|()| server.connect("0.0.0.0:6379", "default"));
    let nothing = Activity::default();
    let to_a_channel = Activity { sub: 1, ..nothing };
    let to_a_pattern = Activity { psub: 1, ..nothing };
    let to_a_shard_channel = Activity { ssub: 1, ..nothing };
    others[0].publish(to_a_channel);
    others[1].publish(to_a_pattern);
    others[2].publish(to_a_shard_channel);
    let mut ids = |command: &str| {
        let lines = server.ask(command);
        let ids = lines.lines().map(|line| {
            let id = line.strip_prefix("id=").and_then(|l| l.split(' ').next());
            id.unwrap_or_else(|| panic!("{command}: {line}")).to_owned()
        });
        ids.collect::<Vec<_>>().join(" ")
    };
    for (command, clients) in [
        ("CLIENT LIST", "1 2 3 4 5"),
        ("CLIENT LIST TYPE normal", "1 5"),
        ("CLIENT LIST type PubSub", "2 3 4"),
        ("CLIENT LIST TYPE master", ""),
        ("CLIENT LIST TYPE replica", ""),
        ("CLIENT LIST TYPE slave", ""),
        ("CLIENT LIST ID 4", "4"),
        ("CLIENT LIST ID 4 99 1 0 -1 4", "4 1 4"),
    ] {
        assert_eq!(ids(command), clients, "{command}");
    }
    others[1].kill();
    assert_eq!(ids("CLIENT LIST"), "1 2 4 5");
    assert_eq!(ids("CLIENT LIST ID 2 3"), "2");
}

/// There is a line for each time that a client is named, and all of them count.
#[test]
fn a_list_is_not_longer_than_a_reply_may_be() {
    let mut server = Server::new();
    let line = server.ask("CLIENT LIST ID 1");
    let limit = 3 * line.len() as u64;
    server.ctx.runtime.set_output_buffer_limit(limit);
    assert_eq!(server.ask("CLIENT LIST ID 1 1 1"), line.repeat(3));
    let too_long = ErrorReply::reply_too_long(limit).line();
    assert_eq!(server.ask("CLIENT LIST ID 1 1 1 1"), too_long);
}

#[test]
fn the_clients_that_fit_everything_are_killed() {
    // The arguments of CLIENT KILL, the clients that it kills, and what it answers.
    for (arguments, killed, answer) in [
        ("1.1.1.1:3", "3", "OK"),
        ("1.1.1.1:1", "1", "OK"),
        ("9.9.9.9:9", "", "-ERR No such client"),
        ("ID 2", "2", "1"),
        ("ID 99", "", "0"),
        ("ID 1", "", "0"),
        ("ID 1 SKIPME no", "1", "1"),
        ("SKIPME yes id 2", "2", "1"),
        ("ADDR 1.1.1.1:2", "2", "1"),
        ("ADDR 1.1.1.1", "", "0"),
        ("LADDR 2.2.2.2:6379", "4", "1"),
        ("TYPE normal", "2 4", "2"),
        ("TYPE pubsub", "3", "1"),
        ("TYPE replica", "", "0"),
        ("USER bob", "4", "1"),
        ("USER default", "2 3", "2"),
        ("MAXAGE 100", "2", "1"),
        ("MAXAGE 101", "", "0"),
        ("MAXAGE 10", "2 3", "2"),
        ("TYPE normal USER default", "2", "1"),
        ("TYPE normal ID 3", "", "0"),
        ("SKIPME yes", "2 3 4", "3"),
        ("SKIPME no", "1 2 3 4", "4"),
    ] {
        let mut server = Server::new();
        server.ctx.acl.set_user("bob", &[b"on"]).unwrap();
        let old = server.connect("0.0.0.0:6379", "default");
        server.env.advance(Duration::from_secs(90));
        let listens = server.connect("0.0.0.0:6379", "default");
        listens.publish(Activity {
            sub: 1,
            ..Activity::default()
        });
        server.env.advance(Duration::from_secs(10));
        let of_bob = server.connect("2.2.2.2:6379", "bob");

        let command = format!("CLIENT KILL {arguments}");
        assert_eq!(server.ask(&command), answer, "{command}");
        let mut gone = Vec::new();
        // The client itself still gets its answer.
        if server.conn.should_close {
            assert!(!server.conn.client.is_killed(), "{command}");
            gone.push("1".to_owned());
        }
        let others = [old, listens, of_bob];
        let others = others.iter().filter(|other| other.is_killed());
        gone.extend(others.map(|other| other.id.to_string()));
        assert_eq!(gone.join(" "), killed, "{command}");

        // They cannot be killed again.
        if killed == "2" {
            assert_eq!(server.ask("CLIENT KILL ID 2"), "0", "{command}");
        }
    }
}

#[test]
fn a_client_can_be_unblocked_while_it_waits_and_only_once() {
    let mut server = Server::new();
    let other = server.connect("0.0.0.0:6379", "default");
    assert_eq!(server.ask("CLIENT UNBLOCK 2"), "0");
    for (command, how) in [
        ("CLIENT UNBLOCK 2", Unblock::TimeOut),
        ("CLIENT UNBLOCK 2 timeout", Unblock::TimeOut),
        ("CLIENT UNBLOCK 2 ERROR", Unblock::Fail),
    ] {
        let waits = other.waits();
        for nobody in ["1", "3", "0", "-2"] {
            assert_eq!(server.ask(&format!("CLIENT UNBLOCK {nobody}")), "0");
        }
        assert_eq!(server.ask(command), "1", "{command}");
        assert_eq!(other.unblocked(), Some(how), "{command}");
        assert_eq!(server.ask("CLIENT UNBLOCK 2 ERROR"), "0", "{command}");
        assert_eq!(other.unblocked(), Some(how), "{command}");
        drop(waits);
    }
    let _held_up = other.held_up();
    assert_eq!(server.ask("CLIENT UNBLOCK 2"), "0");
    assert_eq!(other.unblocked(), None);
}

#[test]
fn a_pause_is_for_all_commands_or_for_writes() {
    let mut server = Server::new();
    // The command, and how long commands are held up from then on: all of them, or only writes.
    for (command, all, writes) in [
        ("CLIENT PAUSE 0", None, None),
        ("CLIENT PAUSE 500 write", None, Some(500)),
        ("CLIENT PAUSE 300 WRITE", None, Some(500)),
        ("CLIENT UNPAUSE", None, None),
        ("CLIENT PAUSE 500", Some(500), Some(500)),
        ("CLIENT PAUSE 900 WRITE", Some(900), Some(900)),
        ("CLIENT UNPAUSE", None, None),
        ("CLIENT PAUSE 500 all", Some(500), Some(500)),
    ] {
        assert_eq!(server.ask(command), "OK", "{command}");
        let pause = server.ctx.clients.paused(|| server.now_ms());
        let left_ms = |only_all: bool| {
            let pause = pause.filter(|pause| !(only_all && pause.writes_only));
            pause.map(|pause| pause.left_ms)
        };
        assert_eq!((left_ms(true), left_ms(false)), (all, writes), "{command}");
    }
    server.env.advance(Duration::from_millis(500));
    assert_eq!(server.ctx.clients.paused(|| server.now_ms()), None);
}

#[test]
fn a_client_gets_the_replies_that_it_wants() {
    let mut server = Server::new();
    // The command, and whether the client gets the reply.
    for (step, (command, wanted)) in [
        ("CLIENT ID", true),
        ("CLIENT REPLY SKIP", false),
        ("CLIENT ID", false),
        ("CLIENT ID", true),
        ("CLIENT REPLY OFF", false),
        ("CLIENT ID", false),
        ("CLIENT REPLY SKIP", false),
        ("CLIENT ID", false),
        ("CLIENT ID", false),
        ("CLIENT REPLY ON", true),
        ("CLIENT ID", true),
        ("CLIENT REPLY SKIP", false),
        ("CLIENT REPLY SKIP", false),
        ("CLIENT ID", false),
        ("CLIENT ID", true),
        ("CLIENT REPLY SKIP", false),
        ("CLIENT REPLY ON", true),
        ("CLIENT ID", true),
        ("CLIENT REPLY SKIP", false),
        ("CLIENT REPLY OFF", false),
        ("CLIENT ID", false),
        ("CLIENT ID", false),
    ]
    .into_iter()
    .enumerate()
    {
        server.ask(command);
        assert_eq!(!server.conn.hides_reply(), wanted, "step {step}: {command}");
    }
    server.conn.reset(false);
    assert!(!server.conn.hides_reply());
}
