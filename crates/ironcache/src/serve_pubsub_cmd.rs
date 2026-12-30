// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands of Pub/Sub (SERVER_PUSH.md): `SUBSCRIBE` and its relatives, `PUBLISH`, `SPUBLISH`, `PUBSUB`, and the
//! `PING` of a client that listens. They are here in the serve layer and not in the dispatcher, because they need
//! what only the connection has ([`Listener`]), the table of its shard ([`ShardPubSub`]), or the other shards.

use super::{ShardState, encode_into, redirect_channels, shard_pubsub};
use crate::coordinator;
use crate::keyspace_events::change_listeners;
use crate::locks::LockSet;
use crate::pubsub::{Listener, Listeners, ShardPubSub};
use crate::replication::messages;
use crate::shards::{Here, Keys, Shards};
use bytes::Bytes;
use ironcache_protocol::{ErrorReply, encode_bulk_ref};
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::subcommands::{help, no_such, split, syntax_error};
use ironcache_server::{ConnState, ICPUBLISH, ICSPUBLISH, ProtoVersion, Request, Value};
use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;

/// Run `request` if it is a command of Pub/Sub. `Some(false)` if it is one: none of them closes the connection. `None`
/// if it is not. Then nothing has happened, and it goes the usual way.
///
/// The `PING` is among them if the client listens and has not switched to RESP3, because the reply is another one
/// then.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn try_handle_pubsub(
    ctx: &ServerContext,
    conn: &mut ConnState,
    home: ShardId,
    inbox: &coordinator::Inbox,
    listener: &Listener,
    state_rc: &Rc<RefCell<ShardState>>,
    cmd_upper: &[u8],
    request: &Request,
    out: &mut Vec<u8>,
) -> Option<bool> {
    let here = home.index;
    match cmd_upper {
        b"SUBSCRIBE" => Kind::Channels.subscribe(inbox, here, conn, listener, request, out),
        b"PSUBSCRIBE" => Kind::Patterns.subscribe(inbox, here, conn, listener, request, out),
        b"UNSUBSCRIBE" => Kind::Channels.unsubscribe(inbox, here, conn, listener, request, out),
        b"PUNSUBSCRIBE" => Kind::Patterns.unsubscribe(inbox, here, conn, listener, request, out),
        // These two ask other shards, and so does a `SPUBLISH`.
        b"PUBSUB" => handle_pubsub(ctx, conn, inbox, home, request, out).await,
        b"PUBLISH" => handle_publish(ctx, ICPUBLISH, conn, inbox, home, request, out).await,
        b"SSUBSCRIBE" | b"SUNSUBSCRIBE" | b"SPUBLISH" => {
            let kind = Kind::ShardChannels;
            if let Some(error) = redirect_channels(ctx, home, cmd_upper, request) {
                encode_into(out, &Value::error(error), conn.proto);
            } else if cmd_upper == b"SPUBLISH" {
                handle_publish(ctx, ICSPUBLISH, conn, inbox, home, request, out).await;
            } else if cmd_upper == b"SSUBSCRIBE" {
                kind.subscribe(inbox, here, conn, listener, request, out);
            } else {
                kind.unsubscribe(inbox, here, conn, listener, request, out);
            }
        }
        b"PING" if conn.is_subscriber() && conn.proto == ProtoVersion::Resp2 => {
            // Like `cmd_ping`, but with the `["pong", <arg>]` array shape instead of `+PONG`.
            let reply = if request.args.len() <= 2 {
                ping_subscribed_reply(request)
            } else {
                Value::error(ErrorReply::wrong_arity("ping"))
            };
            encode_into(out, &reply, conn.proto);
        }
        _ => return None,
    }
    state_rc.borrow_mut().counters.on_command();
    Some(false)
}

/// Whether `cmd_upper` starts or ends a subscription (SERVER_PUSH.md #20).
///
/// Their confirmations are pushes, one for each channel, and not a reply. So they cannot be queued in a
/// `MULTI`: there is no place for them among the replies of the `EXEC`.
pub(crate) fn is_subscribe_command(cmd_upper: &[u8]) -> bool {
    matches!(
        cmd_upper,
        b"SUBSCRIBE"
            | b"UNSUBSCRIBE"
            | b"PSUBSCRIBE"
            | b"PUNSUBSCRIBE"
            // Sharded Pub/Sub (#410).
            | b"SSUBSCRIBE"
            | b"SUNSUBSCRIBE"
    )
}

/// What a client can listen to.
#[derive(Clone, Copy)]
enum Kind {
    Channels,
    Patterns,
    ShardChannels,
}

impl Kind {
    /// What the connection knows of its subscriptions.
    fn names(self, conn: &mut ConnState) -> &mut HashSet<Bytes> {
        match self {
            Kind::Channels => &mut conn.sub_channels,
            Kind::Patterns => &mut conn.sub_patterns,
            Kind::ShardChannels => &mut conn.sub_shard_channels,
        }
    }

    /// What its shard knows of them.
    fn listeners(self, table: &mut ShardPubSub) -> &mut Listeners {
        match self {
            Kind::Channels => &mut table.channels,
            Kind::Patterns => &mut table.patterns,
            Kind::ShardChannels => &mut table.shard_channels,
        }
    }

    /// `SUBSCRIBE`, `PSUBSCRIBE` or `SSUBSCRIBE`: listen to the names in `request`. `home` is this shard.
    fn subscribe(
        self,
        inbox: &coordinator::Inbox,
        home: usize,
        conn: &mut ConnState,
        listener: &Listener,
        request: &Request,
        out: &mut Vec<u8>,
    ) {
        let word = match self {
            Kind::Channels => "subscribe",
            Kind::Patterns => "psubscribe",
            Kind::ShardChannels => "ssubscribe",
        };
        change_listeners(inbox, home, |table| {
            for name in &request.args[1..] {
                if !self.names(conn).contains(name) {
                    // As it is, it would keep all that the client has sent together with it.
                    let name = Bytes::copy_from_slice(name);
                    self.listeners(table).add(name.clone(), listener.clone());
                    self.names(conn).insert(name);
                }
                self.confirm(word, Some(name), conn, out);
            }
        });
    }

    /// `UNSUBSCRIBE`, `PUNSUBSCRIBE` or `SUNSUBSCRIBE`: do not listen to the names in `request` any more, or to
    /// anything of this kind if there are none. `home` is this shard.
    fn unsubscribe(
        self,
        inbox: &coordinator::Inbox,
        home: usize,
        conn: &mut ConnState,
        listener: &Listener,
        request: &Request,
        out: &mut Vec<u8>,
    ) {
        let word = match self {
            Kind::Channels => "unsubscribe",
            Kind::Patterns => "punsubscribe",
            Kind::ShardChannels => "sunsubscribe",
        };
        change_listeners(inbox, home, |table| {
            // Some may have come while the connection was sending the ones before. After the confirmation the client does
            // not expect them, and without RESP3 it would take them for replies.
            listener.pass_on(usize::MAX, out, usize::MAX, conn);
            let names = match &request.args[1..] {
                [] => self.names(conn).iter().cloned().collect(),
                names => names.to_vec(),
            };
            if names.is_empty() {
                self.confirm(word, None, conn, out);
            }
            for name in names {
                self.names(conn).remove(&name);
                self.listeners(table).remove(&name, conn.id);
                self.confirm(word, Some(&name), conn, out);
            }
        });
    }

    /// Tell the client that it listens to `name` now, or does not any more, and to how many of them it does. As in
    /// Redis, channels and patterns are counted together. For a client a zero is the end of all its subscriptions.
    fn confirm(self, word: &str, name: Option<&Bytes>, conn: &ConnState, out: &mut Vec<u8>) {
        let count = match self {
            Kind::Channels | Kind::Patterns => conn.sub_channels.len() + conn.sub_patterns.len(),
            Kind::ShardChannels => conn.sub_shard_channels.len(),
        };
        let confirmation = Value::Push(vec![
            Value::bulk_str(word),
            name.map_or(Value::Null, |name| Value::bulk(name.clone())),
            Value::Integer(count as i64),
        ]);
        encode_into(out, &confirmation, conn.proto);
    }
}

/// What all shards know. Each of them has the clients of its own connections in its table, so the same name can be in the
/// tables of several ones.
impl Kind {
    /// Ask every shard about those that listen to something of this kind there.
    async fn ask_all<T: Send + 'static>(
        self,
        shards: Shards<'_>,
        ask: impl Fn(&Listeners) -> T + Clone + Send + 'static,
    ) -> Result<Vec<T>, ErrorReply> {
        let work = (0..shards.home.total).map(|shard| {
            let ask = ask.clone();
            let work = move |_: &mut Here<'_>| {
                let table = shard_pubsub();
                ask(self.listeners(&mut table.borrow_mut()))
            };
            (shard, LockSet::default(), work)
        });
        shards.on_each(work).await
    }

    /// The names that somebody listens to, or only those that fit `pattern`.
    async fn all_names(
        self,
        shards: Shards<'_>,
        pattern: Option<&Bytes>,
    ) -> Result<HashSet<Bytes>, ErrorReply> {
        let pattern = pattern.cloned();
        let ask = move |listeners: &Listeners| listeners.names(pattern.as_deref());
        let names = self.ask_all(shards, ask).await?;
        Ok(names.into_iter().flatten().collect())
    }

    /// `PUBSUB CHANNELS` or `SHARDCHANNELS`: the same as a list.
    async fn list(self, shards: Shards<'_>, pattern: Option<&Bytes>) -> Result<Value, ErrorReply> {
        let names = self.all_names(shards, pattern).await?;
        let names = names.into_iter().map(Value::bulk).collect();
        Ok(Value::Array(Some(names)))
    }

    /// `PUBSUB NUMSUB` or `SHARDNUMSUB`: each of `names`, and how many clients listen to it. They are in the reply as often
    /// as the client names them, but the shards are asked once.
    async fn count(self, shards: Shards<'_>, names: &[Bytes]) -> Result<Value, ErrorReply> {
        let keys = Keys::of(names);
        let different: Arc<[Bytes]> = keys.different.as_slice().into();
        let ask = move |listeners: &Listeners| -> Vec<i64> {
            let names = different.iter();
            names.map(|name| listeners.count(name)).collect()
        };
        let mut counts = vec![0; keys.different.len()];
        for counted in self.ask_all(shards, ask).await? {
            for (count, more) in counts.iter_mut().zip(counted) {
                *count += more;
            }
        }
        let mut reply = format!("*{}\r\n", 2 * names.len()).into_bytes();
        for (name, count) in names.iter().zip(keys.for_each_mention(&counts)) {
            encode_bulk_ref(&mut reply, name);
            reply.extend_from_slice(format!(":{count}\r\n").as_bytes());
        }
        Ok(Value::Encoded(reply.into()))
    }
}

/// `PUBSUB`: what the clients of this node listen to.
pub(crate) async fn handle_pubsub(
    ctx: &ServerContext,
    conn: &ConnState,
    inbox: &coordinator::Inbox,
    home: ShardId,
    request: &Request,
    out: &mut Vec<u8>,
) {
    let shards = Shards {
        ctx,
        home,
        inbox,
        db: conn.db,
    };
    let (sub, args) = split(request);
    let reply = match (sub.as_slice(), args) {
        (b"CHANNELS", [] | [_]) => Kind::Channels.list(shards, args.first()).await,
        (b"SHARDCHANNELS", [] | [_]) => Kind::ShardChannels.list(shards, args.first()).await,
        (b"NUMSUB", channels) => Kind::Channels.count(shards, channels).await,
        (b"SHARDNUMSUB", channels) => Kind::ShardChannels.count(shards, channels).await,
        (b"NUMPAT", []) => {
            let patterns = Kind::Patterns.all_names(shards, None).await;
            patterns.map(|patterns| Value::Integer(patterns.len() as i64))
        }
        (b"HELP", []) => Ok(pubsub_help()),
        (b"CHANNELS" | b"SHARDCHANNELS", _) => Err(syntax_error(request)),
        _ => Err(no_such(request)),
    };
    encode_into(out, &reply.unwrap_or_else(Value::error), conn.proto);
}

/// `PUBSUB HELP`, in the words of Redis.
fn pubsub_help() -> Value {
    let lines = [
        "CHANNELS [<pattern>]",
        "    Return the currently active channels matching a <pattern> (default: '*').",
        "NUMPAT",
        "    Return number of subscriptions to patterns.",
        "NUMSUB [<channel> ...]",
        "    Return the number of subscribers for the specified channels, excluding",
        "    pattern subscriptions(default: no channels).",
        "SHARDCHANNELS [<pattern>]",
        "    Return the currently active shard level channels matching a <pattern> (default: '*').",
        "SHARDNUMSUB [<shardchannel> ...]",
        "    Return the number of subscribers for the specified shard level channel(s)",
    ];
    help("PUBSUB", &lines)
}

/// `PUBLISH channel message`, or `SPUBLISH` for a sharded channel. `verb` says which of them it is: see
/// [`coordinator::fan_out_publish`]. The reply is how many clients of this node get the message. In a cluster, a `PUBLISH` is
/// for those of the other nodes as well ([`crate::replication::messages`]), but nobody waits until they have got it.
pub(crate) async fn handle_publish(
    ctx: &ServerContext,
    verb: &'static [u8],
    conn: &ConnState,
    inbox: &coordinator::Inbox,
    home: ShardId,
    request: &Request,
    out: &mut Vec<u8>,
) {
    let [channel, message] = [&request.args[1], &request.args[2]];
    if verb == ICPUBLISH {
        messages::pass_on(ctx, inbox, channel, message);
    }
    let count = coordinator::fan_out_publish(inbox, verb, channel, message, home.index).await;
    encode_into(out, &Value::Integer(count), conn.proto);
}

/// The PING reply for a connection in SUBSCRIBE mode under RESP2 (SERVER_PUSH.md #20).
/// Redis replies a 2-element ARRAY `["pong", ""]` (or `["pong", <arg>]`) rather than the usual
/// `+PONG` simple string while subscribed, so a client multiplexing pushes and replies can tell
/// the PONG apart from a pushed message. RESP3 and non-subscriber PING are unchanged (handled by
/// the normal `cmd_ping` dispatch arm). The reply is a plain `Array` (NOT a push frame): Redis
/// sends it as a normal multi-bulk reply.
fn ping_subscribed_reply(request: &Request) -> Value {
    let second = request
        .args
        .get(1)
        .map_or_else(|| bytes::Bytes::from_static(b""), bytes::Bytes::clone);
    Value::Array(Some(vec![Value::bulk_str("pong"), Value::bulk(second)]))
}

/// `conn` does not listen to anything any more. This is only about the table of its shard, `home`: the connection is
/// about to end, or a `RESET` does the rest.
pub(crate) fn deregister_all_subscriptions(
    conn: &ConnState,
    inbox: &coordinator::Inbox,
    home: usize,
) {
    if !conn.is_subscriber() {
        return;
    }
    change_listeners(inbox, home, |table| {
        for (names, listeners) in [
            (&conn.sub_channels, &mut table.channels),
            (&conn.sub_patterns, &mut table.patterns),
            (&conn.sub_shard_channels, &mut table.shard_channels),
        ] {
            for name in names {
                listeners.remove(name, conn.id);
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::build_inboxes;
    use crate::test_shard::{Client, on_a_shard, request};
    use crate::test_support::{PRIMARY, REPLICA, one_of_two, one_of_two_with_raft};
    use ironcache_config::{Config, RuntimeConfig};
    use ironcache_observe::{ClientHandle, ShardCounters};
    use ironcache_server::EXPIRE_CYCLE_INTERVAL;
    use tokio::time::sleep;

    /// The slot of `a`, and those of the other names.
    const A: u16 = 15495;
    const B: u16 = 3300;
    const C: u16 = 7365;

    async fn says(client: &mut Client, command: &str, words: usize) -> String {
        client.send(command).await;
        client.words(words).await
    }

    /// All who listen to one have to be at the same node, or they would not hear each other. The other channels can be
    /// anywhere.
    #[test]
    fn a_sharded_channel_is_at_the_node_with_its_slot() {
        const ELSEWHERE: &str = "-MOVED 3300 10.0.0.5:7005";
        const NOWHERE: &str = "-CLUSTERDOWN Hash slot not served";
        const SEVERAL: &str = "-CROSSSLOT Keys in request don't hash to the same slot";

        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let map = ctx.cluster.clone().unwrap();
            map.give_slots(&[B], REPLICA).unwrap();
            map.del_slots(&[C]).unwrap();
            let inbox = build_inboxes(1).0;
            let mut client = Client::connect(&ctx, &inbox).await;
            for (command, expected) in [
                ("SSUBSCRIBE b", ELSEWHERE),
                ("SUNSUBSCRIBE b", ELSEWHERE),
                ("SPUBLISH b x", ELSEWHERE),
                ("SSUBSCRIBE c", NOWHERE),
                ("SPUBLISH c x", NOWHERE),
                ("SSUBSCRIBE a b", SEVERAL),
                ("SUNSUBSCRIBE b a", SEVERAL),
                ("SPUBLISH a x", ":0"),
                ("PUBLISH b x", ":0"),
            ] {
                assert_eq!(client.ask(command).await, expected, "{command}");
            }

            let mut listener = Client::connect(&ctx, &inbox).await;
            let said = says(&mut listener, "SSUBSCRIBE a {a}2", 6).await;
            assert_eq!(said, "ssubscribe a :1 ssubscribe {a}2 :2");
            let said = says(&mut listener, "SUBSCRIBE a b", 6).await;
            assert_eq!(said, "subscribe a :1 subscribe b :2");
            assert_eq!(client.ask("SPUBLISH a one").await, ":1");
            assert_eq!(listener.words(3).await, "smessage a one");
            assert_eq!(client.ask("PUBLISH b two").await, ":1");
            assert_eq!(listener.words(3).await, "message b two");
            assert_eq!(listener.ask("SUNSUBSCRIBE b").await, ELSEWHERE);
            let said = says(&mut listener, "SUNSUBSCRIBE a", 3).await;
            assert_eq!(said, "sunsubscribe a :1");
            for (gone, words) in [("{a}2 ", 3), ("", 2)] {
                let said = says(&mut listener, "SUNSUBSCRIBE", words).await;
                assert_eq!(said, format!("sunsubscribe {gone}:0"));
            }
        });
    }

    /// Some of it has already happened when the client hears that a command in the middle belongs to another node. So it
    /// hears of that before.
    #[test]
    fn a_transaction_only_publishes_what_belongs_here() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let map = ctx.cluster.clone().unwrap();
            map.give_slots(&[B], REPLICA).unwrap();
            let inbox = build_inboxes(1).0;
            let mut listener = Client::connect(&ctx, &inbox).await;
            says(&mut listener, "SSUBSCRIBE a", 3).await;
            says(&mut listener, "SUBSCRIBE b", 3).await;
            let mut client = Client::connect(&ctx, &inbox).await;
            for (command, expected) in [
                ("MULTI", "+OK"),
                ("SPUBLISH a one", "+QUEUED"),
                ("PUBLISH b two", "+QUEUED"),
                ("EXEC", "*2"),
            ] {
                assert_eq!(client.ask(command).await, expected, "{command}");
            }
            assert_eq!(client.words(2).await, ":1 :1");
            assert_eq!(listener.words(6).await, "smessage a one message b two");

            for (command, expected) in [
                ("MULTI", "+OK"),
                ("SPUBLISH a three", "+QUEUED"),
                ("SPUBLISH b x", "-MOVED 3300 10.0.0.5:7005"),
                (
                    "EXEC",
                    "-EXECABORT Transaction discarded because of previous errors.",
                ),
                ("MULTI", "+OK"),
                ("SPUBLISH a four", "+QUEUED"),
            ] {
                assert_eq!(client.ask(command).await, expected, "{command}");
            }
            map.give_slots(&[A], REPLICA).unwrap();
            assert_eq!(client.ask("EXEC").await, "-MOVED 15495 10.0.0.5:7005");
            assert_eq!(client.ask("PUBLISH b five").await, ":1");
            let mut heard = listener.words(3).await;
            if heard == "sunsubscribe a :0" {
                heard = listener.words(3).await;
            }
            assert_eq!(heard, "message b five");
        });
    }

    /// It does not hear of what is published at its primary. (In Redis it does.)
    #[test]
    fn a_replica_has_no_sharded_channels() {
        on_a_shard(one_of_two(REPLICA), |ctx| async move {
            let inbox = build_inboxes(1).0;
            let mut client = Client::connect(&ctx, &inbox).await;
            assert_eq!(client.ask("READONLY").await, "+OK");
            for command in ["SSUBSCRIBE a", "SUNSUBSCRIBE a", "SPUBLISH a x"] {
                let reply = client.ask(command).await;
                assert_eq!(reply, "-MOVED 15495 10.0.0.1:7001", "{command}");
            }
            assert_eq!(client.ask("PUBLISH a x").await, ":0");
            assert_eq!(says(&mut client, "SUBSCRIBE a", 3).await, "subscribe a :1");
        });
    }

    /// As in Redis. Nobody keeps a message, so another node that takes the place of this one can't lack it later.
    #[test]
    fn a_node_that_is_cut_off_still_has_its_sharded_channels() {
        let (ctx, raft) = one_of_two_with_raft(PRIMARY);
        on_a_shard(ctx, |ctx| async move {
            let inbox = build_inboxes(1).0;
            raft.cut_off_for_test(true);
            let mut client = Client::connect(&ctx, &inbox).await;
            let mut listener = Client::connect(&ctx, &inbox).await;
            assert_eq!(
                client.ask("GET a").await,
                "-CLUSTERDOWN The cluster is down"
            );
            assert_eq!(
                says(&mut listener, "SSUBSCRIBE a", 3).await,
                "ssubscribe a :1"
            );
            assert_eq!(client.ask("SPUBLISH a x").await, ":1");
            assert_eq!(client.ask("MULTI").await, "+OK");
            assert_eq!(client.ask("SPUBLISH a y").await, "+QUEUED");
            assert_eq!(client.ask("EXEC").await, "*1");
            assert_eq!(client.reply().await, ":1");
            assert_eq!(listener.words(6).await, "smessage a x smessage a y");
        });
    }

    /// The client has not been told yet that a channel is gone. It gets one confirmation for each, and the last one says
    /// that there is nothing left.
    #[test]
    fn a_channel_that_is_gone_is_not_left_once_more() {
        for (command, expected) in [
            ("SUNSUBSCRIBE", "sunsubscribe a 1 sunsubscribe b 0"),
            ("SUNSUBSCRIBE b", "sunsubscribe a 1 sunsubscribe b 0"),
        ] {
            let client = Arc::new(ClientHandle::new(1, String::new(), String::new(), 7, 0));
            let runtime = RuntimeConfig::from_config(&Config::default());
            let listener = Listener::new(client, runtime, ShardCounters::default());
            let mut conn =
                ConnState::new(1, ProtoVersion::Resp2, false, String::new(), String::new());
            let inbox = build_inboxes(1).0;
            let mut out = Vec::new();
            let subscribe = request("SSUBSCRIBE a b");
            Kind::ShardChannels.subscribe(&inbox, 0, &mut conn, &listener, &subscribe, &mut out);
            out.clear();
            change_listeners(&inbox, 0, |table| table.let_go(|slot| slot != A));

            let request = request(command);
            Kind::ShardChannels.unsubscribe(&inbox, 0, &mut conn, &listener, &request, &mut out);
            let said = String::from_utf8(out).unwrap();
            let words = said
                .split("\r\n")
                .filter(|line| !line.starts_with(['*', '$']));
            let said = words.collect::<Vec<_>>().join(" ").replace(':', "");
            assert_eq!(said.trim_end(), expected, "{command}");
            assert!(!conn.is_subscriber());
        }
    }

    /// Somebody moves slots by hand, in a cluster whose nodes do not decide together.
    #[test]
    fn clients_hear_it_if_a_slot_goes() {
        on_a_shard(one_of_two(PRIMARY), |ctx| async move {
            let inbox = build_inboxes(1).0;
            let mut listener = Client::connect(&ctx, &inbox).await;
            for (at, name) in ["a", "b", "{b}2"].iter().enumerate() {
                let said = says(&mut listener, &format!("SSUBSCRIBE {name}"), 3).await;
                assert_eq!(said, format!("ssubscribe {name} :{}", at + 1));
            }
            let mut waiting = Client::connect(&ctx, &inbox).await;
            waiting.send("BLPOP a 0").await;
            let mut copies = Client::with_copies(&ctx, &inbox).await;
            for key in ["a", "b"] {
                assert_eq!(copies.ask(&format!("EXISTS {key}")).await, ":0");
            }

            // None of them has to do with these.
            let mut operator = Client::connect(&ctx, &inbox).await;
            for command in [
                format!("CLUSTER SETSLOT {A} MIGRATING {REPLICA}"),
                format!("CLUSTER SETSLOT 5 NODE {REPLICA}"),
                "CLUSTER DELSLOTS 6 7".to_owned(),
            ] {
                assert_eq!(operator.ask(&command).await, "+OK", "{command}");
            }
            sleep(3 * EXPIRE_CYCLE_INTERVAL).await;
            for client in [&listener, &waiting, &copies] {
                assert!(client.has_to_wait().await);
            }

            let command = format!("CLUSTER SETSLOT {A} NODE {REPLICA}");
            assert_eq!(operator.ask(&command).await, "+OK");
            assert_eq!(listener.words(3).await, "sunsubscribe a :2");
            assert_eq!(waiting.reply().await, "-MOVED 15495 10.0.0.5:7005");
            assert_eq!(copies.has_to_forget().await, "a");

            assert_eq!(operator.ask("MULTI").await, "+OK");
            let command = format!("CLUSTER DELSLOTS {B}");
            assert_eq!(operator.ask(&command).await, "+QUEUED");
            assert_eq!(operator.ask("EXEC").await, "*1");
            let gone = listener.words(6).await;
            let in_any_order = [
                "sunsubscribe b :1 sunsubscribe {b}2 :0",
                "sunsubscribe {b}2 :1 sunsubscribe b :0",
            ];
            assert!(in_any_order.contains(&gone.as_str()), "{gone}");
            assert_eq!(copies.has_to_forget().await, "b");
            // It does not listen to anything any more. Otherwise this would be a list.
            assert_eq!(listener.ask("PING").await, "+PONG");
            sleep(3 * EXPIRE_CYCLE_INTERVAL).await;
            for client in [&listener, &copies] {
                assert!(client.has_to_wait().await);
            }
        });
    }
}
