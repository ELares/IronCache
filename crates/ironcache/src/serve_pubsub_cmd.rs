// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands of Pub/Sub (SERVER_PUSH.md): `SUBSCRIBE` and its relatives, `PUBLISH`, `SPUBLISH`, `PUBSUB`, and the
//! `PING` of a client that listens. They are here in the serve layer and not in the dispatcher, because they need
//! what only the connection has ([`Listener`]), the table of its shard ([`ShardPubSub`]), or the other shards.

use super::{ShardState, encode_into, shard_pubsub};
use crate::coordinator;
use crate::keyspace_events::change_listeners;
use crate::locks::LockSet;
use crate::pubsub::{Listener, Listeners, ShardPubSub};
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
        b"SSUBSCRIBE" => Kind::ShardChannels.subscribe(inbox, here, conn, listener, request, out),
        b"UNSUBSCRIBE" => Kind::Channels.unsubscribe(inbox, here, conn, listener, request, out),
        b"PUNSUBSCRIBE" => Kind::Patterns.unsubscribe(inbox, here, conn, listener, request, out),
        b"SUNSUBSCRIBE" => {
            Kind::ShardChannels.unsubscribe(inbox, here, conn, listener, request, out);
        }
        // The next three ask other shards.
        b"PUBSUB" => handle_pubsub(ctx, conn, inbox, home, request, out).await,
        b"PUBLISH" => handle_publish(ICPUBLISH, conn, inbox, home, request, out).await,
        b"SPUBLISH" => handle_publish(ICSPUBLISH, conn, inbox, home, request, out).await,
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
        let names = match &request.args[1..] {
            [] => self.names(conn).iter().cloned().collect(),
            names => names.to_vec(),
        };
        change_listeners(inbox, home, |table| {
            // Some may have come while the connection was sending the ones before. After the confirmation the client does
            // not expect them, and without RESP3 it would take them for replies.
            listener.pass_on(usize::MAX, out, usize::MAX, conn.proto);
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

/// `PUBLISH channel message`, or `SPUBLISH` for a sharded channel. The reply is how many clients get the message. `verb`
/// says which of them it is: see [`coordinator::fan_out_publish`].
pub(crate) async fn handle_publish(
    verb: &'static [u8],
    conn: &ConnState,
    inbox: &coordinator::Inbox,
    home: ShardId,
    request: &Request,
    out: &mut Vec<u8>,
) {
    let [channel, message] = [&request.args[1], &request.args[2]];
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
