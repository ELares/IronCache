// SPDX-License-Identifier: MIT OR Apache-2.0
//! `CLIENT TRACKING` from the side of the connection (CLIENT_TRACKING.md): it tells all shards how the keys
//! of its client are tracked ([`tell_shards`]), and passes on to the client what they have to say
//! ([`add_mail`]). What a shard does is in [`ironcache_server::tracking`].

use super::encode_into;
use crate::coordinator::{Inbox, ShardWork};
use bytes::Bytes;
use ironcache_observe::clients::{Mail, Notice};
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ConnState, ProtoVersion, Value, acl_resolve_if_stale};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::sync::oneshot;

/// The command that has just run has changed how the client is tracked. This shard knows
/// ([`ConnState::track`]). Tell the others, before the client gets its reply or runs another command.
pub(crate) async fn tell_shards(home: ShardId, inbox: &Inbox, conn: &mut ConnState) {
    conn.tracking_changed = false;
    let mut told = Vec::with_capacity(home.total);
    for shard in (0..home.total).filter(|&shard| shard != home.index) {
        let (done, is_done) = oneshot::channel();
        let track = ShardWork::Track {
            client: Arc::clone(&conn.client),
            tracking: conn.tracking.clone(),
            done,
        };
        // If the shard is gone, so is the sending end of its answer.
        let _ = inbox[shard].send(track).await;
        told.push(is_done);
    }
    for is_done in told {
        let _ = is_done.await;
    }
}

/// The connection is about to be closed: no shard has to track anything for its client any more.
pub(crate) async fn stop_tracking(home: ShardId, inbox: &Inbox, conn: &mut ConnState) {
    conn.track(None);
    if conn.tracking_changed {
        tell_shards(home, inbox, conn).await;
    }
}

/// Put what the shards have told the client behind the replies in `out`. `false` if the client must not
/// have it, because its user is gone. The connection has to be closed then.
pub(crate) fn add_mail(ctx: &ServerContext, conn: &mut ConnState, out: &mut Vec<u8>) -> bool {
    let allowed = acl_resolve_if_stale(ctx, conn);
    if allowed {
        render_mail(conn, out);
    }
    allowed
}

/// Without RESP3, a client can only be told something between its replies while it is subscribed to
/// something. So it hears nothing of its own keys, and has to have the messages go to another connection
/// (`REDIRECT`). They look as if they had been published there on this channel.
const CHANNEL: &str = "__redis__:invalidate";

fn render_mail(conn: &mut ConnState, out: &mut Vec<u8>) {
    let has_pushes = conn.proto == ProtoVersion::Resp3;
    let mut mail = conn.client.take_mail().into_iter().peekable();
    while let Some(Mail { notice, redirected }) = mail.next() {
        let keys = match notice {
            Notice::Key(key) => Some(BTreeSet::from([key])),
            Notice::Broadcast(key) => {
                // What has changed in a row goes into one message.
                let belongs = |next: &Mail| {
                    next.redirected == redirected && matches!(next.notice, Notice::Broadcast(_))
                };
                let mut keys = BTreeSet::from([key]);
                while let Some(Mail {
                    notice: Notice::Broadcast(key),
                    ..
                }) = mail.next_if(belongs)
                {
                    keys.insert(key);
                }
                Some(keys)
            }
            Notice::All => None,
            Notice::RedirectIsGone(id) => {
                if redirect_is_gone(conn, id) && has_pushes {
                    let message = [
                        Value::bulk_str("tracking-redir-broken"),
                        Value::Integer(id as i64),
                    ];
                    encode_into(out, &Value::Push(message.into()), conn.proto);
                }
                continue;
            }
        };
        let hears = if redirected {
            has_pushes || conn.is_subscriber()
        } else {
            // It may have switched it off in the meantime.
            has_pushes && conn.tracking.is_some()
        };
        if hears {
            encode_into(out, &invalidate(has_pushes, keys), conn.proto);
        }
    }
}

/// The client `id`, which was to be told instead of this one, is gone. Take note of that, unless it is
/// somebody else by now.
fn redirect_is_gone(conn: &mut ConnState, id: u64) -> bool {
    let Some(tracking) = conn.tracking.as_deref_mut() else {
        return false;
    };
    let target = tracking.redirect.as_ref();
    let is_gone = target.is_some_and(|target| target.id == id);
    tracking.redirect_is_gone |= is_gone;
    is_gone
}

/// The message that says that the copies of `keys` may be out of date, or without `keys` all copies.
fn invalidate(has_pushes: bool, keys: Option<BTreeSet<Bytes>>) -> Value {
    let keys = keys.map_or(Value::Null, |keys| {
        Value::Array(Some(keys.into_iter().map(Value::bulk).collect()))
    });
    Value::Push(if has_pushes {
        vec![Value::bulk_str("invalidate"), keys]
    } else {
        vec![Value::bulk_str("message"), Value::bulk_str(CHANNEL), keys]
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_observe::ClientHandle;
    use ironcache_server::tracking::Tracking;

    fn connect(id: u64, proto: ProtoVersion) -> ConnState {
        ConnState::new(id, proto, false, String::new(), String::new())
    }

    fn redirected_to(target: &Arc<ClientHandle>) -> Option<Tracking> {
        Some(Tracking {
            redirect: Some(Arc::clone(target)),
            ..Tracking::default()
        })
    }

    fn key(name: &'static str) -> Notice {
        Notice::Key(Bytes::from_static(name.as_bytes()))
    }

    fn broadcast(name: &'static str) -> Notice {
        Notice::Broadcast(Bytes::from_static(name.as_bytes()))
    }

    /// What the client is sent, with a space for each line end.
    fn hears(conn: &mut ConnState) -> String {
        let mut out = Vec::new();
        render_mail(conn, &mut out);
        let text = String::from_utf8(out).unwrap().replace("\r\n", " ");
        text.trim_end().to_owned()
    }

    #[test]
    fn a_client_hears_of_its_keys_while_they_are_tracked() {
        let mut conn = connect(1, ProtoVersion::Resp3);
        conn.track(Some(Tracking::default()));
        conn.client.tell(key("b"), false);
        conn.client.tell(key("a"), false);
        conn.client.tell(Notice::All, false);
        assert_eq!(
            hears(&mut conn),
            ">2 $10 invalidate *1 $1 b >2 $10 invalidate *1 $1 a >2 $10 invalidate _"
        );
        assert_eq!(hears(&mut conn), "", "only once");

        conn.client.tell(key("a"), false);
        conn.track(None);
        assert_eq!(hears(&mut conn), "");
        assert!(!conn.client.has_mail());
    }

    #[test]
    fn what_a_client_listens_for_comes_in_one_message() {
        let mut conn = connect(1, ProtoVersion::Resp3);
        conn.track(Some(Tracking::default()));
        for name in ["b", "a", "b"] {
            conn.client.tell(broadcast(name), false);
        }
        conn.client.tell(broadcast("c"), true);
        conn.client.tell(Notice::All, true);
        conn.client.tell(broadcast("d"), true);
        assert_eq!(
            hears(&mut conn),
            ">2 $10 invalidate *2 $1 a $1 b >2 $10 invalidate *1 $1 c >2 $10 invalidate _ \
             >2 $10 invalidate *1 $1 d"
        );
    }

    #[test]
    fn without_resp3_only_a_subscriber_hears_and_only_for_others() {
        let mut conn = connect(1, ProtoVersion::Resp2);
        conn.track(Some(Tracking::default()));
        conn.client.tell(key("a"), false);
        conn.client.tell(key("b"), true);
        assert_eq!(hears(&mut conn), "");

        conn.sub_channels.insert(Bytes::from_static(b"news"));
        conn.client.tell(key("a"), false);
        conn.client.tell(key("b"), true);
        conn.client.tell(Notice::All, true);
        assert_eq!(
            hears(&mut conn),
            "*3 $7 message $20 __redis__:invalidate *1 $1 b \
             *3 $7 message $20 __redis__:invalidate $-1"
        );
    }

    #[test]
    fn a_client_is_told_that_the_other_one_is_gone() {
        let target = Arc::clone(&connect(7, ProtoVersion::Resp3).client);
        let mut conn = connect(1, ProtoVersion::Resp3);
        let is_gone = |conn: &ConnState| conn.tracking.as_ref().unwrap().redirect_is_gone;

        conn.track(redirected_to(&target));
        conn.client.tell(Notice::RedirectIsGone(6), false);
        assert_eq!(hears(&mut conn), "", "that was another one");
        assert!(!is_gone(&conn));
        for _ in 0..2 {
            conn.client.tell(Notice::RedirectIsGone(7), false);
            assert_eq!(hears(&mut conn), ">2 $21 tracking-redir-broken :7");
            assert!(is_gone(&conn));
        }

        conn.track(redirected_to(&target));
        conn.proto = ProtoVersion::Resp2;
        conn.client.tell(Notice::RedirectIsGone(7), false);
        assert_eq!(hears(&mut conn), "");
        assert!(is_gone(&conn), "it can still ask");
    }
}
