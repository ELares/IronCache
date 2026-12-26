// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a connection waits: for its client to send a command ([`ClientSide::idle`]), or to take the replies
//! ([`ClientSide::send`]), for the end of a `CLIENT PAUSE` ([`ClientSide::until_unpaused`]), or for what a
//! blocking command wants ([`super::Parked`]).
//!
//! Whatever it waits for, it notices at once when the client leaves or must not stay any longer
//! ([`has_ended`]), and what others have for the client gets sent (SERVER_PUSH.md). Nothing here looks
//! again every now and then: who changes something nudges the connection ([`ClientHandle::nudge`]).

use super::serve_input::{Input, SMALL};
use super::{ShardState, add_mail, ascii_upper, encode_into};
use crate::connection::{Connection, LargeValues};
use crate::pubsub::{ServerPush, ShedSignal};
use ironcache_env::{Clock, SystemEnv};
use ironcache_observe::ClientHandle;
use ironcache_observe::clients::{Buffers, Nudges, Unblock};
use ironcache_runtime::{Meanwhile, Runtime, TokioRuntime};
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{
    ConnState, Request, acl_resolve_if_stale, is_logged_out, request_is_write_for_pause,
};
use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::mpsc;

/// What happens to a connection that waits.
pub(crate) enum Event {
    /// The client has sent something. It does not have to be a complete command.
    Input,
    /// Somebody has a message for the client.
    Push(ServerPush),
    /// There is something in the client's mailbox: keys have changed that it wants to hear of.
    Mail,
    /// Something has changed. It is time to look again at whatever the connection waits for.
    Nudge,
    /// It must not wait any longer.
    End(End),
}

/// Why a connection must not wait any longer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum End {
    /// It has to be closed.
    Close,
    /// `CLIENT UNBLOCK`: this is how the blocking command ends that the client waits in.
    Unblocked(Unblock),
}

/// The side of a connection where the client is.
pub(crate) struct ClientSide<'a, C> {
    pub(crate) ctx: &'a ServerContext,
    pub(crate) env: &'a Rc<RefCell<SystemEnv>>,
    pub(crate) state_rc: &'a Rc<RefCell<ShardState>>,
    pub(crate) stream: &'a mut C,
    pub(crate) conn: &'a mut ConnState,
    /// The handle in `conn`.
    pub(crate) client: &'a ClientHandle,
    pub(crate) nudges: &'a mut Nudges,
    /// What others have for the client.
    pub(crate) pushes: &'a mut mpsc::Receiver<ServerPush>,
    /// Whether that was too much for it.
    pub(crate) shed: &'a ShedSignal,
    /// Whether the server is about to stop.
    pub(crate) shutdown: &'a AtomicBool,
    /// What the client sends.
    pub(crate) input: &'a mut Input,
    /// What the client is sent next. It is empty while the connection waits for something else.
    pub(crate) out: &'a mut Vec<u8>,
}

impl<C: Connection> ClientSide<'_, C> {
    /// Wait until there is a complete command, if there is none yet. `false` if the connection has to be
    /// closed.
    pub(crate) async fn idle(&mut self) -> bool {
        while !self.input.is_ready() {
            let event = self.event().await;
            if self.is_the_end(event).await.is_some() {
                return false;
            }
        }
        // A client that never lets us wait has to go for the same reasons.
        has_ended(self.ctx, self.env, self.conn, self.shed, self.shutdown).is_none()
    }

    /// Wait until no `CLIENT PAUSE` holds up `request` any more. `false` if the connection has to be closed
    /// instead, because the client has left, for example. The command must not run then.
    pub(crate) async fn until_unpaused(&mut self, request: &Request) -> bool {
        let _held_up = self.client.held_up();
        let rt = TokioRuntime::new();
        while let Some(left) = held_up_for(self.ctx, self.env, self.conn, request) {
            let event = tokio::select! {
                event = self.event() => event,
                () = rt.timer(left) => Event::Nudge,
            };
            if self.is_the_end(event).await.is_some() {
                return false;
            }
        }
        true
    }

    /// Wait until something happens. This can be given up at any time.
    pub(crate) async fn event(&mut self) -> Event {
        if let Some(end) = has_ended(self.ctx, self.env, self.conn, self.shed, self.shutdown) {
            return Event::End(end);
        }
        if self.client.has_mail() {
            return Event::Mail;
        }
        if self.out.capacity() > SMALL {
            // This may take long, and most clients never need it again.
            *self.out = Vec::new();
            self.publish_buffers();
        }
        let listens = self.conn.is_subscriber();
        // What the client sends comes first, so that a flood of messages cannot keep it from leaving its
        // channels. Nor can it keep messages back by sending all the time: they go along with the replies.
        tokio::select! {
            biased;
            received = self.stream.receive(&mut self.input.more) => match received {
                Ok(bytes) if self.has_arrived(bytes) => Event::Input,
                _ => Event::End(End::Close),
            },
            push = self.pushes.recv(), if listens => push.map_or(Event::End(End::Close), Event::Push),
            () = woken(self.ctx, self.env, self.conn, self.nudges, self.shed) => Event::Nudge,
        }
    }

    /// What every wait does about an event: it passes on what others have for the client. Returns how the
    /// wait ends if that is what the event was about.
    pub(crate) async fn is_the_end(&mut self, event: Event) -> Option<End> {
        let first = match event {
            Event::Input => {
                self.publish_buffers();
                return None;
            }
            Event::Nudge => return None,
            Event::Push(push) => Some(push),
            Event::Mail => None,
            Event::End(end) => return Some(end),
        };
        (!self.pass_on(first).await).then_some(End::Close)
    }

    /// Send `first` to the client, together with what else there is for it by now. `false` if the
    /// connection has to be closed.
    async fn pass_on(&mut self, first: Option<ServerPush>) -> bool {
        first.is_none_or(|first| add_push(self.ctx, self.conn, &first, self.out))
            && add_news(self.ctx, self.conn, self.pushes, self.out)
            && self.send(LargeValues::default()).await
    }

    /// Send what is in `out`, together with `large`, and leave it empty. Before that, tell the other clients
    /// what this one is doing. `false` if the connection has to be closed: it is broken, or it must not stay
    /// any longer ([`must_go`]).
    ///
    /// It is closed as well if the client would hear of a write now, and another node may have taken the place of this one
    /// since then, perhaps without that write. A machine that stands still for a while does not notice it. So nothing is
    /// sent then, as if this node had crashed, and the client knows that it does not know. If that happens while a long
    /// reply is on its way, the rest of it is not sent any more.
    ///
    /// A client may send any number of commands before it reads the first reply. So what it sends in the
    /// meantime is taken in. If it does not read at all, `timeout` counts.
    pub(crate) async fn send(&mut self, large: LargeValues) -> bool {
        self.input.shrink();
        self.conn.publish();
        let buffers = self.buffers();
        self.client.publish_buffers(buffers);
        // Around each large value there is something in `out`, too.
        if self.out.is_empty() {
            return true;
        }
        let (client, env) = (self.client, self.env);
        let bytes = self.out.len() + large.bytes();
        client.sends(bytes);
        let touch = || client.touch(env.borrow().now().as_millis());
        // That can become a lot. Whoever looks for the client that takes up the memory has to find it.
        let arrived = Cell::new(0);
        let has_arrived = |bytes: usize| {
            touch();
            arrived.set(arrived.get() + bytes as u64);
            let qbuf = buffers.qbuf + arrived.get();
            client.publish_buffers(Buffers { qbuf, ..buffers });
        };
        let limit = input_limit(self.ctx, self.conn);
        let meanwhile = Meanwhile {
            limit: self.input.limit_of_more(limit),
            input: &mut self.input.more,
            taken: &touch,
            arrived: &has_arrived,
        };
        let out = std::mem::take(self.out);
        let (ctx, wrote_as) = (self.ctx, self.conn.wrote_as.take());
        let may_be_lost = || wrote_as.is_some_and(|role| !ctx.still_has_role(role));
        let sent = {
            let mut all = pin!(self.stream.send(out, large, meanwhile));
            // This look has to be the last thing before the next part of the replies is gone.
            let mut sending = poll_fn(|cx| {
                if may_be_lost() {
                    return Poll::Ready(Err(io::ErrorKind::ConnectionAborted.into()));
                }
                all.as_mut().poll(cx)
            });
            let mut is_slow = false;
            loop {
                let must_look = async {
                    if !std::mem::replace(&mut is_slow, true) {
                        // It is only now that we wait for the client. It may have waited for us before.
                        touch();
                    }
                    woken(self.ctx, env, self.conn, self.nudges, self.shed).await;
                };
                tokio::select! {
                    biased;
                    sent = &mut sending => break sent,
                    () = must_look => {}
                }
                if must_go(self.ctx, env, self.conn, self.shed, self.shutdown) {
                    return false;
                }
            }
        };
        let Ok(out) = sent else { return false };
        *self.out = out;
        client.sends(0);
        // #527: net output, and net input.
        let counters = &self.state_rc.borrow().counters;
        counters.on_net_output(bytes as u64);
        if arrived.get() > 0 {
            counters.on_net_input(arrived.get());
        }
        true
    }

    /// Take note that the client has sent `bytes`. `false` if the connection has to be closed, because there
    /// is nothing (the client has gone away), or because now there is more than it may send in advance.
    fn has_arrived(&self, bytes: usize) -> bool {
        // #527: net input.
        self.state_rc.borrow().counters.on_net_input(bytes as u64);
        self.client.touch(self.env.borrow().now().as_millis());
        bytes > 0 && self.input.len() <= input_limit(self.ctx, self.conn)
    }

    /// Tell the other clients how full the buffers of this one are.
    fn publish_buffers(&self) {
        self.client.publish_buffers(self.buffers());
    }

    fn buffers(&self) -> Buffers {
        Buffers {
            qbuf: self.input.len() as u64,
            qbuf_free: self.input.spare() as u64,
            rbs: self.out.capacity() as u64,
            rbp: self.out.len() as u64,
        }
    }
}

/// How much may be there of what a client has sent and what has not run yet (#528). Until it has logged in,
/// that is not much, as in Redis.
fn input_limit(ctx: &ServerContext, conn: &ConnState) -> usize {
    const LOGGED_OUT: usize = 1024 * 1024;
    let limit = match ctx.runtime.query_buffer_limit() {
        0 => usize::MAX,
        limit => usize::try_from(limit).unwrap_or(usize::MAX),
    };
    if is_logged_out(ctx, conn) {
        limit.min(LOGGED_OUT)
    } else {
        limit
    }
}

/// Put `push` behind what is in `out`. `false` if the client must not have it, because its user or a right
/// of that user is gone. The connection has to be closed then. Redis does the same, and does not send what
/// it has for the client either.
fn add_push(
    ctx: &ServerContext,
    conn: &mut ConnState,
    push: &ServerPush,
    out: &mut Vec<u8>,
) -> bool {
    // This is looked at for each message (a relaxed load). One that was sent after the rights have changed
    // comes after the change here, too.
    let allowed = acl_resolve_if_stale(ctx, conn);
    if allowed {
        encode_into(out, &push.render(conn.proto), conn.proto);
    }
    allowed
}

/// Put what others have for the client by now behind the replies in `out`: messages, and which keys have
/// changed. Returns the same as [`add_push`].
///
/// This is done before each command runs. So the client gets a message before the reply to an
/// `UNSUBSCRIBE` that came later, and after the reply to a `GET` whose value it is about.
///
/// For most clients there is never anything. Then this is a look at whether they are subscribed to
/// something, and a relaxed load.
pub(crate) fn add_news(
    ctx: &ServerContext,
    conn: &mut ConnState,
    pushes: &mut mpsc::Receiver<ServerPush>,
    out: &mut Vec<u8>,
) -> bool {
    (!conn.is_subscriber() || add_pushes(ctx, conn, pushes, out))
        && (!conn.client.has_mail() || add_mail(ctx, conn, out))
}

fn add_pushes(
    ctx: &ServerContext,
    conn: &mut ConnState,
    pushes: &mut mpsc::Receiver<ServerPush>,
    out: &mut Vec<u8>,
) -> bool {
    // Not more than there are now. Others may add to them as fast as this takes them.
    for _ in 0..pushes.len() {
        let Ok(push) = pushes.try_recv() else { break };
        if !add_push(ctx, conn, &push, out) {
            return false;
        }
    }
    true
}

/// Whether a connection must not wait any longer, for whatever it is. It has to be closed if the user of the
/// client is gone, too.
fn has_ended(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &mut ConnState,
    shed: &ShedSignal,
    shutdown: &AtomicBool,
) -> Option<End> {
    if !acl_resolve_if_stale(ctx, conn) || must_go(ctx, env, conn, shed, shutdown) {
        return Some(End::Close);
    }
    conn.client.unblocked().map(End::Unblocked)
}

/// Whether a connection has to be closed, also if the client has not got all replies yet: somebody has killed
/// it, it has been idle for too long, or it listens but did not keep up. That the server is about to stop is
/// only a reason if the client listens, or waits for something that may never come. One that sends commands
/// may go on until the very end.
///
/// That its user is gone is not among these. It may have deleted that itself, and it gets the reply to that.
fn must_go(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &ConnState,
    shed: &ShedSignal,
    shutdown: &AtomicBool,
) -> bool {
    let listens = conn.is_subscriber();
    conn.client.is_killed()
        || (listens && shed.is_tripped())
        || ((listens || conn.client.is_waiting()) && shutdown.load(Ordering::Relaxed))
        || time_to_be_idle(ctx, env, conn).is_some_and(|left| left.is_zero())
}

/// Returns when something may have changed about [`has_ended`]. This can be given up at any time, and it does
/// not miss what has changed before.
async fn woken(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &ConnState,
    nudges: &mut Nudges,
    shed: &ShedSignal,
) {
    let time_is_up = async {
        match time_to_be_idle(ctx, env, conn) {
            Some(left) => TokioRuntime::new().timer(left).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        biased;
        () = nudges.wait() => {}
        () = shed.wait(), if conn.is_subscriber() => {}
        () = time_is_up => {}
    }
}

/// How much longer the client may do nothing (the `timeout` setting, PROD-SAFETY #4). `None` means as long
/// as it likes. That also goes for one that is subscribed to something or has to wait, as in Redis.
fn time_to_be_idle(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &ConnState,
) -> Option<Duration> {
    let limit = Duration::from_secs(ctx.runtime.timeout_secs());
    if limit.is_zero() || conn.is_subscriber() || conn.client.is_waiting() {
        return None;
    }
    let now_ms = env.borrow().now().as_millis();
    let idle_ms = now_ms.saturating_sub(conn.client.last_use_ms());
    Some(limit.saturating_sub(Duration::from_millis(idle_ms)))
}

/// Whether `request` is `CLIENT UNPAUSE`. No pause holds that up, or nobody could end one.
pub(crate) fn request_is_client_unpause(request: &Request) -> bool {
    request.args.len() == 2
        && request.args[0].eq_ignore_ascii_case(b"CLIENT")
        && request.args[1].eq_ignore_ascii_case(b"UNPAUSE")
}

/// How much longer a `CLIENT PAUSE` holds up this command (#388). `None` if it may run now. Without a pause
/// this is a single relaxed load.
///
/// A pause of writes holds up an `EXEC` with a write among its commands, but not a command that is only
/// queued. Everything else goes on, `SAVE` for example, which a live upgrade needs while writes are paused.
pub(crate) fn held_up_for(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &ConnState,
    request: &Request,
) -> Option<Duration> {
    let pause = ctx.clients.paused(|| env.borrow().now().as_millis())?;
    let is_held_up = if pause.writes_only {
        let cmd_upper = ascii_upper(request.command());
        request_is_write_for_pause(&cmd_upper, conn.in_multi, &conn.queued)
    } else {
        !request_is_client_unpause(request)
    };
    is_held_up.then(|| Duration::from_millis(pause.left_ms))
}
