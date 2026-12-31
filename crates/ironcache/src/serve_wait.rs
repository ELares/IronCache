// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a connection waits: for its client to send a command ([`ClientSide::idle`]), or to take the replies
//! ([`ClientSide::send`]), for the end of a `CLIENT PAUSE` ([`ClientSide::until_unpaused`]), or for what a
//! blocking command wants ([`super::Parked`]).
//!
//! Whatever it waits for, it notices at once when the client leaves or must not stay any longer
//! ([`has_ended`]), and what others have for the client gets sent (SERVER_PUSH.md). Nothing here looks
//! again every now and then: who changes something nudges the connection ([`ClientHandle::nudge`]). (Only
//! [`is_decided`] does, for a moment.)

use super::serve_input::{Input, SMALL};
use super::{Hops, ShardState, add_mail, ascii_upper};
use crate::connection::{Connection, LargeValues};
use crate::pubsub::Listener;
use crate::replication::AGREEMENT;
use ironcache_env::{Clock, SystemEnv};
use ironcache_observe::clients::{Buffers, Nudges, Unblock};
use ironcache_observe::{ClientHandle, ShardCounters};
use ironcache_runtime::{Meanwhile, Runtime, Shutdown, TokioRuntime};
use ironcache_server::dispatch::{Fate, ServerContext};
use ironcache_server::{
    ConnState, Request, acl_resolve_if_stale, is_logged_out, request_is_write_for_pause,
};
use std::cell::{Cell, RefCell};
use std::future::poll_fn;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// What a connection has for its client is sent once there are this many bytes of it, also if there are more commands to
/// run, or more messages to send. So that never takes much more memory, unless a single reply does.
pub(crate) const PORTION: usize = 256 * 1024;

/// What happens to a connection that waits.
pub(crate) enum Event {
    /// The client has sent something. It does not have to be a complete command.
    Input,
    /// Others have something for the client ([`add_news`]).
    News,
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
    /// What there is for the client, because it listens to something.
    pub(crate) listener: &'a Listener,
    /// Whether the server is about to stop.
    pub(crate) shutdown: &'a Shutdown,
    /// What the client sends.
    pub(crate) input: &'a mut Input,
    /// Its commands that run on other shards. None is on its way now, but there may be replies that have to wait for
    /// whatever the connection waits for.
    pub(crate) hops: &'a mut Hops,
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
        has_ended(self.ctx, self.env, self.conn, self.shutdown).is_none()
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
        if let Some(end) = has_ended(self.ctx, self.env, self.conn, self.shutdown) {
            return Event::End(end);
        }
        let (client, listener) = (self.client, self.listener);
        let may_have_news = self.hops.waiting() == 0;
        let has_news = || may_have_news && (client.has_mail() || listener.count() > 0);
        self.hops.shrink();
        if self.out.capacity() > SMALL && !has_news() {
            // This may take long, and most clients never need it again.
            *self.out = Vec::new();
            self.publish_buffers();
        }
        // Nobody has to know who waits here: whoever has something nudges the client.
        let news = poll_fn(|_| {
            if has_news() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        });
        // What the client sends comes first, so that a flood of messages cannot keep it from leaving its
        // channels. Nor can it keep messages back by sending all the time: they go along with the replies.
        tokio::select! {
            biased;
            received = self.stream.receive(&mut self.input.more) => match received {
                Ok(bytes) if self.has_arrived(bytes) => Event::Input,
                _ => Event::End(End::Close),
            },
            () = news => Event::News,
            () = woken(self.ctx, self.env, self.conn, self.nudges) => Event::Nudge,
        }
    }

    /// What every wait does about an event: it passes on what others have for the client. Returns how the
    /// wait ends if that is what the event was about.
    pub(crate) async fn is_the_end(&mut self, event: Event) -> Option<End> {
        match event {
            Event::Input => {
                self.publish_buffers();
                None
            }
            Event::Nudge => None,
            Event::News => (!self.pass_on().await).then_some(End::Close),
            Event::End(end) => Some(end),
        }
    }

    /// Send what others have for the client, or the first portion of that. `false` if the connection has to be
    /// closed.
    async fn pass_on(&mut self) -> bool {
        let due = self.listener.count();
        let Some(left) = add_news(self.ctx, self.conn, self.listener, due, self.out) else {
            return false;
        };
        let is_sent = self.send(LargeValues::default()).await;
        if is_sent && left > 0 {
            // The client may take any number of portions without a pause.
            self.stream.give_way().await;
        }
        is_sent
    }

    /// Send what is in `out`, together with `large`, and leave it empty. Before that, tell the other clients
    /// what this one is doing. `false` if the connection has to be closed: it is broken, or it must not stay
    /// any longer ([`must_go`]).
    ///
    /// It is closed as well if the client would hear of a write now, and another node may have taken the place of this one
    /// since then, perhaps without that write. A machine that stands still for a while does not notice it. So nothing is
    /// sent then, as if this node had crashed, and the client knows that it does not know. If that happens while a long
    /// reply is on its way, the rest of it is not sent any more. If this node is just giving its place away itself, the
    /// client waits until that is decided ([`is_decided`]).
    ///
    /// A client may send any number of commands before it reads the first reply. So what it sends in the
    /// meantime is taken in. If it does not read at all, `timeout` counts.
    ///
    /// The replies to a transaction may take several calls of this ([`ConnState::rest`]).
    pub(crate) async fn send(&mut self, large: LargeValues) -> bool {
        self.input.shrink();
        self.conn.publish();
        let buffers = self.buffers();
        self.client.publish_buffers(buffers);
        // Around each large value there is something in `out`, too.
        if self.out.is_empty() {
            return true;
        }
        self.listener.are_sent();
        let (client, env) = (self.client, self.env);
        let bytes = self.out.len() + large.bytes();
        let rest = self.conn.rest.bytes();
        client.sends(bytes + rest);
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
        let (ctx, wrote_as) = (self.ctx, self.conn.wrote_as);
        let fate = || wrote_as.map_or(Fate::Kept, |role| ctx.fate_of(role));
        let is_kept = || fate() == Fate::Kept;
        let meanwhile = Meanwhile {
            limit: self.input.limit_of_more(limit),
            input: &mut self.input.more,
            taken: &touch,
            arrived: &has_arrived,
            may_go_on: &is_kept,
        };
        let out = std::mem::take(self.out);
        if self.conn.rest.is_empty() {
            // Now the client hears of everything.
            self.conn.wrote_as = None;
        }
        let sent = {
            let mut all = pin!(self.stream.send(out, large, meanwhile));
            let mut sending = pin!(async {
                loop {
                    // This look has to be the last thing before the next part of the replies is gone.
                    let sent = poll_fn(|cx| match fate() {
                        Fate::Kept => all.as_mut().poll(cx).map(Some),
                        Fate::Undecided | Fate::MayBeLost => Poll::Ready(None),
                    });
                    if let Some(sent) = sent.await {
                        break sent;
                    }
                    if !Box::pin(is_decided(&fate)).await {
                        break Err(io::ErrorKind::ConnectionAborted.into());
                    }
                }
            });
            let mut is_slow = false;
            loop {
                let must_look = async {
                    if !std::mem::replace(&mut is_slow, true) {
                        // It is only now that we wait for the client. It may have waited for us before.
                        touch();
                    }
                    woken(self.ctx, env, self.conn, self.nudges).await;
                };
                tokio::select! {
                    biased;
                    sent = &mut sending => break sent,
                    () = must_look => {}
                }
                if must_go(self.ctx, env, self.conn, self.shutdown) {
                    return false;
                }
            }
        };
        let Ok(out) = sent else { return false };
        *self.out = out;
        client.sends(rest);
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
            rbs: (self.out.capacity() + self.hops.waiting()) as u64,
            rbp: (self.out.len() + self.hops.waiting()) as u64,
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

/// Wait until it is decided what has become of something that this node has written: what `fate` says. Returns whether it is
/// certain that nothing is lost of it.
///
/// If this node gives its place away, nobody has to notice that. But between the moment when it asks the others and the one
/// when it hears that they agree, it can't confirm anything. That only takes some milliseconds. If it takes longer, nobody
/// knows any more, and all its other clients hear that the cluster is down.
async fn is_decided(fate: &impl Fn() -> Fate) -> bool {
    let is_decided = async {
        loop {
            match fate() {
                Fate::Kept => return true,
                Fate::MayBeLost => return false,
                Fate::Undecided => sleep(Duration::from_millis(1)).await,
            }
        }
    };
    timeout(AGREEMENT, is_decided).await.unwrap_or(false)
}

/// Close the connection of a client, because there is more for it than it may leave unread: `bytes`, while `setting`
/// allows `limit`. Redis does the same.
pub(crate) fn cut_off(
    client: &ClientHandle,
    counters: &ShardCounters,
    setting: &str,
    bytes: usize,
    limit: u64,
) {
    tracing::warn!(
        client = %client.addr,
        bytes,
        limit,
        setting,
        "closed a connection, because there was more for its client to read than the setting allows"
    );
    counters.on_client_cut_off();
    client.kill();
}

/// Put what others have for the client behind the replies in `out`: which keys have changed, and then the next `due`
/// messages. Returns how many of these are left, because there is a [`PORTION`] in `out`. `None` if the client must not
/// have them, because its user or a right of that user is gone. The connection has to be closed then. Redis does the
/// same, and does not send what it has for the client either.
///
/// The messages come last, because one of them may be about a key that has changed. The client may look into its own
/// cache then.
///
/// This is done before each command runs. So the client gets a message before the reply to an `UNSUBSCRIBE` that came
/// later, and it hears that a key has changed after the reply to the `GET` that it has the value from.
///
/// For most clients there is never anything. Then this is a relaxed load.
pub(crate) fn add_news(
    ctx: &ServerContext,
    conn: &mut ConnState,
    listener: &Listener,
    due: usize,
    out: &mut Vec<u8>,
) -> Option<usize> {
    if conn.client.has_mail() && !add_mail(ctx, conn, out) {
        return None;
    }
    if due == 0 {
        return Some(0);
    }
    // Whatever was published after the rights of the client had changed comes after that change here, too.
    acl_resolve_if_stale(ctx, conn).then(|| listener.pass_on(due, out, PORTION, conn))
}

/// Whether a connection must not wait any longer, for whatever it is. It has to be closed if the user of the
/// client is gone, too.
fn has_ended(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &mut ConnState,
    shutdown: &Shutdown,
) -> Option<End> {
    if !acl_resolve_if_stale(ctx, conn) || must_go(ctx, env, conn, shutdown) {
        return Some(End::Close);
    }
    conn.client.unblocked().map(End::Unblocked)
}

/// Whether a connection has to be closed, also if the client has not got all replies yet: somebody has killed
/// it, there is too much for it ([`cut_off`]), or it has been idle for too long. That the server is about to stop is
/// only a reason if the client listens, or waits for something that may never come. One that sends commands
/// may go on until the very end.
///
/// That its user is gone is not among these. It may have deleted that itself, and it gets the reply to that.
fn must_go(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &ConnState,
    shutdown: &Shutdown,
) -> bool {
    conn.client.is_killed()
        || ((conn.is_subscriber() || conn.client.is_waiting()) && shutdown.has_begun())
        || time_to_be_idle(ctx, env, conn).is_some_and(|left| left.is_zero())
}

/// Returns when something may have changed about [`has_ended`]. This can be given up at any time, and it does
/// not miss what has changed before.
async fn woken(
    ctx: &ServerContext,
    env: &Rc<RefCell<SystemEnv>>,
    conn: &ConnState,
    nudges: &mut Nudges,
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
