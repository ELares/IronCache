// SPDX-License-Identifier: MIT OR Apache-2.0
//! The clients that are connected to this node, as they see each other (ADMIN_COMMANDS.md): what
//! `CLIENT LIST` tells about them, how `CLIENT KILL`, `CLIENT UNBLOCK` and `CLIENT PAUSE` reach them, and
//! how they learn which keys have changed (CLIENT_TRACKING.md).
//!
//! A connection belongs to one shard, and its state is only touched there (ADR-0002). What others may
//! know, the connection copies to its [`ClientHandle`]: most of it after each batch of commands, with a
//! few plain stores. What they want from it, they leave there. It looks before each command, and a
//! [`ClientHandle::nudge`] has it look at once if it waits for something.
//!
//! The locks here are not on the way of a command. The one around the list is taken when a client
//! connects or leaves, and by commands about clients. The one around the names is taken when they change.
//! A connection takes the one around its waker when it goes to sleep for the first time. And the one
//! around a mailbox is only taken when there is something for a client that has asked for it.

use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError}; // lint-allow: shared-nothing -- not taken by ordinary commands, see above.
use std::task::{Poll, Waker};

/// Declares a set of figures, and the same set for sharing.
macro_rules! figures {
    (
        $(#[$doc:meta])* $name:ident, $shared:ident {
            $($(#[$field_doc:meta])* $field:ident,)*
        }
    ) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
        pub struct $name {
            $($(#[$field_doc])* pub $field: u64,)*
        }

        /// The same, for others to read while the connection changes it. They may get some figures from
        /// before a change and the rest from after it.
        #[derive(Debug, Default)]
        struct $shared {
            $($field: AtomicU64,)*
        }

        impl $shared {
            fn store(&self, figures: $name) {
                $(self.$field.store(figures.$field, Ordering::Relaxed);)*
            }

            fn load(&self) -> $name {
                $name {
                    $($field: self.$field.load(Ordering::Relaxed),)*
                }
            }
        }
    };
}

figures! {
    /// What a client is doing. The names are those of `CLIENT LIST`.
    Activity, SharedActivity {
        /// The selected database.
        db,
        /// How many channels it is subscribed to.
        sub,
        /// How many patterns it is subscribed to.
        psub,
        /// How many shard channels it is subscribed to.
        ssub,
        /// 0 without an open transaction, or else 1 more than the transaction has commands.
        multi,
        /// How many keys it watches.
        watch,
        /// The memory that the commands of its transaction take.
        multi_mem,
        /// What else there is, see [`flag`].
        flags,
        /// The client that gets its invalidations, or 0.
        redir,
        /// Its last command, as a number that the command table understands. 0 if there was none.
        cmd,
    }
}

figures! {
    /// The buffers of a connection, in bytes. The names are those of `CLIENT LIST`.
    Buffers, SharedBuffers {
        /// What has arrived and has not run yet.
        qbuf,
        /// The room for more of that.
        qbuf_free,
        /// The size of the buffer for replies.
        rbs,
        /// How much of it the last replies have taken.
        rbp,
    }
}

/// The parts of [`Activity::flags`].
pub mod flag {
    /// It speaks RESP3.
    pub const RESP3: u64 = 1;
    /// `CLIENT TRACKING ON`.
    pub const TRACKING: u64 = 1 << 1;
    /// `CLIENT TRACKING ON BCAST`.
    pub const BCAST: u64 = 1 << 2;
    /// `READONLY`.
    pub const READONLY: u64 = 1 << 3;
    /// `CLIENT NO-EVICT ON`.
    pub const NO_EVICT: u64 = 1 << 4;
    /// `CLIENT NO-TOUCH ON`.
    pub const NO_TOUCH: u64 = 1 << 5;
    /// The client that was to get its invalidations is gone.
    pub const REDIRECT_IS_GONE: u64 = 1 << 6;
}

figures! {
    /// The messages that wait for a client, because it listens to channels.
    Messages, SharedMessages {
        /// How many there are.
        count,
        /// The memory that they take.
        bytes,
    }
}

/// What a client is called.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Names {
    /// The name it has given itself (`CLIENT SETNAME`), or an empty one.
    pub name: String,
    /// Its library (`CLIENT SETINFO LIB-NAME`).
    pub lib_name: String,
    /// The version of that (`CLIENT SETINFO LIB-VER`).
    pub lib_ver: String,
    /// The user it is logged in as.
    pub user: String,
}

/// Something that a client has asked to be told (`CLIENT TRACKING`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    /// This key may have changed. The client has read it.
    Key(Bytes),
    /// This key may have changed. It begins with something that the client listens for (`BCAST`).
    Broadcast(Bytes),
    /// Every key may have changed.
    All,
    /// The client with this number was to get the notices instead (`REDIRECT`), but it is gone.
    RedirectIsGone(u64),
}

/// What is in the mailbox of a client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mail {
    /// What it says.
    pub notice: Notice,
    /// Whether it is about the keys of another client, which has its notices go to this one.
    pub redirected: bool,
}

impl Mail {
    /// The memory it takes. Several clients may share a key, but each of them pays for it.
    fn size(&self) -> usize {
        let key = match &self.notice {
            Notice::Key(key) | Notice::Broadcast(key) => key.len(),
            Notice::All | Notice::RedirectIsGone(_) => 0,
        };
        size_of::<Self>() + key
    }
}

/// How much memory the mail for one client may take, in bytes.
const MAILBOX_LIMIT: usize = 4 << 20;

/// What there is for a client that its connection has not picked up yet.
#[derive(Debug, Default)]
struct Mailbox {
    mail: Vec<Mail>,
    /// The memory that takes.
    size: usize,
    /// The client is gone. Nobody looks in here any more.
    is_closed: bool,
}

impl Mailbox {
    fn put(&mut self, mail: Mail) {
        // After a `FLUSHALL` this comes from each shard. Once is enough.
        if mail.notice == Notice::All && self.mail.last() == Some(&mail) {
            return;
        }
        self.size += mail.size();
        self.mail.push(mail);
        if self.size > MAILBOX_LIMIT {
            self.shorten();
        }
    }

    /// The client does not keep up with what it gets, or it does not read at all. So it is told that every
    /// key may have changed, instead of which ones have.
    fn shorten(&mut self) {
        let mut short = Vec::new();
        for mut mail in std::mem::take(&mut self.mail) {
            if matches!(mail.notice, Notice::Key(_) | Notice::Broadcast(_)) {
                mail.notice = Notice::All;
            }
            if !short.contains(&mail) {
                short.push(mail);
            }
        }
        self.size = short.iter().map(Mail::size).sum();
        self.mail = short;
    }
}

/// How to end the wait of a client that has nothing to get yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unblock {
    /// As if its time was up.
    TimeOut,
    /// With an error.
    Fail,
}

/// One client, as the others see it.
#[derive(Debug)]
pub struct ClientHandle {
    /// Its number. No other client of this node ever has the same.
    pub id: u64,
    /// Where it has connected from (`ip:port`).
    pub addr: String,
    /// Where it has connected to.
    pub laddr: String,
    /// The number of its socket.
    pub fd: i32,
    /// When it connected, in milliseconds of the monotonic clock.
    pub since_ms: u64,
    /// When something was last received from it or sent to it.
    last_use_ms: AtomicU64,
    /// How many bytes are being sent to it at the moment.
    unsent: AtomicU64,
    activity: SharedActivity,
    buffers: SharedBuffers,
    messages: SharedMessages,
    names: Mutex<Names>, // lint-allow: shared-nothing -- taken when a name changes, and by commands about clients.
    killed: AtomicBool,
    /// Whether it has to wait before its next command can run or answer, and for what.
    waits: AtomicU8,
    /// Whether there is something in the mailbox. Before each command the connection looks at this alone.
    has_mail: AtomicBool,
    mailbox: Mutex<Mailbox>, // lint-allow: shared-nothing -- only for clients that have asked for mail.
    /// Whether there has been a [`Self::nudge`] that the connection has not seen yet.
    nudged: AtomicBool,
    /// Wakes the task of the connection.
    waker: Mutex<Option<Waker>>, // lint-allow: shared-nothing -- the connection takes it once, see `Nudges`.
}

/// The values of [`ClientHandle::waits`].
const DOES_NOT_WAIT: u8 = 0;
/// In a blocking command.
const WAITS: u8 = 1;
/// It was in one. This is how that ends.
const TIMES_OUT: u8 = 2;
const FAILS: u8 = 3;
/// For the end of a `CLIENT PAUSE`.
const HELD_UP: u8 = 4;

impl ClientHandle {
    /// A client that no other one can see. The usual way to get one is [`ClientRegistry::register`].
    #[must_use]
    pub fn new(id: u64, addr: String, laddr: String, fd: i32, now_ms: u64) -> Self {
        ClientHandle {
            id,
            addr,
            laddr,
            fd,
            since_ms: now_ms,
            last_use_ms: AtomicU64::new(now_ms),
            unsent: AtomicU64::new(0),
            activity: SharedActivity::default(),
            buffers: SharedBuffers::default(),
            messages: SharedMessages::default(),
            names: Mutex::default(),
            killed: AtomicBool::new(false),
            waits: AtomicU8::new(DOES_NOT_WAIT),
            has_mail: AtomicBool::new(false),
            mailbox: Mutex::default(),
            nudged: AtomicBool::new(false),
            waker: Mutex::default(),
        }
    }

    /// For the connection: tell the others what it is doing.
    pub fn publish(&self, activity: Activity) {
        self.activity.store(activity);
    }

    /// For the connection: tell the others how full its buffers are.
    pub fn publish_buffers(&self, buffers: Buffers) {
        self.buffers.store(buffers);
    }

    /// For its shard: tell the others how many messages wait for it.
    pub fn publish_messages(&self, messages: Messages) {
        self.messages.store(messages);
    }

    /// For the connection: something has arrived, or has been sent.
    pub fn touch(&self, now_ms: u64) {
        self.last_use_ms.store(now_ms, Ordering::Relaxed);
    }

    /// For the connection: it sends this many bytes from now on. That can take long if the client does not
    /// read them. 0 when everything has been sent.
    pub fn sends(&self, bytes: usize) {
        self.unsent.store(bytes as u64, Ordering::Relaxed);
    }

    /// How many bytes are being sent to the client at the moment.
    #[must_use]
    pub fn unsent(&self) -> u64 {
        self.unsent.load(Ordering::Relaxed)
    }

    /// When something was last received from the client or sent to it.
    #[must_use]
    pub fn last_use_ms(&self) -> u64 {
        self.last_use_ms.load(Ordering::Relaxed)
    }

    /// What the connection has last told with [`Self::publish`].
    #[must_use]
    pub fn activity(&self) -> Activity {
        self.activity.load()
    }

    /// What the connection has last told with [`Self::publish_buffers`].
    #[must_use]
    pub fn buffers(&self) -> Buffers {
        self.buffers.load()
    }

    /// What its shard has last told with [`Self::publish_messages`].
    #[must_use]
    pub fn messages(&self) -> Messages {
        self.messages.load()
    }

    /// What the client is called, to look at or to change.
    pub fn names(&self) -> MutexGuard<'_, Names> {
        self.names.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether somebody has killed the client.
    #[must_use]
    pub fn is_killed(&self) -> bool {
        self.killed.load(Ordering::Relaxed)
    }

    /// `CLIENT KILL`, and what becomes of a client that leaves too much unread: no other command of this client begins,
    /// and its connection closes as soon as it can.
    pub fn kill(&self) {
        self.killed.store(true, Ordering::Relaxed);
        self.nudge();
    }

    /// For the connection: the client waits in a blocking command until the guard is dropped. What it
    /// waits for has to be published before that.
    #[must_use]
    pub fn waits(&self) -> WaitGuard<'_> {
        self.waits.store(WAITS, Ordering::Release);
        WaitGuard(self)
    }

    /// For the connection: a `CLIENT PAUSE` holds up the next command of the client until the guard is
    /// dropped. As in Redis, nobody can unblock it then.
    #[must_use]
    pub fn held_up(&self) -> WaitGuard<'_> {
        self.waits.store(HELD_UP, Ordering::Release);
        WaitGuard(self)
    }

    /// Whether the client waits in a blocking command or for the end of a `CLIENT PAUSE`. Whoever looks at
    /// this first, and then at its [`Self::activity`], sees what it waits for, and not the command before.
    #[must_use]
    pub fn is_waiting(&self) -> bool {
        self.waits.load(Ordering::Acquire) != DOES_NOT_WAIT
    }

    /// `CLIENT UNBLOCK`: end the wait of the client in a blocking command. Returns whether it was in one.
    pub fn unblock(&self, how: Unblock) -> bool {
        let outcome = match how {
            Unblock::TimeOut => TIMES_OUT,
            Unblock::Fail => FAILS,
        };
        let was_waiting = self
            .waits
            .compare_exchange(WAITS, outcome, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok();
        if was_waiting {
            self.nudge();
        }
        was_waiting
    }

    /// For the connection: whether somebody has ended the wait, and how.
    #[must_use]
    pub fn unblocked(&self) -> Option<Unblock> {
        match self.waits.load(Ordering::Relaxed) {
            TIMES_OUT => Some(Unblock::TimeOut),
            FAILS => Some(Unblock::Fail),
            _ => None,
        }
    }

    /// Tell the client something that it has asked for. Returns `false` if it is gone, or about to go
    /// because somebody has killed it.
    ///
    /// When this returns, the connection finds it before its next command. So whoever has changed a key
    /// and calls this first and replies then can be sure: a client that hears of the reply, and asks
    /// something after that, is told about the key before it gets the answer.
    pub fn tell(&self, notice: Notice, redirected: bool) -> bool {
        if self.is_killed() {
            return false;
        }
        {
            let mut mailbox = self.mailbox();
            if mailbox.is_closed {
                return false;
            }
            mailbox.put(Mail { notice, redirected });
            self.has_mail.store(true, Ordering::Relaxed);
        }
        self.nudge();
        true
    }

    /// For the connection: whether [`Self::take_mail`] would find anything.
    #[must_use]
    pub fn has_mail(&self) -> bool {
        self.has_mail.load(Ordering::Relaxed)
    }

    /// For the connection: empty the mailbox.
    #[must_use]
    pub fn take_mail(&self) -> Vec<Mail> {
        let mut mailbox = self.mailbox();
        self.has_mail.store(false, Ordering::Relaxed);
        mailbox.size = 0;
        std::mem::take(&mut mailbox.mail)
    }

    fn mailbox(&self) -> MutexGuard<'_, Mailbox> {
        self.mailbox.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Have the connection look whether it may go on, if it waits for something: it may have been killed,
    /// its user may be gone, there may be mail, or the server may be about to stop.
    pub fn nudge(&self) {
        // Not a plain store: whoever takes several nudges for one sees what came before each of them.
        if self.nudged.swap(true, Ordering::Release) {
            // The connection has not seen the last one yet. It is awake, or about to be woken.
            return;
        }
        let waker = self.waker().clone();
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn waker(&self) -> MutexGuard<'_, Option<Waker>> {
        self.waker.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// See [`ClientHandle::waits`] and [`ClientHandle::held_up`].
#[derive(Debug)]
pub struct WaitGuard<'a>(&'a ClientHandle);

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        self.0.waits.store(DOES_NOT_WAIT, Ordering::Relaxed);
    }
}

/// The nudges that a connection gets. There is one of these for each connection, and only its task uses
/// it.
#[derive(Debug)]
pub struct Nudges {
    client: Arc<ClientHandle>,
    /// The waker that the others have.
    waker: Option<Waker>,
}

impl Nudges {
    /// The nudges for `client`.
    #[must_use]
    pub fn of(client: &Arc<ClientHandle>) -> Self {
        Nudges {
            client: Arc::clone(client),
            waker: None,
        }
    }

    /// Wait for a nudge. One that came earlier counts as well, but only once.
    pub async fn wait(&mut self) {
        std::future::poll_fn(|context| {
            let waker = context.waker();
            if !self.waker.as_ref().is_some_and(|w| w.will_wake(waker)) {
                *self.client.waker() = Some(waker.clone());
                self.waker = Some(waker.clone());
            }
            // Now that they have the waker: a nudge from before is here, and one from now on wakes us.
            let nudged = &self.client.nudged;
            if nudged.load(Ordering::Relaxed) && nudged.swap(false, Ordering::Acquire) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
}

/// A `CLIENT PAUSE` or a [`Hold`] in force.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pause {
    /// How much longer it takes, in milliseconds. Nobody knows that of a [`Hold`]: then it is the greatest number.
    pub left_ms: u64,
    /// Whether it holds up writes only. If not, it holds up all commands.
    pub writes_only: bool,
}

/// This is about [`ClientRegistry::pause`]: the `CLIENT PAUSE` there is only about writes.
const WRITES_ONLY: u64 = 1;
/// There is a [`Hold`]. It is about writes at least.
const HOLDS_WRITES: u64 = 2;
/// It is about all commands.
const HOLDS_ALL: u64 = 4;
/// The time comes above these bits.
const TIME: u32 = 3;

/// All clients of the node.
#[derive(Debug, Default)]
pub struct ClientRegistry {
    clients: Mutex<BTreeMap<u64, Arc<ClientHandle>>>, // lint-allow: shared-nothing -- see the module.
    /// The number of the latest client, whichever shard it is on.
    latest_id: AtomicU64,
    /// Until when `CLIENT PAUSE` holds up commands, in milliseconds of the monotonic clock. That is
    /// shifted by [`TIME`] bits, and those below say what this is about. 0 if nothing is held up.
    /// It is one figure, so that nobody finds the end of one pause with the kind of another.
    pause: AtomicU64,
}

impl ClientRegistry {
    /// Without any clients yet.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a new client. It gets a number that no other client of this node ever has.
    pub fn register(&self, addr: String, laddr: String, fd: i32, now_ms: u64) -> Arc<ClientHandle> {
        let id = self.latest_id.fetch_add(1, Ordering::Relaxed) + 1;
        let client = Arc::new(ClientHandle::new(id, addr, laddr, fd, now_ms));
        self.clients().insert(id, Arc::clone(&client));
        client
    }

    /// The client has gone.
    pub fn deregister(&self, id: u64) {
        let client = self.clients().remove(&id);
        if let Some(client) = client {
            let mut mailbox = client.mailbox();
            *mailbox = Mailbox {
                is_closed: true,
                ..Mailbox::default()
            };
        }
    }

    /// How many clients there are.
    #[must_use]
    pub fn len(&self) -> usize {
        self.clients().len()
    }

    /// Whether there are none.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.clients().is_empty()
    }

    /// The client with this number, unless it was killed.
    #[must_use]
    pub fn by_id(&self, id: u64) -> Option<Arc<ClientHandle>> {
        let client = self.clients().get(&id).cloned();
        client.filter(|client| !client.is_killed())
    }

    /// All clients, the oldest first. Those that were killed are left out: their connections may need a
    /// moment to close, but nobody should have to know.
    #[must_use]
    pub fn snapshot(&self) -> Vec<Arc<ClientHandle>> {
        let clients = self.clients();
        let alive = clients.values().filter(|client| !client.is_killed());
        alive.cloned().collect()
    }

    /// [`ClientHandle::nudge`] all of them.
    pub fn nudge_all(&self) {
        let clients: Vec<_> = self.clients().values().cloned().collect();
        for client in clients {
            client.nudge();
        }
    }

    /// `CLIENT PAUSE`: hold up all commands, or the writes, for the next `ms` milliseconds. As in Redis
    /// this can only add to a pause that is in force: neither does it end earlier, nor does it let
    /// through what it has held up so far.
    pub fn pause(&self, now_ms: u64, ms: u64, writes_only: bool) {
        let until_ms = now_ms.saturating_add(ms).min(u64::MAX >> TIME);
        let add = |earlier: u64| {
            let earlier_until_ms = earlier >> TIME;
            let earlier_writes_only = earlier & WRITES_ONLY != 0;
            let (until_ms, writes_only) = if earlier_until_ms > now_ms {
                let writes_only = writes_only && earlier_writes_only;
                (until_ms.max(earlier_until_ms), writes_only)
            } else {
                (until_ms, writes_only)
            };
            let kind = if writes_only { WRITES_ONLY } else { 0 };
            let hold = earlier & (HOLDS_WRITES | HOLDS_ALL);
            Some((until_ms << TIME) | hold | kind)
        };
        let _ = self
            .pause
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, add);
    }

    /// `CLIENT UNPAUSE`: let everybody go on, unless there is a [`Hold`].
    pub fn unpause(&self) {
        let hold = HOLDS_WRITES | HOLDS_ALL;
        if self.pause.fetch_and(hold, Ordering::Relaxed) & !hold != 0 {
            self.nudge_all();
        }
    }

    /// Hold up all writes until the [`Hold`] is gone. `None`: somebody does that already.
    ///
    /// As with a `CLIENT PAUSE`, commands that have begun go on.
    pub fn hold_writes(&self) -> Option<Hold<'_>> {
        let before = self.pause.fetch_or(HOLDS_WRITES, Ordering::Relaxed);
        (before & HOLDS_WRITES == 0).then(|| Hold { clients: self })
    }

    /// The pause that is in force, if there is one. Without one this is a single load, and the clock is
    /// not read.
    pub fn paused(&self, now_ms: impl FnOnce() -> u64) -> Option<Pause> {
        // Whoever finds that a hold is over also finds what was done before its end.
        let pause = self.pause.load(Ordering::Acquire);
        if pause == 0 {
            return None;
        }
        let (holds_writes, holds_all) = (pause & HOLDS_WRITES != 0, pause & HOLDS_ALL != 0);
        let left_ms = (pause >> TIME).saturating_sub(now_ms());
        let is_over = left_ms == 0;
        if is_over && !holds_writes {
            // The next command does not have to look at the clock any more.
            let _ = self
                .pause
                .compare_exchange(pause, 0, Ordering::Relaxed, Ordering::Relaxed);
            return None;
        }
        let writes_only = !holds_all && (is_over || pause & WRITES_ONLY != 0);
        // If a hold is only about writes, a pause of everything comes first, and whoever has waited for that looks again.
        let is_hold = holds_all || holds_writes && writes_only;
        Some(Pause {
            left_ms: if is_hold { u64::MAX } else { left_ms },
            writes_only,
        })
    }

    fn clients(&self) -> MutexGuard<'_, BTreeMap<u64, Arc<ClientHandle>>> {
        self.clients.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The server holds up commands for a reason of its own ([`ClientRegistry::hold_writes`]), until this is gone. For clients
/// it is like a `CLIENT PAUSE`, but it has nothing to do with one that somebody else has asked for: neither of them ends
/// the other one.
#[derive(Debug)]
pub struct Hold<'a> {
    clients: &'a ClientRegistry,
}

impl Hold<'_> {
    /// From now on it holds up all commands, and not only writes.
    pub fn hold_all(&self) {
        self.clients.pause.fetch_or(HOLDS_ALL, Ordering::Relaxed);
    }

    /// From now on it holds up only writes again.
    pub fn hold_only_writes(&self) {
        self.clients.pause.fetch_and(!HOLDS_ALL, Ordering::Release);
        self.clients.nudge_all();
    }
}

impl Drop for Hold<'_> {
    fn drop(&mut self) {
        let hold = HOLDS_WRITES | HOLDS_ALL;
        self.clients.pause.fetch_and(!hold, Ordering::Release);
        self.clients.nudge_all();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::{Pin, pin};
    use std::task::{Context, Wake};

    fn connect(registry: &ClientRegistry, addr: &str) -> Arc<ClientHandle> {
        registry.register(addr.to_owned(), "0.0.0.0:6379".to_owned(), -1, 0)
    }

    fn ids(registry: &ClientRegistry) -> Vec<u64> {
        registry.snapshot().iter().map(|c| c.id).collect()
    }

    #[test]
    fn clients_are_listed_until_they_leave_or_are_killed() {
        let registry = ClientRegistry::new();
        assert!(registry.is_empty());
        let clients = ["1.1.1.1:1", "1.1.1.1:2", "1.1.1.1:3"].map(|a| connect(&registry, a));
        assert_eq!(ids(&registry), [1, 2, 3]);
        assert_eq!(registry.by_id(2).unwrap().addr, "1.1.1.1:2");

        // Its connection is still there, but nobody finds it any more.
        clients[1].kill();
        assert!(clients[1].is_killed() && !clients[0].is_killed());
        assert_eq!(ids(&registry), [1, 3]);
        assert!(registry.by_id(2).is_none());
        assert_eq!(registry.len(), 3);

        for id in [2, 3, 3] {
            registry.deregister(id);
        }
        assert_eq!((ids(&registry), registry.len()), (vec![1], 1));
        // A number is not given out again.
        assert_eq!(connect(&registry, "1.1.1.1:4").id, 4);
    }

    #[test]
    fn others_see_what_a_connection_has_told() {
        let client = ClientHandle::new(1, String::new(), String::new(), 5, 1000);
        assert_eq!(client.activity(), Activity::default());
        assert_eq!((client.since_ms, client.last_use_ms()), (1000, 1000));
        let activity = Activity {
            db: 3,
            multi: 1,
            flags: flag::RESP3 | flag::READONLY,
            ..Activity::default()
        };
        client.publish(activity);
        assert_eq!(client.activity(), activity);

        let buffers = Buffers {
            qbuf: 10,
            rbs: 4096,
            ..Buffers::default()
        };
        client.publish_buffers(buffers);
        assert_eq!(client.buffers(), buffers);

        client.sends(700);
        assert_eq!((client.unsent(), client.last_use_ms()), (700, 1000));
        client.touch(2500);
        assert_eq!((client.unsent(), client.last_use_ms()), (700, 2500));
        client.sends(0);
        assert_eq!((client.unsent(), client.last_use_ms()), (0, 2500));

        client.names().name.push_str("worker");
        assert_eq!(client.names().name, "worker");
    }

    #[test]
    fn only_a_client_that_waits_can_be_unblocked_and_only_once() {
        let client = ClientHandle::new(1, String::new(), String::new(), -1, 0);
        assert!(!client.is_waiting() && !client.unblock(Unblock::TimeOut));
        for how in [Unblock::TimeOut, Unblock::Fail] {
            let guard = client.waits();
            assert!(client.is_waiting());
            assert_eq!(client.unblocked(), None);
            assert!(client.unblock(how));
            assert!(!client.unblock(Unblock::Fail), "it is on its way already");
            assert_eq!(client.unblocked(), Some(how));
            drop(guard);
            assert!(!client.is_waiting());
            assert_eq!(client.unblocked(), None);
        }

        let held_up = client.held_up();
        assert!(client.is_waiting() && !client.unblock(Unblock::TimeOut));
        assert_eq!(client.unblocked(), None);
        drop(held_up);
        assert!(!client.is_waiting());
    }

    /// Counts how often it is woken.
    #[derive(Default)]
    struct Woken(AtomicU64);

    impl Woken {
        fn times(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    impl Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn is_ready(future: Pin<&mut impl Future<Output = ()>>, context: &mut Context<'_>) -> bool {
        future.poll(context).is_ready()
    }

    #[test]
    fn a_nudge_wakes_a_connection_that_waits_and_is_kept_for_one_that_does_not() {
        let registry = ClientRegistry::new();
        let [first, second] = ["1.1.1.1:1", "1.1.1.1:2"].map(|a| connect(&registry, a));
        let [mut to_first, mut to_second] = [&first, &second].map(Nudges::of);
        let woken = Arc::new(Woken::default());
        let waker = Waker::from(Arc::clone(&woken));
        let context = &mut Context::from_waker(&waker);

        let mut waits = pin!(to_first.wait());
        assert!(!is_ready(waits.as_mut(), context));
        second.nudge();
        assert_eq!(woken.times(), 0, "that was another one");
        registry.nudge_all();
        assert_eq!(woken.times(), 1);
        first.nudge();
        assert_eq!(woken.times(), 1, "it is awake already");
        assert!(is_ready(waits.as_mut(), context));

        // These came before anybody waited, and count once.
        assert!(is_ready(pin!(to_second.wait()), context));
        assert!(!is_ready(pin!(to_second.wait()), context));
        second.kill();
        assert_eq!(woken.times(), 2, "a kill is one too");
        assert!(second.is_killed() && is_ready(pin!(to_second.wait()), context));
    }

    #[test]
    fn whoever_has_waited_last_is_woken() {
        let client = Arc::new(ClientHandle::new(1, String::new(), String::new(), -1, 0));
        let mut nudges = Nudges::of(&client);
        let [first, second] = [(); 2].map(|()| Arc::new(Woken::default()));
        let wakers = [&first, &second].map(|woken| Waker::from(Arc::clone(woken)));
        let [in_first, in_second] = &mut [&wakers[0], &wakers[1]].map(Context::from_waker);

        let mut waits = pin!(nudges.wait());
        assert!(!is_ready(waits.as_mut(), in_first));
        assert!(!is_ready(waits.as_mut(), in_second));
        client.nudge();
        assert_eq!((first.times(), second.times()), (0, 1));
        assert!(is_ready(waits.as_mut(), in_second));
    }

    fn key(name: &'static str) -> Notice {
        Notice::Key(Bytes::from_static(name.as_bytes()))
    }

    fn mail(notice: Notice, redirected: bool) -> Mail {
        Mail { notice, redirected }
    }

    #[test]
    fn mail_waits_for_the_connection_and_wakes_it() {
        let registry = ClientRegistry::new();
        let client = connect(&registry, "1.1.1.1:1");
        let mut nudges = Nudges::of(&client);
        let woken = Arc::new(Woken::default());
        let waker = Waker::from(Arc::clone(&woken));
        let context = &mut Context::from_waker(&waker);
        assert!(!client.has_mail() && client.take_mail().is_empty());
        let mut waits = pin!(nudges.wait());
        assert!(!is_ready(waits.as_mut(), context));

        assert!(client.tell(key("a"), false));
        assert_eq!(woken.times(), 1);
        assert!(client.tell(Notice::Broadcast(Bytes::from_static(b"b")), true));
        assert!(client.tell(key("a"), false));
        assert!(is_ready(waits.as_mut(), context));
        assert!(client.has_mail());
        let expected = [
            mail(key("a"), false),
            mail(Notice::Broadcast(Bytes::from_static(b"b")), true),
            mail(key("a"), false),
        ];
        assert_eq!(client.take_mail(), expected);
        assert!(!client.has_mail() && client.take_mail().is_empty());
    }

    #[test]
    fn that_everything_has_changed_is_said_once_in_a_row() {
        let client = ClientHandle::new(1, String::new(), String::new(), -1, 0);
        for (notice, redirected) in [
            (Notice::All, false),
            (Notice::All, false),
            (Notice::All, true),
            (Notice::All, true),
            (key("a"), false),
            (Notice::All, false),
        ] {
            client.tell(notice, redirected);
        }
        let expected = [
            mail(Notice::All, false),
            mail(Notice::All, true),
            mail(key("a"), false),
            mail(Notice::All, false),
        ];
        assert_eq!(client.take_mail(), expected);
    }

    #[test]
    fn a_client_that_does_not_read_its_mail_is_told_that_everything_has_changed() {
        let client = ClientHandle::new(1, String::new(), String::new(), -1, 0);
        let long = Bytes::from(vec![b'k'; MAILBOX_LIMIT / 4]);
        client.tell(Notice::RedirectIsGone(7), false);
        for _ in 0..3 {
            client.tell(Notice::Key(long.clone()), false);
        }
        assert_eq!(client.mailbox().mail.len(), 4, "there is room for these");
        client.tell(Notice::Broadcast(long.clone()), true);
        let short = [
            mail(Notice::RedirectIsGone(7), false),
            mail(Notice::All, false),
            mail(Notice::All, true),
        ];
        assert_eq!(client.mailbox().mail, short);
        assert_eq!(client.mailbox().size, 3 * size_of::<Mail>());

        // From here on there is room again.
        client.tell(Notice::Key(long.clone()), false);
        let mail = client.take_mail();
        assert_eq!((mail.len(), &mail[..3]), (4, &short[..]));
        assert_eq!(client.mailbox().size, 0);
    }

    #[test]
    fn a_client_that_is_gone_or_killed_gets_no_mail() {
        let registry = ClientRegistry::new();
        let clients = ["1.1.1.1:1", "1.1.1.1:2"].map(|a| connect(&registry, a));
        assert!(clients.iter().all(|client| client.tell(key("a"), false)));
        registry.deregister(1);
        clients[1].kill();
        for client in &clients {
            assert!(!client.tell(key("b"), false));
        }
        assert!(clients[0].take_mail().is_empty());
        assert_eq!(clients[1].take_mail(), [mail(key("a"), false)]);
    }

    #[test]
    fn a_pause_is_in_force_until_its_time_is_up_or_it_is_ended() {
        let registry = ClientRegistry::new();
        let at = |now_ms| registry.paused(move || now_ms);
        let pause = |left_ms, writes_only| {
            Some(Pause {
                left_ms,
                writes_only,
            })
        };
        registry.paused(|| panic!("without a pause nobody has to look at the clock"));

        registry.pause(1000, 500, true);
        assert_eq!(at(1200), pause(300, true));
        assert_eq!(at(1500), None);
        // Whoever finds out that it is over tells the others.
        registry.paused(|| panic!("it is over"));

        registry.pause(2000, 500, false);
        assert_eq!(at(2100), pause(400, false));
        registry.unpause();
        assert_eq!(at(2100), None);
        registry.pause(3000, 0, false);
        assert_eq!(at(3000), None);
        registry.pause(4000, u64::MAX, true);
        assert!(at(u64::MAX >> 4).is_some_and(|pause| pause.writes_only));
    }

    #[test]
    fn another_pause_only_adds_to_the_one_in_force() {
        let registry = ClientRegistry::new();
        let at = |now_ms| registry.paused(move || now_ms);
        let left = |pause: Option<Pause>| pause.map(|p| (p.left_ms, p.writes_only));

        registry.pause(1000, 500, true);
        registry.pause(1100, 100, true);
        assert_eq!(left(at(1100)), Some((400, true)), "it does not end earlier");
        registry.pause(1100, 100, false);
        assert_eq!(left(at(1100)), Some((400, false)), "now it holds up reads");
        registry.pause(1200, 1000, true);
        assert_eq!(left(at(1200)), Some((1000, false)), "it still does");
        // That one is over, so the next one begins from scratch.
        registry.pause(2200, 100, true);
        assert_eq!(left(at(2200)), Some((100, true)));
    }

    #[test]
    fn neither_a_hold_nor_a_pause_ends_the_other_one() {
        const FOR_NOW: u64 = u64::MAX;
        let registry = ClientRegistry::new();
        let client = connect(&registry, "1.1.1.1:1");
        let mut nudges = Nudges::of(&client);
        let mut was_nudged = || {
            let mut context = Context::from_waker(Waker::noop());
            is_ready(pin!(nudges.wait()), &mut context)
        };
        let at = |now_ms| {
            let pause = registry.paused(move || now_ms);
            pause.map(|pause| (pause.left_ms, pause.writes_only))
        };

        let hold = registry.hold_writes().unwrap();
        assert!(registry.hold_writes().is_none(), "one at a time");
        assert_eq!(at(1000), Some((FOR_NOW, true)));
        registry.unpause();
        assert_eq!(at(1000), Some((FOR_NOW, true)));
        assert!(!was_nudged(), "nobody can go on");

        registry.pause(1000, 500, false);
        assert_eq!(at(1200), Some((300, false)));
        assert_eq!(at(1500), Some((FOR_NOW, true)));
        registry.pause(2000, 500, true);
        assert_eq!(at(2100), Some((FOR_NOW, true)));
        hold.hold_all();
        assert_eq!(at(2100), Some((FOR_NOW, false)));
        assert!(!was_nudged());
        hold.hold_only_writes();
        assert!(was_nudged(), "whoever only reads can go on");
        assert_eq!(at(2100), Some((FOR_NOW, true)));
        hold.hold_all();
        registry.unpause();
        assert!(was_nudged());
        assert_eq!(at(2100), Some((FOR_NOW, false)));

        registry.pause(2200, 500, true);
        drop(hold);
        assert!(was_nudged());
        assert_eq!(at(2300), Some((400, true)));
        assert_eq!(at(2700), None);
        let _hold = registry.hold_writes().unwrap();
        assert_eq!(at(2700), Some((FOR_NOW, true)), "only writes again");
    }
}
