// SPDX-License-Identifier: MIT OR Apache-2.0
//! Per-connection state (PROTOCOL.md "per-connection state machine",
//! CONNECTION_LIFECYCLE.md).
//!
//! A connection's state is shard-core-local; there is no cross-core sharing
//! (ADR-0002). It holds the negotiated protocol version, the selected DB, the
//! authenticated flag, and the per-connection client id. What other clients can
//! see of it is in its [`ClientHandle`].

use crate::acl::{DEFAULT_USER, User};
use crate::tracking::{self, OnBehalf, Tracking};
use bytes::Bytes;
use ironcache_observe::ClientHandle;
use ironcache_observe::clients::{Activity, flag};
use ironcache_protocol::{ErrorReply, ProtoVersion, Request};
use ironcache_storage::WatchEntry;
use std::collections::HashSet;
use std::sync::Arc;

/// Which replies a client wants (`CLIENT REPLY`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReplyMode {
    /// All of them.
    #[default]
    On,
    /// None, until it asks for them again.
    Off,
    /// Neither the one to this command nor the one to the next.
    SkipNext,
    /// Not the one to this command.
    SkipThis,
}

/// The mutable state of a single client connection.
///
/// It carries several independent boolean flags (authenticated / should_close /
/// in_multi / dirty_exec), each a distinct connection-lifecycle bit rather than a
/// bit-field to pack; the `struct_excessive_bools` lint is allowed for this reason.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone)]
pub struct ConnState {
    /// Monotonic per-process client id (CLIENT ID / HELLO `id`).
    pub id: u64,
    /// This client as the others see it. Its address and its names are only there.
    pub client: Arc<ClientHandle>,
    /// The negotiated protocol version (RESP2 until `HELLO 3`).
    pub proto: ProtoVersion,
    /// The selected logical database index.
    pub db: u32,
    /// The [`command_number`](crate::command_stats::command_number) of its last command.
    pub last_command: usize,
    /// `CLIENT REPLY`: which replies the client wants.
    pub reply_mode: ReplyMode,
    /// The number of this node's role ([`SlotMap::role_number`](ironcache_cluster::SlotMap::role_number)) when it began
    /// with the first write whose reply has not been sent yet, if there is one, and if another node can take the place
    /// of this one.
    pub wrote_as: Option<u64>,
    /// The same number for its last write, also if that had no reply. `WAIT` is about that one.
    pub last_wrote_as: Option<u64>,
    /// `CLIENT NO-EVICT ON`.
    pub no_evict: bool,
    /// `CLIENT NO-TOUCH ON`.
    pub no_touch: bool,
    /// Whether the connection has authenticated. When no password is configured
    /// the connection is authenticated from the start (Redis behavior).
    pub authenticated: bool,
    /// The ACL user this connection is AUTHENTICATED AS (#106), cached at AUTH time so the
    /// per-command authorization check reads it LOCK-FREE (no ACL-registry lock on the data
    /// path). `None` means "the implicit all-permissive default user": a connection that is
    /// authenticated without an explicit ACL user (the no-ACL / legacy-requirepass posture)
    /// carries `None`, and the enforcement layer treats `None` as full access -- so the
    /// default deployment is byte-identical (no per-command ACL cost). `AUTH <user> <pass>`
    /// (or the requirepass `AUTH <pass>` resolving the narrowed `default`) caches the
    /// resolved `Arc<User>` here; RESET / a re-AUTH replaces it.
    pub acl_user: Option<Arc<User>>,
    /// The NAME of the ACL user this connection is authenticated as (#106, F1 live revocation).
    /// `"default"` on a fresh connection (the implicit identity, even with `acl_user == None`),
    /// updated to the resolved user's name at AUTH time and reset to `"default"` by RESET. The
    /// per-command path needs the name to RE-RESOLVE the user by name when the registry
    /// generation moves (`acl_user` alone, being `None` for an all-permissive default, does not
    /// carry it). A mid-session `ACL SETUSER default ...` therefore reaches a never-AUTHed
    /// no-requirepass connection too (it is still the `"default"` identity).
    pub acl_user_name: String,
    /// The ACL-registry GENERATION the cached `acl_user` was resolved against (#106, F1). The
    /// per-command enforcement path does ONE relaxed load of the live registry generation and
    /// compares it to this; on a MISMATCH (a mutation happened) it re-resolves `acl_user` by
    /// `acl_user_name` and updates this. On the no-ACL path the generation never moves, so this
    /// stays equal and the hot path is a single integer compare.
    pub acl_user_gen: u64,
    /// Whether to close the connection once its pending reply is out: it asked to (QUIT), or an ACL
    /// change took away its user or a channel it listens to.
    pub should_close: bool,
    /// Whether the connection is inside a transaction (`MULTI` opened, `EXEC`/
    /// `DISCARD`/`RESET` not yet seen). While `true`, every non-control command is
    /// QUEUED rather than executed (TRANSACTIONS.md "queue then apply", PR-10a).
    pub in_multi: bool,
    /// The staged commands awaiting `EXEC`, in arrival order. Each is the parsed
    /// [`Request`] cloned at queue time; `EXEC` replays them in order against the
    /// already-borrowed store (no re-borrow, no rollback). Empty unless `in_multi`.
    pub queued: Vec<Request>,
    /// The memory that `queued` takes, which has a limit ([`Self::queue`]).
    queued_bytes: usize,
    /// Whether a command that failed validation at queue time (unknown command or a
    /// table-arity error) has dirtied the transaction. When `true`, `EXEC` refuses the
    /// whole batch with `-EXECABORT` and applies nothing, faithful to Redis
    /// (TRANSACTIONS.md "queue-time command errors abort the whole batch"). WATCH's
    /// dirty-CAS abort is a SEPARATE mechanism (the `watch` snapshot list below, PR-10b):
    /// it makes EXEC return a null array, NOT EXECABORT, and does not set this flag.
    pub dirty_exec: bool,
    /// The WATCHed-key snapshots for this connection (TRANSACTIONS.md per-key dirty-CAS,
    /// PR-10b). Each [`WatchEntry`] is the version + present/absent snapshot taken at
    /// `WATCH` time on the connection's accept shard. At `EXEC` the dispatcher
    /// revalidates every entry against the store: if any is dirty, EXEC returns a null
    /// array and applies nothing. The list is cleared (and the store deregistered via
    /// `Watch::unwatch`) by `EXEC` (every exit path), `UNWATCH`, `DISCARD`, `RESET`, and
    /// a connection close. Empty unless the connection has an active WATCH set.
    ///
    /// These are the keys on this connection's own shard. The others are in
    /// [`Self::watch_elsewhere`].
    pub watch: Vec<WatchEntry>,
    /// The watched keys of other shards, each with its shard: the store that knows whether the key
    /// has changed is there.
    pub watch_elsewhere: Vec<(usize, WatchEntry)>,
    /// Watches on other shards that are over ([`Self::clear_watch`]). This crate cannot reach those
    /// shards, so the serve loop takes the entries from here and tells them.
    pub unwatch_elsewhere: Vec<(usize, WatchEntry)>,
    /// Whether the open transaction has a command that needs more than this connection's own shard.
    /// Then the serve loop runs its `EXEC`. The serve loop sets it.
    pub txn_leaves_home: bool,
    /// A `BGSAVE` in the transaction that is running has asked for a save. The serve loop looks here when
    /// the transaction is over.
    pub save_wanted: bool,
    /// The exact channels this connection is SUBSCRIBEd to (classic Pub/Sub, SERVER_PUSH.md
    /// #20, PR 91a). Holds only the channel NAMES (the per-shard subscription table in the
    /// serve layer holds the `Send` push sender); a connection is "in subscribe mode" when
    /// this or [`Self::sub_patterns`] is non-empty ([`Self::is_subscriber`]). It drives the
    /// disconnect-cleanup deregistration (the serve loop removes this connection from each
    /// named channel in the shard table). The push SENDER deliberately lives in the serve
    /// layer, NOT here: it is a tokio handle, and this crate carries no tokio dependency.
    pub sub_channels: HashSet<Bytes>,
    /// The PSUBSCRIBE patterns this connection is subscribed to (SERVER_PUSH.md).
    pub sub_patterns: HashSet<Bytes>,
    /// The SHARD channels this connection is SSUBSCRIBEd to (sharded Pub/Sub, #410). A SEPARATE
    /// namespace from [`Self::sub_channels`]; the SSUBSCRIBE confirmation count is the size of
    /// THIS set only (Redis reports the shard-channel count, not the channels+patterns total).
    /// Drives the disconnect-cleanup deregistration from the serve layer's `shard_channels` table.
    /// A connection holding any shard subscription is "in subscribe mode" ([`Self::is_subscriber`]).
    pub sub_shard_channels: HashSet<Bytes>,
    /// How the keys of this client are tracked (`CLIENT TRACKING`), if they are. Its own shard and the
    /// others have a copy.
    pub tracking: Option<Box<Tracking>>,
    /// The other shards do not know yet that [`Self::tracking`] has changed. This crate cannot reach
    /// them, so the serve loop looks here and tells them.
    pub tracking_changed: bool,
    /// The per-connection CLUSTER read-only bit (REPLICA_READ.md #147, HA-7d). `false` (read
    /// -write) by default; `READONLY` sets it, `READWRITE` clears it. On a REPLICA node, a keyed
    /// READ for a slot this node replicates is served LOCALLY only when this bit is set; otherwise
    /// (or for any WRITE) the replica returns `-MOVED` to the slot owner. The bit is independent of
    /// node role, so on a non-replica / standalone node it is harmless (the routing only consults
    /// it on the cold replica-read path). RESET clears it back to read-write (Redis parity).
    pub readonly: bool,
    /// The per-connection ONE-SHOT `ASKING` flag (HA-6 online slot migration). `ASKING` sets it;
    /// the VERY NEXT command consumes it (whether or not it was a keyed command). When set, a keyed
    /// command on a slot THIS node is IMPORTING is served LOCALLY instead of being redirected with
    /// `-MOVED` to the (still-)owner -- this is the second leg of an `-ASK` redirect (the client
    /// sends `ASKING` then re-issues the command at the destination). It is independent of node role
    /// and consulted ONLY on the cold migration redirect path, so a non-importing / standalone node
    /// is unaffected. RESET clears it (Redis parity), and the router clears it after each command.
    pub asking: bool,
    /// The TRANSACTION-SCOPED `ASKING` state for the in-`MULTI` QUEUE-TIME cluster redirect (HA-6).
    /// The one-shot [`Self::asking`] is consumed PER COMMAND at the top of the router (so it can
    /// never LEAK past a command), which means the flag a client set with `ASKING` BEFORE `MULTI`
    /// would otherwise be gone by the time the transaction's commands are QUEUED. Redis keeps the
    /// single `CLIENT_ASKING` flag live across the MULTI queueing phase (its cluster redirect runs
    /// at queue time, BEFORE the flag is cleared per executed command), so an `ASKING; MULTI; <cmd
    /// on an IMPORTING slot>; EXEC` queues + serves on the importing destination. We mirror that by
    /// CARRYING the ASKING in effect when `MULTI` opens into this transaction-scoped field: the
    /// queue-time redirect in `route_in_multi` consults THIS (not the per-command one-shot) so every
    /// command queued inside the transaction honors the pre-MULTI `ASKING`. It is bounded to the
    /// transaction lifetime -- `enter_multi` initializes it from the pre-MULTI one-shot, and
    /// `clear_txn` / `reset` clear it on EXEC / DISCARD / RESET -- so it can NEVER leak past the
    /// transaction (the leak-fix invariant is preserved). On a non-cluster / non-migrating node it
    /// is always `false` and is consulted only on the cold migration redirect, so the default path
    /// is unaffected.
    pub txn_asking: bool,
}

impl ConnState {
    /// The state of a new connection that the node does not know about ([`Self::of`]).
    #[must_use]
    pub fn new(
        id: u64,
        default_proto: ProtoVersion,
        requires_auth: bool,
        addr: String,
        laddr: String,
    ) -> Self {
        let client = ClientHandle::new(id, addr, laddr, -1, 0);
        Self::of(Arc::new(client), default_proto, requires_auth)
    }

    /// Construct the initial state for the new connection of `client`.
    ///
    /// `requires_auth` is whether a password is configured; if not, the connection
    /// starts authenticated (Redis: with no `requirepass`, every connection is
    /// effectively authenticated as the default user).
    #[must_use]
    pub fn of(client: Arc<ClientHandle>, default_proto: ProtoVersion, requires_auth: bool) -> Self {
        DEFAULT_USER.clone_into(&mut client.names().user);
        ConnState {
            id: client.id,
            client,
            proto: default_proto,
            db: 0,
            last_command: 0,
            reply_mode: ReplyMode::On,
            wrote_as: None,
            last_wrote_as: None,
            no_evict: false,
            no_touch: false,
            authenticated: !requires_auth,
            // No explicit ACL user on a fresh connection: the implicit all-permissive default
            // (full access) until an `AUTH <user> <pass>` caches a narrowed identity. On the
            // no-ACL path this stays `None` for the connection's life, so enforcement is skipped
            // and the default path is byte-identical (#106).
            acl_user: None,
            // A fresh connection is the implicit `default` identity (F1): the name is set even
            // when `acl_user` is `None`, so a mid-session `ACL SETUSER default ...` re-resolves
            // for it. AUTH overwrites it with the resolved user's name.
            acl_user_name: DEFAULT_USER.to_owned(),
            // Cached generation starts at 0 (the boot generation); the first command compares it
            // against the live registry generation and re-resolves only if a mutation has moved it.
            acl_user_gen: 0,
            should_close: false,
            in_multi: false,
            queued: Vec::new(),
            queued_bytes: 0,
            dirty_exec: false,
            watch: Vec::new(),
            watch_elsewhere: Vec::new(),
            unwatch_elsewhere: Vec::new(),
            txn_leaves_home: false,
            save_wanted: false,
            sub_channels: HashSet::new(),
            sub_patterns: HashSet::new(),
            sub_shard_channels: HashSet::new(),
            tracking: None,
            tracking_changed: false,
            // Read-write by default (the strong-read behavior unmodified clients expect); a client
            // opts into replica reads with READONLY (REPLICA_READ.md #147).
            readonly: false,
            // No ASKING pending on a fresh connection (HA-6); set only by an explicit ASKING.
            asking: false,
            // No transaction in flight on a fresh connection, so no transaction-scoped ASKING.
            txn_asking: false,
        }
    }

    /// Go back to being the `default` user, as a new connection is (#106): the client has to log in
    /// again to be anyone else, or to do anything at all when a login is required.
    ///
    /// The cached rights are those of a server without any ACL, and generation 0 says exactly that.
    /// Once a user has been set up the registry is past it, so the next command looks up what the
    /// `default` user may do NOW. Keeping the old generation here would skip that lookup, and hand a
    /// restricted user who sends RESET the full rights cached below.
    pub fn log_out(&mut self, requires_auth: bool) {
        self.authenticated = !requires_auth;
        self.acl_user = None;
        // Reuse the existing allocation rather than reassign (clippy::assigning_clones).
        self.acl_user_name.clear();
        self.acl_user_name.push_str(DEFAULT_USER);
        self.acl_user_gen = 0;
        self.publish_user();
    }

    /// Tell the other clients who this one is logged in as.
    pub(crate) fn publish_user(&self) {
        self.acl_user_name.clone_into(&mut self.client.names().user);
    }

    /// Tell the other clients what this one is doing. Nobody else can look at this state.
    pub fn publish(&self) {
        let tracking = self.tracking.as_deref();
        let is_bcast = tracking.is_some_and(|tracking| tracking.bcast);
        let redirect_is_gone = tracking.is_some_and(|tracking| tracking.redirect_is_gone);
        let flags = [
            (self.proto == ProtoVersion::Resp3, flag::RESP3),
            (tracking.is_some(), flag::TRACKING),
            (is_bcast, flag::BCAST),
            (redirect_is_gone, flag::REDIRECT_IS_GONE),
            (self.readonly, flag::READONLY),
            (self.no_evict, flag::NO_EVICT),
            (self.no_touch, flag::NO_TOUCH),
        ];
        let flags = flags.map(|(is_set, flag)| if is_set { flag } else { 0 });
        self.client.publish(Activity {
            db: u64::from(self.db),
            sub: self.sub_channels.len() as u64,
            psub: self.sub_patterns.len() as u64,
            ssub: self.sub_shard_channels.len() as u64,
            multi: if self.in_multi {
                1 + self.queued.len() as u64
            } else {
                0
            },
            watch: (self.watch.len() + self.watch_elsewhere.len()) as u64,
            multi_mem: self.queued_bytes as u64,
            flags: flags.iter().sum(),
            redir: tracking
                .and_then(|tracking| tracking.redirect.as_ref())
                .map_or(0, |target| target.id),
            cmd: self.last_command as u64,
        });
    }

    /// Track the keys of this client like this from now on, or not at all.
    pub fn track(&mut self, tracking: Option<Tracking>) {
        if self.tracking.is_none() && tracking.is_none() {
            return;
        }
        tracking::set(&self.client, tracking.as_ref());
        self.tracking = tracking.map(Box::new);
        self.tracking_changed = true;
    }

    /// For whom a shard works that runs a command of this client now.
    #[must_use]
    pub fn on_behalf(&self) -> OnBehalf {
        self.tracking
            .as_deref()
            .map_or(OnBehalf::NOBODY, |tracking| tracking.on_behalf(self.id))
    }

    /// `command` is over, and with it what a `CLIENT CACHING` before it was about: that is the next
    /// command, or the next transaction with all of its commands.
    pub fn end_caching(&mut self, command: &[u8]) {
        if let Some(tracking) = &mut self.tracking {
            if !self.in_multi && !command.eq_ignore_ascii_case(b"CLIENT") {
                tracking.caching = false;
            }
        }
    }

    /// Whether there was a `CLIENT CACHING`, and the command that it is about has not run yet.
    #[must_use]
    pub fn is_caching(&self) -> bool {
        let tracking = self.tracking.as_deref();
        tracking.is_some_and(|tracking| tracking.caching)
    }

    /// Whether the client does not want the reply to the command that has just run. This has to be asked
    /// once after each command.
    pub fn hides_reply(&mut self) -> bool {
        self.reply_mode = match self.reply_mode {
            ReplyMode::On => return false,
            ReplyMode::Off => ReplyMode::Off,
            ReplyMode::SkipNext => ReplyMode::SkipThis,
            ReplyMode::SkipThis => ReplyMode::On,
        };
        true
    }

    /// Reset the connection to a fresh post-handshake baseline (RESET command):
    /// proto back to RESP2, DB 0, name cleared, transaction state cleared (RESET
    /// inside a MULTI aborts it, matching Redis). Authentication is dropped if a
    /// password is configured (`requires_auth`).
    pub fn reset(&mut self, requires_auth: bool) {
        self.proto = ProtoVersion::Resp2;
        self.db = 0;
        // Its library is still the same one (Redis keeps that, too).
        self.client.names().name.clear();
        self.reply_mode = ReplyMode::On;
        self.no_evict = false;
        self.no_touch = false;
        self.log_out(requires_auth);
        self.clear_txn();
        // RESET exits subscribe mode (Redis: RESET unsubscribes from all channels/patterns).
        // This clears the CONNECTION-side membership only; the serve layer deregisters the
        // matching shard-table entries (it owns the push senders) when it observes the
        // connection leave subscribe mode, the same split as the disconnect-cleanup path.
        self.sub_channels.clear();
        self.sub_patterns.clear();
        self.sub_shard_channels.clear();
        self.track(None);
        // RESET clears the CLUSTER read-only bit back to read-write (Redis parity).
        self.readonly = false;
        // RESET clears any pending one-shot ASKING (HA-6): a fresh baseline never carries a stale
        // ASKING into the next command. `clear_txn` (called above) already cleared the
        // transaction-scoped `txn_asking`, so a RESET inside a MULTI cannot carry ASKING forward.
        self.asking = false;
        // should_close intentionally not touched by RESET.
    }

    /// Whether the connection is in SUBSCRIBE mode (SERVER_PUSH.md #20): it has at least one
    /// active channel or pattern subscription. In RESP2 this mode RESTRICTS the allowed
    /// commands (the subscribe-mode gate in `dispatch`); in RESP3 there is no restriction. It
    /// also selects the serve loop's `select!` idle-wait (drain pushes vs read commands) and
    /// the PING reply shape, so the non-subscriber hot path stays untouched.
    #[must_use]
    pub fn is_subscriber(&self) -> bool {
        !self.sub_channels.is_empty()
            || !self.sub_patterns.is_empty()
            || !self.sub_shard_channels.is_empty()
    }

    /// Whether the connection's user may (still) listen to everything it is subscribed to.
    #[must_use]
    pub(crate) fn may_stay_subscribed(&self) -> bool {
        self.acl_user.as_ref().is_none_or(|user| {
            let mut channels = self.sub_channels.iter().chain(&self.sub_shard_channels);
            channels.all(|c| user.can_access_channel(c))
                && self
                    .sub_patterns
                    .iter()
                    .all(|p| user.can_access_channel_pattern(p))
        })
    }

    /// Enter the transaction (queueing) state for a fresh `MULTI`: mark `in_multi`
    /// and clear any stale queue/dirty flag from a prior transaction so the new
    /// transaction starts clean (TRANSACTIONS.md, PR-10a).
    ///
    /// `txn_asking` is deliberately NOT touched here: the ASKING in effect when `MULTI`
    /// opens is the PRE-MULTI one-shot, which the router has already consumed by the time
    /// dispatch reaches this arm (HA-6). The router therefore records it into `txn_asking`
    /// for the MULTI command BEFORE this runs, and a prior transaction's `txn_asking` was
    /// already cleared by `clear_txn` / `reset` -- so a fresh transaction's `txn_asking`
    /// reflects exactly the pre-MULTI ASKING with no stale carry.
    pub fn enter_multi(&mut self) {
        self.in_multi = true;
        self.drop_queue();
        self.dirty_exec = false;
        self.txn_leaves_home = false;
    }

    /// Queue a command of the open transaction.
    ///
    /// The queue holds input that has not been used yet, so it may grow as large as a connection's
    /// input buffer: `limit` bytes, or any size if that is 0. A transaction that needs more is given
    /// up. The command gets an error, and `EXEC` will refuse the transaction.
    pub(crate) fn queue(&mut self, req: &Request, limit: u64) -> Result<(), ErrorReply> {
        if self.dirty_exec {
            return Ok(()); // It will be refused anyway, so there is no use in keeping more of it.
        }
        self.queued_bytes += req
            .args
            .iter()
            .map(|arg| size_of::<Bytes>() + arg.len())
            .sum::<usize>();
        if limit > 0 && self.queued_bytes as u64 > limit {
            self.drop_queue();
            self.dirty_exec = true;
            return Err(ErrorReply::txn_too_large());
        }
        self.queued.push(with_its_own_memory(req));
        Ok(())
    }

    fn drop_queue(&mut self) {
        // Give the memory back: a connection may never need as much again.
        self.queued = Vec::new();
        self.queued_bytes = 0;
    }

    /// Leave the transaction state, dropping the staged queue and the dirty flag.
    /// Called by `EXEC` (after running or aborting the batch), `DISCARD`, and
    /// `RESET`. All the MULTI fields are cleared together so no stale queue leaks into
    /// the next command (TRANSACTIONS.md "exiting MULTI clears the queue").
    ///
    /// `txn_asking` (the HA-6 transaction-scoped ASKING for the in-MULTI queue-time
    /// cluster redirect) is cleared here too, so the pre-MULTI ASKING applies ONLY to the
    /// transaction it opened and can NEVER leak past EXEC / DISCARD / RESET into a later
    /// command -- the one-shot leak-fix invariant, extended across the transaction.
    pub fn clear_txn(&mut self) {
        self.in_multi = false;
        self.drop_queue();
        self.dirty_exec = false;
        self.txn_leaves_home = false;
        self.txn_asking = false;
    }

    /// Clear the WATCH snapshot list (TRANSACTIONS.md, PR-10b). This drops the
    /// connection-side snapshots ONLY; the dispatcher must deregister them from the store
    /// FIRST via `Watch::unwatch(&state.watch)` (the store holds the per-key watcher
    /// counts, which `ConnState` cannot reach), then call this. Invoked by `EXEC` (every
    /// exit path), `UNWATCH`, `DISCARD`, `RESET`, and a connection close, so a stale watch
    /// never lingers on either side.
    ///
    /// The entries of other shards move to [`Self::unwatch_elsewhere`], for the serve loop.
    pub fn clear_watch(&mut self) {
        self.watch.clear();
        self.unwatch_elsewhere.append(&mut self.watch_elsewhere);
    }
}

/// A copy of `request` that shares no memory with it. The arguments of a request are parts of the input
/// they arrived in, and any part keeps all of it alive, up to a gigabyte of other commands.
#[must_use]
pub fn with_its_own_memory(request: &Request) -> Request {
    let mut copy = Vec::with_capacity(request.args.iter().map(Bytes::len).sum());
    for arg in &request.args {
        copy.extend_from_slice(arg);
    }
    let mut copy = Bytes::from(copy);
    Request {
        args: request
            .args
            .iter()
            .map(|arg| copy.split_to(arg.len()))
            .collect(),
    }
}
