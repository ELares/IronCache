// SPDX-License-Identifier: MIT OR Apache-2.0
//! The serve loop of a connection ([`serve_connection`]): it decodes what the client sends, runs the commands
//! and sends the replies. It is the same for every kind of [`Connection`]. How it waits in between is in
//! `serve_wait.rs`.

use super::serve_input::Input;
use super::serve_turn::Turn;
use super::serve_wait::{ClientSide, PORTION, add_news, cut_off, held_up_for};
use super::{
    BlockPark, ClientRegistryGuard, ConnGateGuard, HomeShard, Hop, Hops, Parked, RoutePlan,
    adopt_metrics_cell, adopt_process_memory_gauge, ascii_upper, count_error,
    deregister_all_subscriptions, encode_into, end_watches, ensure_shard_started, hides_reply,
    is_queued, note_write, record_command, release_watches, route_and_dispatch, shard_env,
    shard_started_at, shard_state, shard_store, stop_tracking, tell_shards,
};
use crate::connection::{Connection, LargeValues};
use crate::coordinator;
use crate::keyspace_events::take_in;
use crate::pubsub::Listener;
use ironcache_env::Clock;
use ironcache_observe::clients::Nudges;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_runtime::{Meanwhile, Shutdown};
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{
    ConnState, DecodeOutcome, Limits, Outcome, ProtoVersion, Rest, Value, command_number,
    is_logged_out,
};
use std::os::fd::AsRawFd;
use std::sync::Arc;

// `too_many_lines` is allowed: this is the per-connection WIRING + read/dispatch/write loop --
// the shard-handle lazy-inits, the pipelined decode/route/flush loop, and the close-path cleanup
// (subscription deregistration + WATCH deregistration + counter close). Each is a documented step
// the connection lifecycle must run in one place; splitting it would scatter the loop's control
// flow across helpers that all need the same locals.
#[allow(clippy::too_many_lines)]
pub(crate) async fn serve_connection<C: Connection>(
    mut stream: C,
    home: ShardId,
    mut ctx: ServerContext,
    default_proto: ProtoVersion,
    mut inbox: coordinator::Inbox,
    persist: Option<Arc<crate::persist::PersistState>>,
    // Whether the server is to stop (#543). A connection that waits for something which may never come looks at it when it is
    // nudged, and closes ([`super::serve_wait::has_ended`]). The hot path never reads it.
    shutdown: Shutdown,
) {
    // TCP KEEPALIVE (Redis `tcp-keepalive`). As in Redis, a `CONFIG SET` of it only counts for new
    // connections.
    ironcache_runtime::set_keepalive(&stream, ctx.runtime.tcp_keepalive_secs());
    let env = shard_env();
    // Adopt THIS shard's metrics cell (OBSERVABILITY.md, #152) BEFORE `shard_state()` first builds
    // the `ShardState`, so its `ShardCounters` wrap the registry cell the metrics task reads. The
    // drain-loop boot usually adopts first; this is the idempotent fallback for a connection that
    // races ahead of the drain loop's first poll. A no-op when `/metrics` is disabled.
    adopt_metrics_cell(ctx.metrics_registry.as_ref(), home.index);
    // Adopt THIS shard's reference to the shared process-global allocator-memory gauge (PROD-SAFETY
    // #1/#2) so this shard's expiry tick publishes the live jemalloc figure the admission gate reads.
    adopt_process_memory_gauge(&ctx.process_memory);
    let state_rc = shard_state();
    let store_rc = shard_store(ctx.databases, ctx.info.maxmemory_policy);
    // Seed this shard store's collection-encoding thresholds (#40) from the runtime overlay (which
    // was itself seeded from the boot config). The store is built lazily with the COMPILED defaults;
    // this idempotent per-connection field write installs the BOOT-configured thresholds so a node
    // started with a non-default `*-max-listpack-*` (via TOML/env) honors it from the first command
    // (a later `CONFIG SET` then refreshes via the generation-change check in `maybe_hot_swap_policy`).
    store_rc
        .borrow_mut()
        .set_encoding_thresholds(ctx.runtime.encoding_thresholds());
    // Ensure this shard's background active-expiry timer is up (PR-3c, idempotent). The
    // canonical spawn point is now SHARD BOOT (the coordinator drain loop calls
    // `ensure_shard_started` before its recv loop, COORDINATOR.md #107: a key-owning shard
    // must reclaim even with no connection). This call is the same idempotent helper, so a
    // connection arriving before the drain loop's first poll still gets the timer started;
    // the EXPIRE_TASK_SPAWNED guard makes the duplicate call a no-op.
    ensure_shard_started(&ctx, &inbox, home.index);
    // Correct the context's started_at to this shard's boot instant.
    ctx.info.started_at = shard_started_at();

    // MAXCLIENTS gate (PROD-SAFETY #3, the connection-exhaustion DoS fix). Atomically admit this
    // connection against the process-GLOBAL live-connection count vs the `maxclients` ceiling (read
    // from the runtime overlay, so a `CONFIG SET maxclients` takes effect for new connections). When
    // the node is already AT the cap, reject: write the byte-exact Redis `-ERR max number of clients
    // reached` reply, then close, WITHOUT counting this connection (it was never admitted) and
    // WITHOUT entering the serve loop. `maxclients == 0` disables the cap (the pre-fix behavior).
    // This is a COLD accept-path check (once per connection, never per command). On admit, the
    // returned `ConnGateGuard` (L1) frees the slot on Drop -- on the normal close path, an early
    // return, OR a panic unwinding through the serve loop -- so a panic can never leak the slot.
    if !ctx.conn_gate.try_admit(ctx.runtime.maxclients()) {
        let mut reject = Vec::with_capacity(64);
        encode_into(
            &mut reject,
            &Value::Error(ironcache_server::ErrorReply::err(
                "max number of clients reached",
            )),
            default_proto,
        );
        // It is short enough to go out at once.
        let meanwhile = Meanwhile {
            input: &mut Vec::new(),
            limit: usize::MAX,
            taken: &|| {},
            arrived: &|_| {},
            may_go_on: &|| true,
        };
        let _ = stream.send(reject, LargeValues::default(), meanwhile).await;
        return;
    }
    // Admitted: hold the slot in an RAII guard so it is released on EVERY exit path (the normal
    // close below, any early return, or a panic). The guard lives for the rest of the function.
    let _conn_gate_guard = ConnGateGuard {
        gate: Arc::clone(&ctx.conn_gate),
    };

    state_rc.borrow_mut().counters.on_connection_open();

    // Register this connection in the node-level client registry (PROD-7), where the other clients see it
    // (CLIENT LIST) and reach it (CLIENT KILL and its relatives). The RAII guard deregisters it on every
    // exit path.
    let (addr, laddr) = ironcache_runtime::addresses(&stream);
    let fd = stream.as_fd().as_raw_fd();
    let now_ms = env.borrow().now().as_millis();
    let client = ctx.clients.register(addr, laddr, fd, now_ms);
    let _client_registry_guard = ClientRegistryGuard {
        registry: Arc::clone(&ctx.clients),
        id: client.id,
    };
    let mut nudges = Nudges::of(&client);
    let mut conn = ConnState::of(Arc::clone(&client), default_proto, ctx.requires_auth());

    // What others publish for this client (SERVER_PUSH.md).
    let counters = state_rc.borrow().counters.clone();
    let listener = Listener::new(Arc::clone(&client), Arc::clone(&ctx.runtime), counters);
    // How many messages come before the reply to the next command: those that were there when it was its turn. So
    // others cannot keep it from running by publishing more and more.
    let mut due = 0;

    // The decoder hardening Limits (#138): the `proto-max-bulk-len` ceiling is RUNTIME-SETTABLE, so
    // build the Limits from the live overlay at connection setup (a single cold relaxed load) rather
    // than the compiled default. A `CONFIG SET proto-max-bulk-len` then applies to NEWLY-accepted
    // connections; an established connection keeps the ceiling it was built with (re-reading per
    // decode would add a hot-path load for a knob that effectively never changes mid-connection).
    let limits = Limits {
        max_bulk_len: i64::try_from(ctx.runtime.proto_max_bulk_len()).unwrap_or(i64::MAX),
        ..Limits::default()
    };
    let mut input = Input::new(limits);
    let mut out: Vec<u8> = Vec::new();
    // What `out` leaves out, because it is sent right out of the store (#515).
    let mut large = LargeValues::default();
    // The commands that wait for other shards (#8). There are none between two batches.
    let mut hops = Hops::default();
    let mut turn = Turn::default();
    // The connection is closed as soon as the client has got the replies so far.
    let mut closes = false;

    // The parts of the connection that a wait is about.
    macro_rules! side {
        () => {
            ClientSide {
                ctx: &ctx,
                env: &env,
                state_rc: &state_rc,
                stream: &mut stream,
                conn: &mut conn,
                client: &client,
                nudges: &mut nudges,
                listener: &listener,
                shutdown: &shutdown,
                input: &mut input,
                hops: &mut hops,
                out: &mut out,
            }
        };
    }
    // The parts that a command is about.
    macro_rules! here {
        () => {
            HomeShard {
                ctx: &ctx,
                id: home,
                inbox: &inbox,
                env: &env,
                store_rc: &store_rc,
                state_rc: &state_rc,
                persist: persist.as_ref(),
            }
        };
    }
    // How many messages there are for the client, also about what its own last command has done on another shard.
    macro_rules! count_messages {
        () => {{
            if conn.is_subscriber() {
                take_in(&inbox, home.index);
            }
            listener.count()
        }};
    }
    // OUTPUT-BUFFER hard cap (PROD-SAFETY #5): whether the replies so far take more memory than
    // `output-buffer-limit` allows. The connection has to be closed then, and they are not sent (as Redis closes
    // a client over the limit). `0` disables the cap; the default is a high ceiling, so that a legitimate large
    // reply is never affected. A transaction has counted its replies itself, while it ran.
    macro_rules! is_too_much {
        () => {{
            let limit = ctx.runtime.output_buffer_limit();
            let bytes = out.len() + large.bytes() + conn.rest.bytes();
            let bytes = bytes.saturating_sub(listener.on_the_way());
            let is_too_much = conn.rest.is_too_much() || (limit > 0 && bytes as u64 > limit);
            if is_too_much {
                let counters = &state_rc.borrow().counters;
                cut_off(&client, counters, "output-buffer-limit", bytes, limit);
            }
            is_too_much
        }};
    }
    // Send the replies so far. `false` if the connection has to be closed.
    macro_rules! flush {
        () => {
            !is_too_much!() && turn.wait(side!().send(std::mem::take(&mut large))).await
        };
    }
    // Send the parked hops, and put the replies to them into `out`. Everything that is asked before a command
    // runs has been asked for them already: whether there is a CLIENT PAUSE, whether the slot is still here,
    // what the user may do. So nothing that can take long may come before this.
    //
    // Another command may be the next one afterwards, and there may be enough for the client. So whoever does this has to
    // begin again.
    macro_rules! drain_hops {
        () => {{
            let drained = hops.drain(here!(), &mut conn, &mut out);
            input.are_answered(turn.wait(drained).await);
        }};
    }

    // A batch is what the client has sent by now. Its commands run one after the other, and their replies are
    // sent together (pipelining).
    'conn: while turn.wait(side!().idle()).await {
        input.begin();
        loop {
            // However many commands there are, the client gets its replies in portions, and the others on this
            // shard get their turn.
            while turn.is_over()
                || out.len() + large.bytes() >= PORTION
                || hops.have_a_portion()
                || !conn.rest.is_empty()
            {
                if !hops.is_empty() {
                    // How long the replies take is up to the client.
                    drain_hops!();
                }
                if !flush!() {
                    break 'conn;
                }
                if turn.is_over() {
                    stream.give_way().await;
                    turn = Turn::default();
                }
                if !conn.rest.is_empty() {
                    // These are parts of one reply, so nothing else may come in between. That can take a while, too.
                    if client.is_killed() {
                        break 'conn;
                    }
                    conn.rest.put_next(&mut out, PORTION);
                    turn.goes_on(env.borrow().now());
                }
            }
            if closes {
                let _ = flush!();
                break 'conn;
            }
            input.take(hops.skip_answered());
            match input.next(is_logged_out(&ctx, &conn)) {
                DecodeOutcome::Complete { request, consumed } => {
                    // CLIENT KILL (PROD-7): as in Redis, no other command begins, and the client does
                    // not get the replies either that it has not been sent yet.
                    if client.is_killed() {
                        break 'conn;
                    }
                    // BARRIER (#8): a command that will not itself be parked as a hop must see every
                    // parked hop ahead of it APPLIED, so send and answer them before it starts. The
                    // parked hops have not been sent yet at this point, and even a command on this
                    // connection's own shard would otherwise overtake them.
                    let plan = RoutePlan::new(&ctx, &conn, &request, home);
                    // A long run is not allowed to grow any further either.
                    if hops.is_one_before() && (hops.are_enough() || !plan.joins_hop_run(&conn)) {
                        drain_hops!();
                        continue;
                    }
                    // CLIENT PAUSE (#388). Whoever has asked for the pause gets its reply when the
                    // commands are done that got past this point before (`session::wait_for_all`). So
                    // nothing may be awaited from here until the command runs. (One that will not run at
                    // all is refused right away.)
                    if plan.refusal.is_none() && held_up_for(&ctx, &env, &conn, &request).is_some()
                    {
                        // What came before this command must not wait, too.
                        if hops.is_one_before() {
                            drain_hops!();
                            continue;
                        }
                        conn.last_command = command_number(&plan.cmd_upper, &request);
                        if !flush!() || !turn.wait(side!().until_unpaused(&request)).await {
                            break 'conn;
                        }
                        // Begin again with this command. Its key may belong to somebody else by now.
                        continue;
                    }
                    // What others had for the client by now comes before the reply to this command, but not
                    // before one that is there already (`Hops::waiting`).
                    if hops.waiting() == 0 {
                        if due == 0 {
                            due = count_messages!();
                        }
                        let Some(left) = add_news(&ctx, &mut conn, &listener, due, &mut out) else {
                            break 'conn;
                        };
                        due = left;
                        if due > 0 {
                            // That is a portion. Come back to this command when it has been sent.
                            turn.goes_on(env.borrow().now());
                            continue;
                        }
                    }
                    // The SLOWLOG (PROD-7) has a command that takes this long, by the setting of the moment
                    // when it begins. There is none if this is negative.
                    let slow_threshold = ctx.slowlog.log_slower_than_micros();
                    // COMMANDSTATS (#413): each command is timed once, for this and for all other hooks,
                    // since each look at the clock is a few percent of what a small one costs.
                    let cmd_start = env.borrow().now();
                    turn.goes_on(cmd_start);
                    // The offset where THIS command's reply will be appended, so the commandstats
                    // hook can tell an error reply (leading `-`) from a success without re-parsing.
                    let out_before = out.len();
                    // CLIENT TRACKING: whatever the shards do now, they do for this client.
                    inbox.work_for(conn.on_behalf());
                    let wrote_as = plan.writes_as(&ctx, &conn);
                    // Route + dispatch one decoded request (COORDINATOR.md #107, Stage 1),
                    // appending its encoded reply to `out`; returns whether to close (QUIT).
                    // Factored out of the serve loop so the connection loop stays small.
                    // `block_request` is set by a blocking command that has to wait; it stays `None` for
                    // every other one (the hot path), so this is a single stack write per command.
                    let mut block_request: Option<BlockPark> = None;
                    // CROSS-SHARD HOP OVERLAP (#8): route_and_dispatch sets this when the command is a
                    // single-key REMOTE hop, which it does not send -- we park it and drain
                    // the run before the next barrier or at the end of the batch, instead of blocking here
                    // on the cross-thread round-trip (which serialized N pipelined hops into 2N wakeups and
                    // made 2 shards slower than 1).
                    let mut deferred_hop = coordinator::HopOutcome::NotHop;
                    let close = route_and_dispatch(
                        &ctx,
                        &mut conn,
                        home,
                        &inbox,
                        &listener,
                        &env,
                        &store_rc,
                        &state_rc,
                        persist.as_ref(),
                        &request,
                        plan,
                        &mut out,
                        &mut block_request,
                        &mut deferred_hop,
                    )
                    .await;
                    // #8 OVERLAP: a DEFERRED remote hop -- park it and keep decoding, so the next
                    // command's hop is issued while this owner works. `out` is UNTOUCHED (the reply
                    // comes later, in order), so FIFO on the wire is preserved. A hop is never a
                    // blocking command and never closes the connection, so we skip the hooks + park +
                    // close handling and go straight to the next command; its hooks run at drain time.
                    if let coordinator::HopOutcome::Deferred(shard) = deferred_hop {
                        let hop = Hop {
                            shard,
                            request,
                            begin: cmd_start,
                            slow_threshold,
                            silent: conn.hides_reply(),
                            wrote_as,
                        };
                        hops.park(consumed, hop);
                        input.take(consumed);
                        continue;
                    }
                    // A `GET` may have left a large value in the store. Then its key is on this shard, so it
                    // was not parked, and nothing has been awaited since it ran.
                    let (large_before, large_bytes_before) = (large.count(), large.bytes());
                    if C::SENDS_FROM_STORE {
                        large.add_new();
                    }
                    let cmd_end = env.borrow().now();
                    turn.goes_on(cmd_end);
                    let cmd_elapsed_us =
                        u64::try_from(cmd_end.saturating_duration_since(cmd_start).as_micros())
                            .unwrap_or(u64::MAX);
                    let reply = &out[out_before..];
                    if is_queued(&conn, reply) {
                        conn.last_command =
                            command_number(&ascii_upper(request.command()), &request);
                    } else {
                        let outcome = Outcome::of(&request, reply);
                        let reply_bytes = reply.len() + large.bytes() - large_bytes_before;
                        conn.last_command = record_command(
                            here!(),
                            &conn,
                            &request,
                            outcome,
                            cmd_elapsed_us,
                            reply_bytes as u64,
                            slow_threshold,
                        );
                    }
                    conn.end_caching(request.command());
                    let silent = hides_reply(&mut conn, &request, &out[out_before..]);
                    if silent {
                        out.truncate(out_before);
                        large.truncate(large_before);
                        conn.rest = Rest::default();
                    }
                    // REFUSED HOP: there are others in the line, so this command was planned as one of them, but
                    // got an error at a gate (no permission, moved slot, ...) and changed nothing. Its reply comes
                    // behind theirs.
                    if !hops.is_empty() {
                        hops.refuse(consumed, out.split_off(out_before), conn.last_command);
                        input.take(consumed);
                        if close {
                            // The user is gone. So what the shards do not get to now must not run any more.
                            drain_hops!();
                            let _ = flush!();
                            break 'conn;
                        }
                        continue;
                    }
                    note_write(&mut conn, wrote_as, &out[out_before..]);
                    // The watches of a transaction that is over, on other shards.
                    if !conn.unwatch_elsewhere.is_empty() {
                        release_watches(&inbox, &mut conn).await;
                    }
                    if conn.tracking_changed {
                        tell_shards(home, &inbox, &mut conn).await;
                    }
                    input.advance(consumed);
                    // BLOCKING COMMANDS (BLOCKING_COMMANDS.md): this one has to wait. That happens here,
                    // where the stream is, so that it is noticed when the client goes away.
                    if let Some(park) = block_request {
                        drop(request);
                        let here = here!();
                        // The replies to the commands before it must not wait.
                        if !flush!() {
                            park.give_up(here).await;
                            break 'conn;
                        }
                        // #661: count this connection in the node-wide `blocked_clients` gauge for as
                        // long as it waits. The guard clones the shard counters cell (no borrow held
                        // across the await) and decrements on Drop, however the wait ends. Whoever sees
                        // it there can unblock it, so that comes first.
                        let _waits = client.waits();
                        let _blocked = state_rc.borrow().counters.block_guard();
                        let parked = Parked {
                            home: here,
                            side: side!(),
                        };
                        let Some(reply) = turn.wait(parked.wait(park)).await else {
                            break 'conn;
                        };
                        if let Value::Error(error) = &reply {
                            count_error(&state_rc, error);
                        }
                        let begin = out.len();
                        if !silent {
                            encode_into(&mut out, &reply, conn.proto);
                        }
                        note_write(&mut conn, wrote_as, &out[begin..]);
                        continue;
                    }
                    // Before the reply to the next command makes it even more (#529).
                    if is_too_much!() {
                        break 'conn;
                    }
                    closes = close;
                }
                DecodeOutcome::Incomplete { .. } => {
                    if hops.is_empty() {
                        break;
                    }
                    drain_hops!();
                }
                DecodeOutcome::Error(e) => {
                    // Protocol error: write it and close the connection (hardening). #8: FIRST drain
                    // any pending cross-shard hops so the replies for the VALID commands that preceded
                    // the malformed frame still go out (in order) before the error + close -- otherwise
                    // the overlap would silently drop them (the inline path flushed them).
                    if !hops.is_empty() {
                        drain_hops!();
                        continue;
                    }
                    count_error(&state_rc, &e);
                    if !conn.hides_reply() {
                        encode_into(&mut out, &Value::Error(e), conn.proto);
                    }
                    let _ = flush!();
                    break 'conn;
                }
            }
        }

        // What others have for the client goes along with the replies. If that is more than a portion, the rest
        // comes after them.
        let due = count_messages!();
        if add_news(&ctx, &mut conn, &listener, due, &mut out).is_none() {
            break;
        }

        // Now send the replies, and wait for the next commands. Messages from others are sent in the meantime,
        // but only after the replies (SERVER_PUSH.md).
        if !flush!() {
            break;
        }
    }

    // Nobody has to tell this client anything any more.
    deregister_all_subscriptions(&conn, &inbox, home.index);

    // Connection close: deregister this connection's WATCHes from the shard store
    // (TRANSACTIONS.md, PR-10b). `ConnState` holds the watch SNAPSHOTS but not the store
    // handle (the store carries the per-key watcher counts), so the deregistration is
    // done explicitly here in the serve loop before `conn` drops. This is the only exit
    // that bypasses the dispatch arms (which deregister on EXEC/DISCARD/UNWATCH/RESET), so
    // it prevents a watch from lingering in the store after a client disconnects mid-WATCH
    // (a QUIT, an error close, or the peer closing the socket all land here). A no-op when
    // the connection has no active watch set. Borrow the store separately from the state
    // counter borrow below (distinct RefCells, no alias).
    end_watches(&store_rc, &mut conn);
    release_watches(&inbox, &mut conn).await;
    stop_tracking(home, &inbox, &mut conn).await;
    state_rc.borrow_mut().counters.on_connection_close();
    // This connection's slot in the process-GLOBAL connection gate (PROD-SAFETY #3) is released by
    // the `_conn_gate_guard` RAII guard on Drop (L1) as this function returns, keeping the live count
    // accurate so the `maxclients` cap is enforced against a true figure over the node's lifetime.
    // The guard also covers any earlier return / panic, which the prior bare `release()` here did
    // not (a panic would have leaked the slot permanently).
}

#[cfg(test)]
mod tests {
    //! What the loop does with replies that are too long for one go. `tests/pipelines.rs` and `tests/conn_limits.rs` look at
    //! the same from outside.
    use super::*;
    use crate::coordinator::{build_inboxes, this_shards_store};
    use crate::serve::ENDLESS;
    use crate::test_shard::{on_a_shard, run};
    use crate::test_support::context_of;
    use ironcache_config::Config;
    use std::cell::Cell;
    use std::io;
    use std::os::fd::{AsFd, BorrowedFd};
    use std::rc::Rc;
    use tokio::net::{TcpListener, TcpStream};

    fn one_shard() -> ServerContext {
        context_of(Config {
            shards: 1,
            ..Config::default()
        })
    }

    /// The connection of a client that takes everything at once, and leaves when it has got the replies to `commands`. So
    /// nobody ever waits for it, and the others on the shard only get their turn if it gives way.
    struct Greedy<F> {
        /// It has an address, and that is all.
        socket: TcpStream,
        commands: Vec<u8>,
        sent: Rc<Cell<usize>>,
        /// What the others do then. They also look when something is sent, which is so many bytes.
        others: F,
    }

    impl<F> AsFd for Greedy<F> {
        fn as_fd(&self) -> BorrowedFd<'_> {
            self.socket.as_fd()
        }
    }

    impl<F: FnMut(usize)> Connection for Greedy<F> {
        const SENDS_FROM_STORE: bool = false;

        async fn receive(&mut self, buf: &mut Vec<u8>) -> io::Result<usize> {
            let bytes = self.commands.len();
            buf.append(&mut self.commands);
            Ok(bytes)
        }

        async fn send(
            &mut self,
            mut out: Vec<u8>,
            _: LargeValues,
            _: Meanwhile<'_>,
        ) -> io::Result<Vec<u8>> {
            (self.others)(out.len());
            self.sent.set(self.sent.get() + out.len());
            out.clear();
            Ok(out)
        }

        async fn give_way(&mut self) {
            (self.others)(0);
        }
    }

    /// Such a client comes, and goes again. `sent` is how many bytes it has got so far.
    async fn serve(
        ctx: &ServerContext,
        commands: &str,
        sent: &Rc<Cell<usize>>,
        others: impl FnMut(usize),
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = Greedy {
            socket: TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap(),
            commands: commands.replace(", ", "\r\n").into_bytes(),
            sent: Rc::clone(sent),
            others,
        };
        let (inbox, _shard) = build_inboxes(1);
        let home = ShardId { index: 0, total: 1 };
        let (proto, stop) = (ProtoVersion::Resp2, Shutdown::default());
        serve_connection(client, home, ctx.clone(), proto, inbox, None, stop).await;
    }

    /// The replies to a transaction are one reply, so nothing can come in between. But the others on the shard do not have to
    /// wait until it is over. They see how much of it is left, and somebody can put an end to it.
    #[test]
    fn the_others_have_their_turns_during_a_long_reply_to_a_transaction() {
        const LENGTH: usize = 100_000_000;
        for is_killed in [false, true] {
            on_a_shard(one_shard(), move |ctx| async move {
                let long = format!("SETRANGE long {} x", LENGTH - 1);
                assert_eq!(run(&ctx, 0, &long), Some(true));
                let begin = format!("+OK\r\n+QUEUED\r\n*1\r\n${LENGTH}\r\n");
                let all = begin.len() + LENGTH + 2;
                let sent = Rc::new(Cell::new(0));
                let (mut turns, mut last) = (0, all);
                serve(&ctx, "MULTI, GET long, EXEC, ", &sent, |now| {
                    if sent.get() + now < begin.len() {
                        return; // It has not begun yet.
                    }
                    let client = ctx.clients.snapshot().pop().expect("it is still here");
                    let left = client.unsent() as usize;
                    // The end of the line only counts when it is its turn.
                    let missing = all - sent.get() - left;
                    assert!(missing == 0 || missing == 2, "{missing}");
                    if now == 0 && left > 0 {
                        turns += 1;
                        if is_killed {
                            client.kill();
                            last = sent.get();
                        }
                    }
                })
                .await;
                assert_eq!(sent.get(), last);
                // The first one is not because of the portions: the EXEC itself takes long.
                assert!(if is_killed { turns == 1 } else { turns > 1 }, "{turns}");
            });
        }
    }

    /// `output-buffer-limit` is about everything that the client has not been sent yet. If that is too much, nothing of it is
    /// sent, and the commands behind it do not run.
    #[test]
    fn the_replies_to_a_transaction_count_with_those_before_it() {
        for (before, within, is_too_much) in [(1, 9, false), (2, 9, true), (0, 11, true)] {
            on_a_shard(one_shard(), move |ctx| async move {
                // Otherwise those before it may be gone by then.
                ENDLESS.set(true);
                ctx.runtime.set_output_buffer_limit(1 << 20);
                let some = format!("SET some {}", "x".repeat(100_000));
                assert_eq!(run(&ctx, 0, &some), Some(true));
                let (before, within) = ("GET some, ".repeat(before), "GET some, ".repeat(within));
                let commands = format!("{before}MULTI, {within}EXEC, SET after 1, ");
                let sent = Rc::new(Cell::new(0));
                serve(&ctx, &commands, &sent, |_| ()).await;
                assert_eq!(sent.get() == 0, is_too_much, "{commands}: {}", sent.get());
                let has_run = this_shards_store(&ctx).borrow().len() == 2;
                assert_eq!(has_run, !is_too_much, "{commands}");
            });
        }
    }
}
