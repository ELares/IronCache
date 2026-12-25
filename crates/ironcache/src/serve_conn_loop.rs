// SPDX-License-Identifier: MIT OR Apache-2.0
//! The serve loop of a connection ([`serve_connection`]): it decodes what the client sends, runs the commands
//! and sends the replies. It is the same for every kind of [`Connection`]. How it waits in between is in
//! `serve_wait.rs`.

use super::serve_wait::{ClientSide, add_news, held_up_for, publish, send_out};
use super::{
    BlockPark, ClientRegistryGuard, ConnGateGuard, DeferredHop, HomeShard, MAX_PARKED_HOPS, Parked,
    RoutePlan, ShardState, adopt_metrics_cell, adopt_process_memory_gauge, code_of, count_error,
    deregister_all_subscriptions, drain_deferred_hops, encode_into, end_watches,
    ensure_shard_started, hides_reply, record_command_stats, record_hotkeys, record_slow_command,
    release_watches, route_and_dispatch, scan_reserved_bits, shard_env, shard_started_at,
    shard_state, shard_store, stop_tracking, tell_shards,
};
use crate::connection::{Connection, LargeValues};
use crate::coordinator;
use bytes::{Buf, Bytes};
use ironcache_env::Clock;
use ironcache_observe::clients::Nudges;
use ironcache_runtime::RECEIVE_ROOM;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ConnState, DecodeOutcome, Limits, ProtoVersion, Value, decode_shared};
use std::cell::RefCell;
use std::os::fd::AsRawFd;
use std::rc::Rc;
use std::sync::Arc;

// `too_many_lines` is allowed: this is the per-connection WIRING + read/dispatch/write loop --
// the shard-handle lazy-inits, the per-connection push channel + shed signal (FIX D), the
// pipelined decode/route/flush loop, the subscribe-mode idle wait, and the close-path cleanup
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
    // The per-shard graceful-shutdown flag (#543), the SAME `Arc<AtomicBool>` the acceptor and the
    // drain loop watch. A connection that waits for something which may never come looks at it when it is
    // nudged, and closes ([`super::serve_wait::has_ended`]). The hot path never reads it.
    shutdown: Arc<std::sync::atomic::AtomicBool>,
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
    // The reserved-band width is derived from the configured TOTAL shard count so SCAN's
    // composite cursor is band-aligned when shards > 1 (FIX 1); 0 keeps single-shard SCAN
    // byte-identical.
    let reserved_bits = scan_reserved_bits(ctx.shards);
    let store_rc = shard_store(ctx.databases, ctx.info.maxmemory_policy, reserved_bits);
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
        let _ = stream.send(reject, LargeValues::default()).await;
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

    // The per-connection PUSH channel (SERVER_PUSH.md #20, PR 91a). `push_tx` is the `Send`
    // handle registered into the home shard's subscription table on SUBSCRIBE (so a PUBLISH on
    // any core can hand this connection a message); `push_rx` is owned by THIS serve loop and
    // drained in the subscribe-mode idle-wait below. Bounded for back-pressure: a slow consumer
    // past the bound is shed by the publisher. Created for EVERY connection (cheap), but only
    // WIRED into the select! once the connection enters subscribe mode, so the non-subscriber
    // hot path never touches it.
    let (mut push_tx, mut push_rx) =
        tokio::sync::mpsc::channel::<crate::pubsub::ServerPush>(crate::pubsub::PUSH_CHANNEL_BOUND);
    // The per-connection SHED/kill signal (SERVER_PUSH.md #20, FIX D). When the publisher sheds
    // this connection (its bounded push channel overflowed past the bound), it both drops the
    // table sender AND trips this signal; the subscriber idle-wait observes it and CLOSES the
    // connection. This is necessary because the serve loop holds its OWN `push_tx` clone, so
    // `push_rx.recv()` would NEVER return None on a shed alone -- the signal is the disconnect
    // trigger. Registered into the table alongside `push_tx` on each (P)SUBSCRIBE. Shared
    // cross-core (the publisher runs on any shard), so an `Arc<ShedSignal>` (an atomic latch +
    // a `Notify` for a spin-free wake).
    let mut shed_flag = std::sync::Arc::new(crate::pubsub::ShedSignal::default());

    // The decoder hardening Limits (#138): the `proto-max-bulk-len` ceiling is RUNTIME-SETTABLE, so
    // build the Limits from the live overlay at connection setup (a single cold relaxed load) rather
    // than the compiled default. A `CONFIG SET proto-max-bulk-len` then applies to NEWLY-accepted
    // connections; an established connection keeps the ceiling it was built with (re-reading per
    // decode would add a hot-path load for a knob that effectively never changes mid-connection).
    let limits = Limits {
        max_bulk_len: i64::try_from(ctx.runtime.proto_max_bulk_len()).unwrap_or(i64::MAX),
        ..Limits::default()
    };
    let mut read_buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut out: Vec<u8> = Vec::with_capacity(16 * 1024);
    // What `out` leaves out, because it is sent right out of the store (#515).
    let mut large = LargeValues::default();
    // CROSS-SHARD HOP OVERLAP (#8): the run of DEFERRED remote hops awaiting assembly. Parked as they
    // are decoded and drained (in order) at the next barrier / end of batch. Always empty between
    // batches (drained before every flush), so it carries no state across the outer loop.
    let mut pending: Vec<DeferredHop> = Vec::new();

    // The parts of the connection that a wait is about. They are put together anew for each wait: a RESET
    // gives the connection another push channel.
    macro_rules! side {
        () => {
            ClientSide {
                ctx: &ctx,
                env: &env,
                state_rc: &state_rc,
                stream: &mut stream,
                conn: &mut conn,
                nudges: &mut nudges,
                pushes: &mut push_rx,
                shed: &shed_flag,
                shutdown: &shutdown,
                read_buf: &mut read_buf,
                out: &mut out,
            }
        };
    }
    // Send the replies so far. `false` if the connection has to be closed.
    macro_rules! flush {
        () => {
            send_out(
                &mut stream,
                &client,
                &mut nudges,
                &env,
                &state_rc,
                &mut out,
                std::mem::take(&mut large),
            )
            .await
        };
    }
    // Send the parked hops, and put the replies to them into `out`.
    macro_rules! drain_hops {
        () => {
            drain_deferred_hops(
                &mut pending,
                &mut out,
                &ctx,
                &mut conn,
                &env,
                &state_rc,
                &inbox,
            )
            .await
        };
    }

    'conn: loop {
        // Drain every complete request currently buffered (pipelining), building one combined output
        // buffer, then flush once. #510: the batch's bytes are wrapped as a shared `Bytes` and each
        // decoded frame ADVANCES that view (`decode_shared` slices args zero-copy from it), so there
        // is no per-command `read_buf` drain (which would memmove all remaining pipelined bytes to the
        // front each time -- O(P^2) over a depth-P pipeline); the unconsumed tail is restored to
        // `read_buf` once after the batch.
        //
        // OUTPUT-BUFFER hard cap (PROD-SAFETY #5 / #529): read the live cap ONCE per batch (one cold
        // relaxed load, off the per-command hot path) and enforce it in TWO places -- after each
        // command's reply is appended INSIDE the decode loop below (#529: bound resident output so a
        // single pipelined batch of large-reply commands cannot OOM the host before the post-batch
        // check), and again after the batch is assembled (the original PROD-SAFETY #5 pre-flush
        // check). Reading once per batch matches the documented "takes effect for subsequent batches"
        // semantics (a `CONFIG SET output-buffer-limit` applies from the next batch), so both checks
        // use one consistent value. `0` disables the cap (the pre-fix unbounded behavior).
        let obl = ctx.runtime.output_buffer_limit();
        // #510 ZERO-COPY PARSE: wrap the accumulated read buffer as a shared `Bytes` for the
        // duration of this batch (O(1) move, no copy) so each decoded argument is a refcounted
        // SLICE of it rather than a fresh per-arg heap allocation + memcpy -- the deep-pipeline
        // win. `read_buf` is emptied here; the unconsumed trailing frame is moved back into it
        // after the batch. We `advance` `batch` past each consumed frame in place of a running
        // `consumed_total` cursor (the old per-batch `drain` is likewise replaced below).
        let mut batch = Bytes::from(std::mem::take(&mut read_buf));
        loop {
            match decode_shared(&batch, &limits) {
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
                    if !pending.is_empty()
                        && (pending.len() >= MAX_PARKED_HOPS || !plan.joins_hop_run(&conn))
                    {
                        drain_hops!();
                    }
                    // CLIENT PAUSE (#388). Whoever has asked for the pause gets its reply when the
                    // commands are done that got past this point before (`session::wait_for_all`). So
                    // nothing may be awaited from here until the command runs.
                    if held_up_for(&ctx, &env, &conn, &request).is_some() {
                        // What came before this command must not wait, too.
                        drain_hops!();
                        conn.last_command = code_of(&request);
                        publish(&conn, &read_buf, &out);
                        if !flush!() || !side!().until_unpaused(&request).await {
                            break 'conn;
                        }
                        // The commands behind it are still in `batch`, and what the client has sent in
                        // the meantime comes after them.
                        if !read_buf.is_empty() {
                            let mut rest = Vec::with_capacity(batch.len() + read_buf.len());
                            rest.extend_from_slice(&batch);
                            rest.append(&mut read_buf);
                            batch = Bytes::from(rest);
                        }
                        // Begin again with this command. Its key may belong to somebody else by now.
                        continue;
                    }
                    // What others had for the client by now comes before the reply to this command.
                    if !add_news(&ctx, &mut conn, &mut push_rx, &mut out) {
                        break 'conn;
                    }
                    // SLOWLOG TIMING HOOK (PROD-7). When the SLOWLOG is ENABLED (threshold >= 0) read
                    // the monotonic clock ONCE before dispatch; when DISABLED (-1, the default) this
                    // is a single relaxed atomic load + branch and NOTHING else runs (no clock read,
                    // no ring touch), so the hot path is byte-unchanged. The threshold is read from
                    // the runtime overlay (the canonical CONFIG source); `ctx.slowlog` mirrors it for
                    // the hot-path copy, but reading the overlay directly here keeps a single source.
                    let slow_threshold = ctx.slowlog.log_slower_than_micros();
                    // COMMANDSTATS timing (#413): capture the monotonic start ALWAYS (one read),
                    // SHARED with the SLOWLOG hook below so the slowlog-enabled path adds no start
                    // read. The end is read once after dispatch to record this command's usec.
                    let cmd_start = env.borrow().now();
                    // The offset where THIS command's reply will be appended, so the commandstats
                    // hook can tell an error reply (leading `-`) from a success without re-parsing.
                    // `mut`: re-based when parked hop replies are spliced in ahead of a hop that was
                    // refused before it was sent (see below).
                    let mut out_before = out.len();
                    // CLIENT TRACKING: whatever the shards do now, they do for this client.
                    inbox.work_for(conn.on_behalf());
                    // Route + dispatch one decoded request (COORDINATOR.md #107, Stage 1),
                    // appending its encoded reply to `out`; returns whether to close (QUIT).
                    // Factored out of the serve loop so the connection loop stays small.
                    // `block_request` is set by a blocking command that has to wait; it stays `None` for
                    // every other one (the hot path), so this is a single stack write per command.
                    let mut block_request: Option<BlockPark> = None;
                    // CROSS-SHARD HOP OVERLAP (#8): route_and_dispatch sets this when the command is a
                    // single-key REMOTE hop, which it does not send -- we park it in `pending` and drain
                    // the run before the next barrier or at the end of the batch, instead of blocking here
                    // on the cross-thread round-trip (which serialized N pipelined hops into 2N wakeups and
                    // made 2 shards slower than 1).
                    let mut deferred_hop = coordinator::HopOutcome::NotHop;
                    let close = route_and_dispatch(
                        &ctx,
                        &mut conn,
                        home,
                        &inbox,
                        &mut push_tx,
                        &mut push_rx,
                        &mut shed_flag,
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
                    // command's hop is issued while this owner works. `out` is UNTOUCHED (the reply is
                    // encoded later, in order), so FIFO on the wire is preserved. A hop is never a
                    // blocking command and never closes the connection, so we skip the hooks + park +
                    // close handling and go straight to the next command; its hooks run at drain time.
                    if let coordinator::HopOutcome::Deferred(target) = deferred_hop {
                        pending.push(DeferredHop {
                            target,
                            db: conn.db,
                            request,
                            cmd_start,
                            slow_threshold,
                            proto: conn.proto,
                            silent: conn.hides_reply(),
                        });
                        batch.advance(consumed);
                        continue;
                    }
                    // REFUSED HOP: hops are still parked, so this command was planned as one of them but
                    // got an error at a gate (no permission, moved slot, ...) and changed nothing. Lift
                    // its error reply aside, answer the hops ahead of it, then put the error behind them
                    // (FIFO), re-basing `out_before` so its own hooks read the right reply slice.
                    if !pending.is_empty() {
                        let refusal = out.split_off(out_before);
                        drain_hops!();
                        out_before = out.len();
                        out.extend_from_slice(&refusal);
                    }
                    // A `GET` may have left a large value in the store. Then its key is on this shard, so it
                    // was not parked, and nothing has been awaited since it ran.
                    let (large_before, large_bytes_before) = (large.count(), large.bytes());
                    if C::SENDS_FROM_STORE {
                        large.add_new();
                    }
                    // SLOWLOG record (PROD-7): only reached when the SLOWLOG was enabled at the start
                    // of this command. Measure elapsed micros through the SAME Env clock seam
                    // (ADR-0003), and if it met the threshold, push the command (args + this
                    // connection's addr/name) into the node-level ring and feed the LATENCY
                    // `command` event. This whole block is skipped entirely when SLOWLOG is disabled.
                    // COMMANDSTATS / ERRORSTATS (#413): record this command's elapsed micros +
                    // outcome on the serving shard (ALWAYS, the call/usec/failed tally INFO reads).
                    // The end clock read is shared with the slowlog hook (same `cmd_start`).
                    let cmd_elapsed_us = u64::try_from(
                        env.borrow()
                            .now()
                            .saturating_duration_since(cmd_start)
                            .as_micros(),
                    )
                    .unwrap_or(u64::MAX);
                    conn.last_command =
                        record_command_stats(&state_rc, &request, out_before, &out, cmd_elapsed_us);
                    // HOTKEYS (#428): attribute this command's CPU micros + net bytes to its keys
                    // when a tracking session is active. The gate is ONE relaxed atomic load, so the
                    // default (no session) path -- and the perf-gate -- never reach the recorder.
                    if ctx.hotkeys.is_active() {
                        let from_store = large.bytes() - large_bytes_before;
                        let reply_bytes =
                            u64::try_from(out.len().saturating_sub(out_before) + from_store)
                                .unwrap_or(u64::MAX);
                        record_hotkeys(&ctx, &env, &request, cmd_elapsed_us, reply_bytes);
                    }
                    conn.end_caching(request.command());
                    if slow_threshold >= 0 {
                        record_slow_command(&ctx, &env, &conn, &request, cmd_start, slow_threshold);
                    }
                    let silent = hides_reply(&mut conn, &request, &out[out_before..]);
                    if silent {
                        out.truncate(out_before);
                        large.truncate(large_before);
                    }
                    // The watches of a transaction that is over, on other shards.
                    if !conn.unwatch_elsewhere.is_empty() {
                        release_watches(&inbox, &mut conn).await;
                    }
                    if conn.tracking_changed {
                        tell_shards(home, &inbox, &mut conn).await;
                    }
                    batch.advance(consumed);
                    // BLOCKING COMMANDS (BLOCKING_COMMANDS.md): this one has to wait. That happens here,
                    // where the stream is, so that it is noticed when the client goes away.
                    if let Some(park) = block_request {
                        // The commands behind this one run after it. What the client sends in the
                        // meantime comes after them.
                        put_back(&mut batch, &mut read_buf);
                        drop(request);
                        let here = HomeShard {
                            ctx: &ctx,
                            id: home,
                            inbox: &inbox,
                            env: &env,
                            store_rc: &store_rc,
                            state_rc: &state_rc,
                            persist: persist.as_ref(),
                        };
                        // The replies to the commands before it must not wait.
                        publish(&conn, &read_buf, &out);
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
                        let Some(reply) = parked.wait(park).await else {
                            break 'conn;
                        };
                        if let Value::Error(error) = &reply {
                            count_error(&state_rc, error);
                        }
                        if !silent {
                            encode_into(&mut out, &reply, conn.proto);
                        }
                        batch = Bytes::from(std::mem::take(&mut read_buf));
                        continue;
                    }
                    if close {
                        flush!();
                        break 'conn;
                    }
                    // OUTPUT-BUFFER intra-batch cap (#529): this command's reply is now appended to
                    // `out`. If the accumulated reply buffer has grown past the cap MID-BATCH, stop
                    // decoding more commands and fall through to close -- the post-batch drain + the
                    // pre-flush check below then close the connection. This bounds resident output so
                    // a single pipelined batch of large-reply commands cannot drive unbounded server
                    // memory before the (post-batch) check runs. At the default cap (1 GiB) / `0`
                    // (disabled) this is a single compare against a local that is never true on the
                    // hot path, so the branch is predicted not-taken and the batch decodes as before.
                    if obl > 0 && (out.len() + large.bytes()) as u64 > obl {
                        break;
                    }
                }
                DecodeOutcome::Incomplete => break,
                DecodeOutcome::Error(e) => {
                    // Protocol error: write it and close the connection (hardening). #8: FIRST drain
                    // any pending cross-shard hops so the replies for the VALID commands that preceded
                    // the malformed frame still go out (in order) before the error + close -- otherwise
                    // the overlap would silently drop them (the inline path flushed them).
                    drain_hops!();
                    count_error(&state_rc, &e);
                    if !conn.hides_reply() {
                        encode_into(&mut out, &Value::Error(e), conn.proto);
                    }
                    flush!();
                    break 'conn;
                }
            }
        }

        // CROSS-SHARD HOP OVERLAP (#8): the batch ended (decode Incomplete) with a run of remote hops
        // still pending (no trailing barrier drained them). Assemble their replies into `out` NOW, in
        // order, BEFORE the flush -- so every reply for this batch is on the wire in command order.
        drain_hops!();
        // What others have for the client goes along with the replies.
        if !add_news(&ctx, &mut conn, &mut push_rx, &mut out) {
            break;
        }

        // #510: `batch` now holds exactly the unconsumed trailing bytes (a partial frame, or empty). They
        // wait in `read_buf` for the rest.
        put_back(&mut batch, &mut read_buf);

        // OUTPUT-BUFFER hard cap (PROD-SAFETY #5): before flushing, if the pending reply buffer has
        // grown past the configured `output_buffer_limit`, CLOSE the connection rather than let a
        // slow consumer / a huge reply / a pipelined flood drive unbounded server memory. `0`
        // disables the cap (the pre-fix unbounded behavior); the default is a high ceiling so a
        // legitimate large reply / deep pipeline is never affected. Uses the `obl` read once at the
        // top of this batch (the intra-batch check #529 shares it), so a `CONFIG SET
        // output-buffer-limit` takes effect for subsequent batches. We drop the oversized buffer
        // unsent and close (matching Redis closing a client over the limit).
        if obl > 0 && (out.len() + large.bytes()) as u64 > obl {
            break;
        }

        // Now wait for the next commands. Messages from others are sent in the meantime, but only after the
        // replies above (SERVER_PUSH.md).
        publish(&conn, &read_buf, &out);
        if !flush!() || !side!().idle().await {
            break;
        }
    }

    // Connection close: deregister this connection's PUB/SUB subscriptions from THIS shard's
    // subscription table (SERVER_PUSH.md #20, PR 91a). The connection's subscriptions are
    // home-shard-local, so this runs on the home shard, driven off `conn.sub_channels` /
    // `sub_patterns` (O(subs)). Like the WATCH cleanup below, this is the only exit that bypasses
    // the per-command deregistration, so a QUIT / error close / peer close all prune the table
    // here. Then DROP `push_tx`: with both the registered table senders and this owned handle
    // gone, the channel is fully closed (a no-op for a non-subscriber). A no-op when not
    // subscribed. The borrow of the subscription table is taken + released inside the helper.
    deregister_all_subscriptions(&conn);
    drop(push_tx);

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

/// Put the commands that have not run yet into `read_buf`, which is empty, and go on with them later. Nothing
/// keeps the buffer any more that they came in. That can be a large one.
fn put_back(batch: &mut Bytes, read_buf: &mut Vec<u8>) {
    read_buf.reserve(batch.len() + RECEIVE_ROOM);
    read_buf.extend_from_slice(batch);
    *batch = Bytes::new();
}

/// Whether the SUBSCRIBE-MODE gate BLOCKS `cmd_upper` for this connection (SERVER_PUSH.md #20,
/// PR 91a), writing the byte-exact Redis error into `out` and bumping `commands_processed` when
/// it does. A RESP2 subscriber may run ONLY the pub/sub control set + PING/QUIT/RESET; RESP3 has
/// NO restriction. Returns `false` (does nothing) when the connection is not a RESP2 subscriber
/// or the command is allowed.
///
/// This gate is enforced in TWO places by necessity: `dispatch` checks it on the HOME path, but a
/// subscriber's KEYED command on a REMOTE-owned key takes the remote hop (or one of the multikey
/// / spanning / whole-keyspace fan-outs), which calls `dispatch_remote_keyed` DIRECTLY and BYPASSES
/// the dispatch gate -- so a RESP2 subscriber's remote GET would wrongly execute. Checking it HERE,
/// BEFORE the routing decision (exactly like the in-MULTI guards), gates EVERY route uniformly. The
/// pub/sub commands + the subscriber PING are already handled by `try_handle_pubsub`; QUIT/RESET are
/// AlwaysHome (allowed). With `shards == 1` the dispatch gate alone suffices, but this check is
/// byte-identical (same error), so single-shard parity holds.
pub(crate) fn subscriber_gate_blocks(
    conn: &ConnState,
    state_rc: &Rc<RefCell<ShardState>>,
    cmd_upper: &[u8],
    out: &mut Vec<u8>,
) -> bool {
    if !(conn.is_subscriber()
        && conn.proto == ProtoVersion::Resp2
        && !matches!(
            cmd_upper,
            b"SUBSCRIBE"
                | b"UNSUBSCRIBE"
                | b"PSUBSCRIBE"
                | b"PUNSUBSCRIBE"
                // Sharded Pub/Sub (#410): a RESP2 subscriber may also run the SHARD (un)subscribe
                // control commands (Redis allows SSUBSCRIBE/SUNSUBSCRIBE in subscribe mode). SPUBLISH
                // is NOT allowed (it is a publish, like PUBLISH, which the gate blocks).
                | b"SSUBSCRIBE"
                | b"SUNSUBSCRIBE"
                | b"PING"
                | b"QUIT"
                | b"RESET"
        ))
    {
        return false;
    }
    state_rc.borrow_mut().counters.on_command();
    let name = String::from_utf8_lossy(cmd_upper).to_ascii_lowercase();
    encode_into(
        out,
        &Value::error(ironcache_protocol::ErrorReply::subscribe_mode(&name)),
        conn.proto,
    );
    true
}
