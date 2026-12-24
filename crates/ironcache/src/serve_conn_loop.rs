// SPDX-License-Identifier: MIT OR Apache-2.0
//! The per-connection SERVE LOOPS split out of `serve.rs` (#625): the tokio datapath loop
//! (`serve_connection`), the io_uring datapath loop generic over the backend
//! (`serve_connection_generic`) + its tokio-uring / raw-uring thin wrappers, and the
//! `subscriber_gate_blocks` gate. Each loop decodes RESP, drives route+dispatch, and writes the reply. How
//! it waits in between is in `serve_wait.rs`.

use super::serve_wait::{ClientSide, add_pushes, gets_pushes, held_up_for, publish, send_out};
use super::{
    BlockPark, ClientRegistryGuard, ConnGateGuard, DeferredHop, HomeShard, MAX_PARKED_HOPS, Parked,
    RoutePlan, ShardState, adopt_metrics_cell, adopt_process_memory_gauge, apply_client_tracking,
    code_of, consume_caching_flag, deregister_all_subscriptions, drain_deferred_hops, encode_into,
    end_watches, ensure_shard_started, hides_reply, record_command_stats, record_hotkeys,
    record_slow_command, release_watches, route_and_dispatch, scan_reserved_bits, shard_env,
    shard_started_at, shard_state, shard_store,
};
use crate::coordinator;
use bytes::{Buf, Bytes};
use ironcache_env::Clock;
use ironcache_observe::clients::Nudges;
use ironcache_runtime::RECEIVE_ROOM;
use ironcache_runtime::bootstrap::ShardId;
use ironcache_server::dispatch::ServerContext;
use ironcache_server::{ConnState, DecodeOutcome, Limits, ProtoVersion, decode_shared};
use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
// The io_uring serve loop installs/drains the #515 zero-copy GET sink, which exists ONLY on the io_uring
// datapath, so this import is cfg-gated.
#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
use super::{
    ZC_SINK, ZcSink, drain_zc_sink,
    serve_wait::{add_push, has_arrived, has_ended, has_gone, woken},
};

// `too_many_lines` is allowed: this is the per-connection WIRING + read/dispatch/write loop --
// the shard-handle lazy-inits, the per-connection push channel + shed signal (FIX D), the
// pipelined decode/route/flush loop, the subscribe-mode idle wait, and the close-path cleanup
// (subscription deregistration + WATCH deregistration + counter close). Each is a documented step
// the connection lifecycle must run in one place; splitting it would scatter the loop's control
// flow across helpers that all need the same locals.
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
pub(crate) async fn serve_connection(
    tcp: tokio::net::TcpStream,
    home: ShardId,
    mut ctx: ServerContext,
    default_proto: ProtoVersion,
    inbox: coordinator::Inbox,
    tls_acceptor: Option<ironcache_runtime::ReloadableAcceptor>,
    persist: Option<Arc<crate::persist::PersistState>>,
    // The per-shard graceful-shutdown flag (#543), the SAME `Arc<AtomicBool>` the acceptor and the
    // drain loop watch. A connection that waits for something which may never come looks at it when it is
    // nudged, and closes ([`super::serve_wait::has_ended`]). The hot path never reads it.
    shutdown: Arc<std::sync::atomic::AtomicBool>,
) {
    // TLS HANDSHAKE (or plaintext passthrough), #105. When TLS is enabled the accepted TCP
    // connection is upgraded RIGHT HERE, before any RESP byte is read: a rustls handshake runs
    // and yields a `ClientStream::Tls` the serve loop reads/writes transparently. A plaintext
    // client to a TLS port FAILS this handshake -> the connection is dropped (rejected, not hung).
    // TCP KEEPALIVE (Area C, Redis `tcp-keepalive`): apply SO_KEEPALIVE with the LIVE keepalive
    // idle interval at ACCEPT, on the raw accepted TcpStream BEFORE the TLS wrap (the option lives
    // on the kernel socket, beneath any TLS layering). Read from the runtime overlay so a
    // `CONFIG SET tcp-keepalive` applies to NEWLY-accepted connections (an established connection
    // keeps the option it was accepted with, matching Redis). `0` disables keepalive. A single cold
    // accept-path call; the helper ignores socket errors (a connection still functions without the
    // probe), and lives in the runtime crate so the socket2 borrow (no `unsafe` here) stays out of
    // this `#![forbid(unsafe_code)]` crate.
    ironcache_runtime::set_keepalive(&tcp, ctx.runtime.tcp_keepalive_secs());
    // When TLS is OFF (the default) we wrap the same TcpStream in `ClientStream::Plain`, a thin
    // passthrough to the identical TcpStream read/write code -- the plaintext hot path is
    // byte-unchanged. The client stream's own recv/send carry the data bytes from here on.
    let mut stream = match tls_acceptor {
        Some(reloadable) => {
            // Read the CURRENTLY published acceptor right before the handshake (#563): a hot cert
            // reload that swapped in a new ServerConfig is picked up by THIS new connection, while
            // any in-flight connection keeps the config it already handshook with. A cheap lock-free
            // ArcSwap load.
            let acceptor = reloadable.acceptor();
            match ironcache_runtime::accept_tls(&acceptor, tcp).await {
                Ok(s) => s,
                Err(_e) => {
                    // A failed handshake (a non-TLS client, an unsupported version, a truncated
                    // ClientHello): close the connection. The bytes that arrived were never RESP and
                    // never reached the engine, so there is nothing to flush -- just return.
                    return;
                }
            }
        }
        None => ironcache_runtime::ClientStream::plain(tcp),
    };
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
            &ironcache_server::Value::Error(ironcache_server::ErrorReply::err(
                "max number of clients reached",
            )),
            default_proto,
        );
        let _ = stream.send(reject).await;
        return;
    }
    // Admitted: hold the slot in an RAII guard so it is released on EVERY exit path (the normal
    // close below, any early return, or a panic). The guard lives for the rest of the function.
    let _conn_gate_guard = ConnGateGuard {
        gate: Arc::clone(&ctx.conn_gate),
    };

    let addr = stream
        .peer_addr()
        .map(|a| a.to_string())
        .unwrap_or_default();
    let laddr = stream
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or_default();

    state_rc.borrow_mut().counters.on_connection_open();

    // Register this connection in the node-level client registry (PROD-7), where the other clients see it
    // (CLIENT LIST) and reach it (CLIENT KILL and its relatives). The RAII guard deregisters it on every
    // exit path.
    let now_ms = env.borrow().now().as_millis();
    let client = ctx.clients.register(addr, laddr, stream.fd(), now_ms);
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
            send_out(&mut stream, &client, &mut nudges, &env, &state_rc, &mut out).await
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
                &push_tx,
                &shed_flag,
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
                    if gets_pushes(&conn) && !add_pushes(&ctx, &mut conn, &mut push_rx, &mut out) {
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
                    // CLIENT TRACKING (#409): snapshot whether this connection was tracking / in
                    // BCAST mode BEFORE dispatch, so the hook can detect the ON->OFF / RESET and the
                    // BCAST enter/leave transitions (purge or register prefixes accordingly).
                    let was_tracking = conn.tracking_on;
                    let was_bcast = conn.tracking_bcast;
                    // Route + dispatch one decoded request (COORDINATOR.md #107, Stage 1),
                    // appending its encoded reply to `out`; returns whether to close (QUIT).
                    // Factored out of the serve loop so the connection loop stays small.
                    // `block_request` is set by a blocking command that has to wait; it stays `None` for
                    // every other one (the hot path), so this is a single stack write per command.
                    let mut block_request: Option<BlockPark> = None;
                    // CROSS-SHARD HOP OVERLAP (#8): route_and_dispatch sets this (the tokio loop opts
                    // IN below) when the command is a single-key REMOTE hop it ENQUEUED but did not
                    // await -- we park it in `pending` and drain the run before the next barrier or at the
                    // end of the batch, instead of blocking here on the cross-thread round-trip (which
                    // serialized N pipelined hops into 2N wakeups and made 2 shards slower than 1).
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
                        // #8: opt IN to hop deferral -- this is the default tokio serve loop.
                        true,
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
                            was_tracking,
                            was_bcast,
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
                        let reply_bytes =
                            u64::try_from(out.len().saturating_sub(out_before)).unwrap_or(u64::MAX);
                        record_hotkeys(&ctx, &env, &request, cmd_elapsed_us, reply_bytes);
                    }
                    // CLIENT TRACKING (#409): register this command's read keys for a tracking
                    // connection, or invalidate a write's keys for every tracking client. The
                    // common no-tracking path is one cheap gate inside (see `apply_client_tracking`).
                    apply_client_tracking(
                        &conn,
                        &push_tx,
                        &shed_flag,
                        &request,
                        was_tracking,
                        was_bcast,
                    );
                    // OPTIN/OPTOUT (#409 stage 3): consume the one-shot CLIENT CACHING flag now that
                    // this command's track decision has used it (cleared except on CLIENT CACHING).
                    consume_caching_flag(&mut conn, &request);
                    if slow_threshold >= 0 {
                        record_slow_command(&ctx, &env, &conn, &request, cmd_start, slow_threshold);
                    }
                    let silent = hides_reply(&mut conn, &request, &out[out_before..]);
                    if silent {
                        out.truncate(out_before);
                    }
                    // The watches of a transaction that is over, on other shards.
                    if !conn.unwatch_elsewhere.is_empty() {
                        release_watches(&inbox, &mut conn).await;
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
                    if obl > 0 && out.len() as u64 > obl {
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
                    if !conn.hides_reply() {
                        encode_into(&mut out, &ironcache_server::Value::Error(e), conn.proto);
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
        if gets_pushes(&conn) && !add_pushes(&ctx, &mut conn, &mut push_rx, &mut out) {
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
        if obl > 0 && out.len() as u64 > obl {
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
    state_rc.borrow_mut().counters.on_connection_close();
    // This connection's slot in the process-GLOBAL connection gate (PROD-SAFETY #3) is released by
    // the `_conn_gate_guard` RAII guard on Drop (L1) as this function returns, keeping the live count
    // accurate so the `maxclients` cap is enforced against a true figure over the node's lifetime.
    // The guard also covers any earlier return / panic, which the prior bare `release()` here did
    // not (a panic would have leaked the slot permanently).
}

/// The per-connection serve loop for the OPTIONAL io_uring datapath (PROD-10 / #28,
/// docs/design/IOURING_DATAPATH.md). Compiled ONLY on a Linux build with the `io_uring` feature;
/// reached ONLY when `runtime = io_uring` is selected at boot AND TLS is off (the selection branch
/// in [`run_server_observed`] falls back to the tokio [`serve_connection`] otherwise).
///
/// It drives the SAME engine the tokio path does: it REUSES [`route_and_dispatch`] (the route +
/// dispatch core is stream-agnostic -- it works on a decoded `Request` and an output `Vec<u8>`),
/// the same per-shard setup helpers ([`shard_env`] / [`shard_state`] / [`shard_store`] /
/// [`ensure_shard_started`]), the same `maxclients` admission gate + RAII
/// guards, the same client-registry registration, and the same RESP `decode`. The ONLY difference
/// is the transport: bytes flow through the io_uring [`ironcache_runtime::Runtime`] owned-buffer
/// `recv`/`send` (one ring per shard) instead of a tokio `TcpStream` / `ClientStream`. The pure
/// command engine (the determinism seam, the store, the coordinator) is UNTOUCHED.
///
/// ## v1 scope and the io_uring-path behavior (honest, documented)
///
/// This v1 serves the CORE request/reply RESP datapath (pipelined decode -> dispatch -> single
/// coalesced flush), which is the bulk of cache traffic and the path the io_uring throughput lever
/// targets. The serve-loop features that the tokio path drives via `tokio::select!` over the stream
/// behave as follows on the io_uring loop (each is SAFE -- a defined reply, no hang, no silent drop,
/// close-on-shed):
///   * PUB/SUB (SERVER_PUSH.md) -- FULLY WIRED. While a subscriber is idle, [`idle_generic`] waits for the
///     per-connection push channel alongside the io_uring `recv`, so a PUSH-while-idle is delivered
///     PROMPTLY (not silently dropped, not deferred to the next command). Queued pushes coalesce into one
///     write, and a flooded subscriber is CLOSED rather than accumulating forever.
///   * BLOCKING COMMANDS (BLPOP and its relatives, and WAIT) -- they do NOT block. One that would have to
///     wait gets the reply for a wait that has timed out, at once: a null array, or from WAIT the CURRENT
///     in-sync replica count. LIMITATION: to wait like the tokio path does ([`super::Parked`]) needs a
///     `select!` over the io_uring `recv` future, whose cancel-on-drop semantics are unvalidated here;
///     that is a documented Linux follow-up.
///
/// CLIENT PAUSE, CLIENT KILL and the idle timeout (PROD-SAFETY #4) work as in the tokio loop, except that a
/// client that leaves during a pause is only noticed after it.
///
/// The registered-buffer / multishot fast path (IOURING_DATAPATH.md) and a perf benchmark are
/// deferred to a Linux soak; no throughput claim is made here.
#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
#[allow(clippy::too_many_lines, clippy::too_many_arguments)]
/// The io_uring serve loop, GENERIC over the [`ironcache_runtime::Runtime`] backend so BOTH the
/// tokio-uring (`IoUringRuntime`) and the raw (`RawIoUringRuntime`) backends share ONE implementation
/// (#682 P2). The backend-specific per-connection setup -- peer/local address + `SO_KEEPALIVE`, which
/// need a borrowed-fd `unsafe` dance done in the runtime crate -- is performed by the thin wrappers
/// `serve_connection_uring` / `serve_connection_raw_uring` and handed in as `addr`/`laddr`. Both
/// backends fix `Buf = Vec<u8>`, so the loop's owned buffers are concrete `Vec<u8>`.
async fn serve_connection_generic<R>(
    rt: R,
    mut stream: R::Stream,
    home: ShardId,
    mut ctx: ServerContext,
    default_proto: ProtoVersion,
    inbox: coordinator::Inbox,
    persist: Option<Arc<crate::persist::PersistState>>,
    addr: String,
    laddr: String,
    fd: i32,
    // The per-shard graceful-shutdown flag (#543), mirrored from the tokio serve path.
    shutdown: Arc<std::sync::atomic::AtomicBool>,
) where
    R: ironcache_runtime::BatchedRecvSend,
{
    // No `use` of the traits is needed: `rt`'s methods (`recv_batch`/`send_batch`, and the `Runtime`
    // supertrait's `send`/`timer`) resolve through the generic `R: BatchedRecvSend` bound directly.

    let env = shard_env();
    adopt_metrics_cell(ctx.metrics_registry.as_ref(), home.index);
    adopt_process_memory_gauge(&ctx.process_memory);
    let state_rc = shard_state();
    let reserved_bits = scan_reserved_bits(ctx.shards);
    let store_rc = shard_store(ctx.databases, ctx.info.maxmemory_policy, reserved_bits);
    // Seed the encoding thresholds (#40) from the runtime overlay, same as the tokio serve path.
    store_rc
        .borrow_mut()
        .set_encoding_thresholds(ctx.runtime.encoding_thresholds());
    ensure_shard_started(&ctx, &inbox, home.index);
    ctx.info.started_at = shard_started_at();

    // MAXCLIENTS gate (PROD-SAFETY #3), identical to the tokio path: admit against the global
    // live-connection count vs the `maxclients` ceiling, reject (byte-exact reply) + close when at
    // the cap, hold the slot in a Drop-release guard otherwise.
    if !ctx.conn_gate.try_admit(ctx.runtime.maxclients()) {
        let mut reject = Vec::with_capacity(64);
        encode_into(
            &mut reject,
            &ironcache_server::Value::Error(ironcache_server::ErrorReply::err(
                "max number of clients reached",
            )),
            default_proto,
        );
        let _ = rt.send(&mut stream, reject).await;
        return;
    }
    let _conn_gate_guard = ConnGateGuard {
        gate: Arc::clone(&ctx.conn_gate),
    };

    // `addr`/`laddr` (peer/local for CLIENT INFO) and the SO_KEEPALIVE application are done by the
    // backend-specific wrapper before this generic loop is entered -- they need a borrowed-fd
    // `unsafe` dance on the concrete stream type, which lives in the runtime crate.

    state_rc.borrow_mut().counters.on_connection_open();
    let now_ms = env.borrow().now().as_millis();
    let client = ctx.clients.register(addr, laddr, fd, now_ms);
    let _client_registry_guard = ClientRegistryGuard {
        registry: Arc::clone(&ctx.clients),
        id: client.id,
    };
    let mut nudges = Nudges::of(&client);
    let mut conn = ConnState::of(Arc::clone(&client), default_proto, ctx.requires_auth());

    // The per-connection PUSH channel + SHED signal, as in the tokio serve path.
    let (mut push_tx, mut push_rx) =
        tokio::sync::mpsc::channel::<crate::pubsub::ServerPush>(crate::pubsub::PUSH_CHANNEL_BOUND);
    let mut shed_flag = std::sync::Arc::new(crate::pubsub::ShedSignal::default());

    // Build the decoder Limits from the live `proto-max-bulk-len` overlay (Area B), same as the
    // tokio serve path: a single cold load at connection setup; the value applies to new connections.
    let limits = Limits {
        max_bulk_len: i64::try_from(ctx.runtime.proto_max_bulk_len()).unwrap_or(i64::MAX),
        ..Limits::default()
    };
    let mut read_buf: Vec<u8> = Vec::with_capacity(16 * 1024);
    let mut out: Vec<u8> = Vec::with_capacity(16 * 1024);
    // ZERO-COPY GET splice list (#515 P3b, INERT until P4): the ordered `ZcInsert`s (a pinned stored
    // value + its offset in `out`) to interleave into `out` at flush, so a large present value is
    // written store->socket with no copy into `out`. EMPTY in P3b -- nothing pushes yet -- so every
    // flush is `send_zc(out, [])`, exactly a `send_batch(out)` (byte-identical). Always drained (taken)
    // at every flush, so it carries no state across the outer loop. P4's `get_home_by_ref` pushes here.
    let mut zc_inserts: Vec<ironcache_runtime::ZcInsert> = Vec::new();
    // The zero-copy PINS (#515 P4): the frozen-slot handles (store `ZcPin`s, type-erased) that keep
    // each `zc_inserts` region alive until the send's CQE -- the io_uring send OWNS them, so even a
    // cancelled send reads valid memory. Drained (taken) with `zc_inserts` at every flush; EMPTY in
    // P4b (nothing pins yet), so the flush is byte-identical. P4c's `get_home_by_ref` pushes here.
    let mut zc_pins: Vec<Box<dyn core::any::Any>> = Vec::new();
    // #515 P4c: INSTALL this shard thread's zero-copy GET sink (once per thread -- idempotent), so
    // `get_home_by_ref` splices a large String hit's value straight from the store instead of copying
    // it into `out`. Installed ONLY here (the io_uring serve loop); the tokio loop never installs one,
    // so `get_home_by_ref` there always copies. Left installed for the thread's life -- every command
    // drains it back to empty (see `drain_zc_sink` / `ZC_SINK`), so sharing it across the connections
    // multiplexed on this shard thread is sound.
    ZC_SINK.with(|c| {
        let mut g = c.borrow_mut();
        if g.is_none() {
            *g = Some(ZcSink::default());
        }
    });
    // CROSS-SHARD HOP OVERLAP (#8 / #514): the run of DEFERRED remote hops awaiting assembly, mirrored
    // from the tokio serve loop. Parked as they are decoded and drained (in order) at the next barrier /
    // error / end of batch, so a run of pipelined remote-key ops overlaps the owner's work instead of
    // serializing on each cross-thread round-trip. Always empty between batches (drained before every
    // flush), so it carries no state across the outer loop.
    let mut pending: Vec<DeferredHop> = Vec::new();
    // Send the replies so far. `false` if the connection has to be closed.
    macro_rules! flush {
        () => {
            send_out_generic(
                &rt,
                &mut stream,
                &client,
                &mut nudges,
                &env,
                &state_rc,
                &mut out,
                &mut zc_inserts,
                &mut zc_pins,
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
                &push_tx,
                &shed_flag,
                &inbox,
            )
            .await
        };
    }

    'conn: loop {
        // OUTPUT-BUFFER hard cap (PROD-SAFETY #5 / #529), identical to the tokio path: read the live
        // cap ONCE per batch and enforce it both INSIDE the decode loop after each command's reply is
        // appended (#529: bound resident output so one pipelined batch of large-reply commands cannot
        // OOM the host) and again pre-flush after the batch is assembled. `0` disables the cap.
        let obl = ctx.runtime.output_buffer_limit();
        // #510 ZERO-COPY PARSE (mirrors the tokio loop): wrap the accumulated read buffer as a
        // shared `Bytes` for this batch (O(1) move) so each decoded argument is a refcounted SLICE
        // of it, not a per-arg heap allocation + memcpy. `read_buf` is emptied here and the
        // unconsumed trailing frame is moved back into it after the batch; we `advance` `batch` per
        // consumed frame in place of a running cursor (and replace the old post-batch `drain`).
        let mut batch = Bytes::from(std::mem::take(&mut read_buf));
        loop {
            match decode_shared(&batch, &limits) {
                DecodeOutcome::Complete { request, consumed } => {
                    // CLIENT KILL (PROD-7), as in the tokio loop: no other command begins.
                    if client.is_killed() {
                        break 'conn;
                    }
                    // BARRIER (#8): a command that will not itself be parked as a hop must see every
                    // parked hop ahead of it APPLIED, so send and answer them before it starts. The
                    // parked hops have not been sent yet at this point, and even a command on this
                    // connection's own shard would otherwise overtake them.
                    let mut plan = RoutePlan::new(&ctx, &conn, &request, home);
                    // A long run is not allowed to grow any further either.
                    if !pending.is_empty()
                        && (pending.len() >= MAX_PARKED_HOPS || !plan.joins_hop_run(&conn))
                    {
                        drain_hops!();
                    }
                    // CLIENT PAUSE (#388), as in the tokio loop: nothing may be awaited between the last
                    // look at the pause and the command. That the client leaves during the pause is only
                    // noticed afterwards here. To notice it earlier, this would have to receive in the
                    // meantime, and what it receives is lost if it stops waiting for it.
                    if held_up_for(&ctx, &env, &conn, &request).is_some() {
                        drain_hops!();
                        conn.last_command = code_of(&request);
                        publish(&conn, &read_buf, &out);
                        if !flush!() {
                            break 'conn;
                        }
                        let _held_up = client.held_up();
                        while let Some(left) = held_up_for(&ctx, &env, &conn, &request) {
                            if has_ended(&ctx, &env, &mut conn, &shed_flag, &shutdown).is_some() {
                                break 'conn;
                            }
                            tokio::select! {
                                () = woken(&ctx, &env, &conn, &mut nudges, &shed_flag) => {}
                                () = rt.timer(left) => {}
                            }
                        }
                        // Its key may belong to somebody else by now.
                        plan = RoutePlan::new(&ctx, &conn, &request, home);
                    }
                    // What others had for the client by now comes before the reply to this command.
                    if gets_pushes(&conn) && !add_pushes(&ctx, &mut conn, &mut push_rx, &mut out) {
                        break 'conn;
                    }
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
                    // CLIENT TRACKING (#409): snapshot whether this connection was tracking / in
                    // BCAST mode BEFORE dispatch, so the hook can detect the ON->OFF / RESET and the
                    // BCAST enter/leave transitions (purge or register prefixes accordingly).
                    let was_tracking = conn.tracking_on;
                    let was_bcast = conn.tracking_bcast;
                    // Set by a blocking command that would have to wait, see below.
                    let mut block_request: Option<BlockPark> = None;
                    // #8 / #514: the io_uring loop opts IN to hop deferral, mirroring the tokio serve
                    // loop -- route_and_dispatch ENQUEUES a single-key remote hop and sets this to
                    // `Deferred(rx)` without awaiting, so a run of pipelined hops overlaps the owner's
                    // work; we park it in `pending` and drain the run in order at the next barrier.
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
                        // #8 / #514: io_uring loop opts IN to hop deferral (mirrors the tokio loop).
                        true,
                        &mut deferred_hop,
                    )
                    .await;
                    // #8 / #514 OVERLAP: a DEFERRED remote hop -- park it and keep decoding, so the next
                    // command's hop is issued while this owner works. `out` is UNTOUCHED (the reply is
                    // encoded later, in order), so FIFO on the wire is preserved. A hop is never a
                    // blocking command and never closes the connection, so we skip the hooks + the rest
                    // and go straight to the next command; its hooks run at drain time.
                    if let coordinator::HopOutcome::Deferred(target) = deferred_hop {
                        pending.push(DeferredHop {
                            target,
                            db: conn.db,
                            request,
                            cmd_start,
                            was_tracking,
                            was_bcast,
                            slow_threshold,
                            proto: conn.proto,
                            silent: conn.hides_reply(),
                        });
                        batch.advance(consumed);
                        continue;
                    }
                    // REFUSED HOP, identical to the tokio loop: hops are still parked, so this command was
                    // planned as one of them but got an error at a gate and changed nothing. Lift its
                    // error reply aside, answer the hops ahead of it, then put the error behind them
                    // (FIFO), re-basing `out_before`. It has no zero-copy splices to move: only a GET
                    // that hit on THIS shard makes one, and that waits for the parked hops up front.
                    if !pending.is_empty() {
                        let refusal = out.split_off(out_before);
                        drain_hops!();
                        out_before = out.len();
                        out.extend_from_slice(&refusal);
                    }
                    // #515 P4c: DRAIN this command's zero-copy splices (a large home-GET hit may have
                    // pinned its value + pushed a splice) into the flush lists. A command that made one
                    // reaches here with NO `.await` since `route_and_dispatch` returned (no hop was
                    // parked), so the sink holds exactly THIS command's splices and no other multiplexed
                    // connection can have raced it.
                    let zc_before = zc_inserts.len();
                    drain_zc_sink(&mut zc_inserts, &mut zc_pins);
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
                        let reply_bytes =
                            u64::try_from(out.len().saturating_sub(out_before)).unwrap_or(u64::MAX);
                        record_hotkeys(&ctx, &env, &request, cmd_elapsed_us, reply_bytes);
                    }
                    // CLIENT TRACKING (#409): register this command's read keys for a tracking
                    // connection, or invalidate a write's keys for every tracking client. The
                    // common no-tracking path is one cheap gate inside (see `apply_client_tracking`).
                    apply_client_tracking(
                        &conn,
                        &push_tx,
                        &shed_flag,
                        &request,
                        was_tracking,
                        was_bcast,
                    );
                    // OPTIN/OPTOUT (#409 stage 3): consume the one-shot CLIENT CACHING flag now that
                    // this command's track decision has used it (cleared except on CLIENT CACHING).
                    consume_caching_flag(&mut conn, &request);
                    if slow_threshold >= 0 {
                        record_slow_command(&ctx, &env, &conn, &request, cmd_start, slow_threshold);
                    }
                    let silent = hides_reply(&mut conn, &request, &out[out_before..]);
                    if silent {
                        out.truncate(out_before);
                        // There is one pin for each value.
                        zc_inserts.truncate(zc_before);
                        zc_pins.truncate(zc_before);
                    }
                    // The watches of a transaction that is over, on other shards.
                    if !conn.unwatch_elsewhere.is_empty() {
                        release_watches(&inbox, &mut conn).await;
                    }
                    batch.advance(consumed);
                    // This loop cannot wait. A blocking command that would have to gets the same reply
                    // at once as if its time was up already.
                    if let Some(park) = block_request {
                        let here = HomeShard {
                            ctx: &ctx,
                            id: home,
                            inbox: &inbox,
                            env: &env,
                            store_rc: &store_rc,
                            state_rc: &state_rc,
                            persist: persist.as_ref(),
                        };
                        let Some(reply) = park.give_up(here).await else {
                            break 'conn;
                        };
                        if !silent {
                            encode_into(&mut out, &reply, conn.proto);
                        }
                    }
                    if close {
                        flush!();
                        break 'conn;
                    }
                    // OUTPUT-BUFFER intra-batch cap (#529), identical to the tokio path: this
                    // command's reply is now in `out`; if the accumulated reply buffer has grown past
                    // the cap MID-BATCH, stop decoding and fall through to the post-batch drain +
                    // pre-flush check, which close the connection. Bounds resident output so a single
                    // pipelined batch of large-reply commands cannot OOM the host. At the default cap
                    // / `0` (disabled) this is a single never-taken compare on the hot path.
                    if obl > 0 && out.len() as u64 > obl {
                        break;
                    }
                }
                DecodeOutcome::Incomplete => break,
                DecodeOutcome::Error(e) => {
                    // Protocol error: write it and close the connection (hardening). #8 / #514: FIRST
                    // drain any pending cross-shard hops so the replies for the VALID commands that
                    // preceded the malformed frame still go out (in order) before the error + close --
                    // otherwise the overlap would silently drop them (the inline path flushed them).
                    drain_hops!();
                    if !conn.hides_reply() {
                        encode_into(&mut out, &ironcache_server::Value::Error(e), conn.proto);
                    }
                    flush!();
                    break 'conn;
                }
            }
        }

        // CROSS-SHARD HOP OVERLAP (#8 / #514): the batch ended (decode Incomplete) with a run of remote
        // hops still pending (no trailing barrier drained them). Assemble their replies into `out` NOW,
        // in order, BEFORE the flush -- so every reply for this batch is on the wire in command order.
        drain_hops!();
        // What others have for the client goes along with the replies.
        if gets_pushes(&conn) && !add_pushes(&ctx, &mut conn, &mut push_rx, &mut out) {
            break;
        }

        // #510: `batch` now holds exactly the unconsumed trailing bytes (a partial frame, or empty). They
        // wait in `read_buf` for the rest.
        put_back(&mut batch, &mut read_buf);

        // OUTPUT-BUFFER hard cap (PROD-SAFETY #5), identical to the tokio path: the pre-flush check,
        // using the `obl` read once at the top of this batch (shared with the intra-batch check).
        if obl > 0 && out.len() as u64 > obl {
            break;
        }

        // Now wait for the next commands. Messages from others are sent in the meantime, but only after the
        // replies above (SERVER_PUSH.md).
        publish(&conn, &read_buf, &out);
        if !flush!()
            || !idle_generic(
                &rt,
                &mut stream,
                &ctx,
                &env,
                &state_rc,
                &mut conn,
                &mut nudges,
                &mut push_rx,
                &shed_flag,
                &shutdown,
                &mut read_buf,
                &mut out,
            )
            .await
        {
            break;
        }
    }

    // Connection close: same shard-local cleanup the tokio path performs (subscription table,
    // dropped push_tx, watch deregistration, connection-close counter). The conn-gate + registry
    // guards release on Drop as this function returns.
    deregister_all_subscriptions(&conn);
    drop(push_tx);
    end_watches(&store_rc, &mut conn);
    release_watches(&inbox, &mut conn).await;
    state_rc.borrow_mut().counters.on_connection_close();
}

/// Thin TOKIO-URING wrapper: does the concrete-`UringTcpStream` per-connection setup (peer/local
/// address for CLIENT INFO + SO_KEEPALIVE, both via the runtime crate's borrowed-fd helpers so the
/// `unsafe` stays out of this crate), then runs the shared [`serve_connection_generic`] loop.
#[cfg(all(target_os = "linux", feature = "io_uring"))]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn serve_connection_uring(
    rt: ironcache_runtime::IoUringRuntime,
    stream: ironcache_runtime::UringTcpStream,
    home: ShardId,
    ctx: ServerContext,
    default_proto: ProtoVersion,
    inbox: coordinator::Inbox,
    persist: Option<Arc<crate::persist::PersistState>>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
) {
    let (addr, laddr) = ironcache_runtime::peer_local_addrs(&stream);
    let fd = std::os::fd::AsRawFd::as_raw_fd(&stream);
    ironcache_runtime::set_keepalive_uring(&stream, ctx.runtime.tcp_keepalive_secs());
    serve_connection_generic(
        rt,
        stream,
        home,
        ctx,
        default_proto,
        inbox,
        persist,
        addr,
        laddr,
        fd,
        shutdown,
    )
    .await;
}

/// Thin RAW io_uring wrapper (#682 P2): the same per-connection setup as `serve_connection_uring`
/// but on the raw backend's concrete `RawUringTcpStream`, then the SAME shared generic serve loop.
#[cfg(all(target_os = "linux", feature = "io_uring_raw"))]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn serve_connection_raw_uring(
    rt: ironcache_runtime::RawIoUringRuntime,
    stream: ironcache_runtime::RawUringTcpStream,
    home: ShardId,
    ctx: ServerContext,
    default_proto: ProtoVersion,
    inbox: coordinator::Inbox,
    persist: Option<Arc<crate::persist::PersistState>>,
    shutdown: Arc<std::sync::atomic::AtomicBool>,
) {
    let (addr, laddr) = ironcache_runtime::peer_local_addrs_raw(&stream);
    let fd = std::os::fd::AsRawFd::as_raw_fd(&stream);
    ironcache_runtime::set_keepalive_raw(&stream, ctx.runtime.tcp_keepalive_secs());
    serve_connection_generic(
        rt,
        stream,
        home,
        ctx,
        default_proto,
        inbox,
        persist,
        addr,
        laddr,
        fd,
        shutdown,
    )
    .await;
}

/// Put the commands that have not run yet into `read_buf`, which is empty, and go on with them later. Nothing
/// keeps the buffer any more that they came in. That can be a large one.
fn put_back(batch: &mut Bytes, read_buf: &mut Vec<u8>) {
    read_buf.reserve(batch.len() + RECEIVE_ROOM);
    read_buf.extend_from_slice(batch);
    *batch = Bytes::new();
}

/// [`send_out`](super::serve_wait::send_out) for the io_uring loop. It also sends the values that a `GET` has
/// left in the store (#515): `zc_inserts` says where in `out` they belong, and `zc_pins` keeps them alive.
/// The kernel may read from both until it is done, also if nobody waits for it any more. That is why the
/// send owns them.
#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
#[allow(clippy::too_many_arguments)]
async fn send_out_generic<R>(
    rt: &R,
    stream: &mut R::Stream,
    client: &ironcache_observe::ClientHandle,
    nudges: &mut Nudges,
    env: &Rc<RefCell<ironcache_env::SystemEnv>>,
    state_rc: &Rc<RefCell<ShardState>>,
    out: &mut Vec<u8>,
    zc_inserts: &mut Vec<ironcache_runtime::ZcInsert>,
    zc_pins: &mut Vec<Box<dyn core::any::Any>>,
) -> bool
where
    R: ironcache_runtime::BatchedRecvSend,
{
    // Around each value there is something in `out`, so there is nothing to send if that is empty.
    if out.is_empty() {
        return true;
    }
    let bytes = out.len() + zc_inserts.iter().map(|i| i.len).sum::<usize>();
    client.sends(bytes);
    let sent = rt.send_zc(
        stream,
        std::mem::take(out),
        std::mem::take(zc_inserts),
        std::mem::take(zc_pins),
    );
    let returned = tokio::select! {
        biased;
        returned = sent => returned,
        () = nudges.killed() => return false,
    };
    let Ok(returned) = returned else { return false };
    *out = returned;
    out.clear();
    has_gone(client, env, state_rc, bytes);
    true
}

/// [`ClientSide::idle`] for the io_uring loop: wait until the client has sent something. It returns `true`,
/// too, if others had something for the client, which it has been sent by then. `false` means that the
/// connection has to be closed.
///
/// LIMITATION: what has been received is lost if nobody waits for it any more. So this goes on waiting for the
/// same bytes after a nudge, but it cannot do that when there is a message to send. A client that sends
/// commands just when it gets a message can lose them. This only happens with the tokio-uring backend: the
/// raw one keeps what it receives (#513). `recv_batch` must not be mixed with a plain `recv` there.
#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
#[allow(clippy::too_many_arguments)]
async fn idle_generic<R>(
    rt: &R,
    stream: &mut R::Stream,
    ctx: &ServerContext,
    env: &Rc<RefCell<ironcache_env::SystemEnv>>,
    state_rc: &Rc<RefCell<ShardState>>,
    conn: &mut ConnState,
    nudges: &mut Nudges,
    pushes: &mut tokio::sync::mpsc::Receiver<crate::pubsub::ServerPush>,
    shed: &crate::pubsub::ShedSignal,
    shutdown: &std::sync::atomic::AtomicBool,
    read_buf: &mut Vec<u8>,
    out: &mut Vec<u8>,
) -> bool
where
    R: ironcache_runtime::BatchedRecvSend,
{
    let listens = gets_pushes(conn);
    let ends = async {
        while has_ended(ctx, env, conn, shed, shutdown).is_none() {
            woken(ctx, env, conn, nudges, shed).await;
        }
    };
    let push = tokio::select! {
        biased;
        received = rt.recv_batch(stream, read_buf) => {
            let Ok(bytes) = received else { return false };
            return has_arrived(ctx, env, state_rc, conn, bytes, read_buf);
        }
        push = pushes.recv(), if listens => push,
        () = ends => return false,
    };
    let Some(push) = push else { return false };
    let client = Arc::clone(&conn.client);
    add_push(ctx, conn, &push, out)
        && add_pushes(ctx, conn, pushes, out)
        && send_out_generic(
            rt,
            stream,
            &client,
            nudges,
            env,
            state_rc,
            out,
            &mut Vec::new(),
            &mut Vec::new(),
        )
        .await
}

/// Whether the SUBSCRIBE-MODE gate BLOCKS `cmd_upper` for this connection (SERVER_PUSH.md #20,
/// PR 91a), writing the byte-exact Redis error into `out` and bumping `commands_processed` when
/// it does. A RESP2 subscriber may run ONLY the pub/sub control set + PING/QUIT/RESET; RESP3 has
/// NO restriction. Returns `false` (does nothing) when the connection is not a RESP2 subscriber
/// or the command is allowed.
///
/// This gate is enforced in TWO places by necessity: `dispatch` checks it on the HOME path, but a
/// subscriber's KEYED command on a REMOTE-owned key takes the `dispatch_via` hop (and the multikey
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
        &ironcache_server::Value::error(ironcache_protocol::ErrorReply::subscribe_mode(&name)),
        conn.proto,
    );
    true
}
