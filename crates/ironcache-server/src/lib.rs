// SPDX-License-Identifier: MIT OR Apache-2.0
//! The IronCache server layer: per-connection state and Tier-0 command dispatch
//! (PROTOCOL.md, COMMANDS.md, CONNECTION_LIFECYCLE.md).
//!
//! This crate is runtime-agnostic and time-agnostic: it takes a [`ironcache_env`]
//! clock and never touches the OS clock, sockets, or RNG directly (ADR-0003). The
//! binary wires it to the concrete runtime and Env.
//!
//! Entry points:
//! - [`ConnState`] - per-connection state (proto, db, name, auth, id).
//! - [`ServerContext`] - immutable server-wide facts (password, databases, info).
//! - [`dispatch`] - map a parsed request to a reply, mutating state as needed.

#![forbid(unsafe_code)]

pub mod acl;
pub mod admission;
pub mod bits;
pub mod cmd_acl;
pub mod cmd_bitmap;
pub mod cmd_block;
pub mod cmd_client;
pub mod cmd_cluster;
pub mod cmd_command;
pub mod cmd_config;
pub mod cmd_dump;
pub mod cmd_expire;
pub mod cmd_hash;
pub mod cmd_hll;
pub mod cmd_introspect;
pub mod cmd_keyspace;
pub mod cmd_list;
pub mod cmd_set;
pub mod cmd_sort;
pub mod cmd_string;
pub mod cmd_util;
pub mod cmd_zset;
pub mod cmd_zset_combine;
pub mod command_spec;
pub mod command_stats;
pub mod conn;
mod decimal;
pub mod dispatch;
pub mod glob;
pub mod memory;
pub mod names;
pub mod parts;
pub mod rdb;
pub mod replication;
pub mod replies;
pub mod route;
mod scan_options;
mod string_options;
pub mod subcommands;
pub mod tracking;

// The ACL engine (#106): the runtime-mutable user registry + the user model + the rule
// parser + the per-command/key/channel category map. `AclState` is carried by
// `ServerContext`; the serve layer reads it for AUTH + per-command enforcement.
pub use acl::{AclParseError, AclResolution, AclState, Category, DEFAULT_USER, User};
// The `ACL` command family (#106): the serve layer calls `dispatch_acl` to run the ACL
// admin verbs (WHOAMI/LIST/USERS/GETUSER/SETUSER/DELUSER/CAT/GENPASS/SAVE/LOAD) and acts on
// the returned `AclSideEffect` (the aclfile SAVE/LOAD I/O it owns).
pub use cmd_acl::{AclSideEffect, dispatch_acl};

// PROD-9 leader-hint: the serve-layer raft-mode CLUSTER mutator resolves which node is the raft
// LEADER (and its advertised CLIENT endpoint) for a NOTLEADER redirect, so an operator who hit a
// FOLLOWER knows where to reissue. `resolve_leader_hint` reads the leader the `RaftHandle`
// recognizes and maps it to the leader's client `host:port` via the committed slot map.
pub use cmd_cluster::{LeaderHint, SlotScan, parse_slot_scan, resolve_leader_hint};

pub use admission::is_denyoom;
// The BLOCKING command family (PROD-9): the serve layer parses a blocking command into a
// [`cmd_block::BlockSpec`] (timeout + keys + op), ATTEMPTS the non-blocking op via
// [`cmd_block::try_block_op`], and has the client wait when every key is empty.
// `is_blocking_command` is the router's interception gate; `block_timeout_reply` is the
// nil-array timeout reply.
pub use cmd_block::{
    BlockOp, BlockSpec, BlockTimeoutMs, block_timeout_reply, cmd_block_nonblocking,
    is_blocking_command, is_blocking_pop, parse_block, parse_wait, try_block_op,
};
pub use cmd_sort::{sort_patterns_stay, sort_reads_unnamed_keys};
// The #89 single-source-of-truth command registry. `CommandClass` is also re-exported via
// `route` (its legacy path) below.
pub use command_spec::{
    Arity, CommandSpec, ICCOUNTKEYSINSLOT, ICEXISTS, ICGETKEYSINSLOT, ICINFOKEYSPACE, ICPUBLISH,
    ICSPUBLISH, KeySpecKind, check, is_write, request_is_write_for_pause, request_writes, spec_of,
};
pub use command_stats::{command_number, was_refused};
pub use conn::{ConnState, with_its_own_memory};
pub use dispatch::{
    EXPIRE_CYCLE_INTERVAL, KeyspaceFn, MAX_RECLAIM_PER_CALL, MAX_RECLAIM_PER_CYCLE, MemoryFn,
    RollupFn, ServerContext, Shutdown, ShutdownMode, TIMERS_PER_CYCLE, acl_enforce,
    acl_resolve_if_stale, dispatch, dispatch_remote_keyed, dispatch_remote_whole_keyspace,
    dispatch_with_cmd, exec_denies, is_logged_out, look_up, maybe_hot_swap_policy, must_log_in,
    parse_bgsave, parse_shutdown, refuse, replicas_up_to_date, subscription_denies,
};
pub use memory::{MemoryLimit, Room, ShardAccounting, admit, make_room, room_needed};
pub use replication::replication_info;
pub use replies::{Allowance, Rest, Values};
pub use route::{CommandClass, KeySpec, Layout, classify, command_keys, single_key};

// Re-export the Raft control-plane handle (HA-4c) carried by `ServerContext::raft`, so the
// serve layer can name it via `ironcache_server::RaftHandle` without taking its own raft-net
// dependency edge. A `ProposeOutcome` says what has become of a change of the cluster, and a
// `ClusterConfig` who belongs to it.
pub use ironcache_raft_net::{ClusterConfig, ProposeOutcome, RaftHandle, Status, View};

// Re-export the observe types the binary supplies to dispatch (the memory figures of the
// process, and the per-command counter deltas the serve loop folds into the shard counters
// after dispatch returns).
pub use ironcache_observe::{CounterDeltas, MemoryInfo};

// Re-export the protocol types callers need so the binary depends on one crate
// for the server surface.
pub use ironcache_protocol::{
    DecodeOutcome, ErrorReply, Limits, Partial, ProtoVersion, Request, Value, decode,
    decode_shared, encode,
};

// Re-export the storage WAIST types the binary needs to construct/pass a store and
// the `now` basis. The binary depends on ironcache-storage transitively through
// here for the trait, and on ironcache-store directly for the concrete impl. `Admit`
// is the PR-3a admission surface dispatch bounds on (evict-to-fit + policy queries);
// `ActiveExpiry` is the PR-3b active-drain surface (expire_due). `Watch` is the
// PR-10b WATCH optimistic-lock surface (watch_snapshot/watch_is_dirty/unwatch) dispatch
// bounds on; `WatchEntry` is the per-key snapshot the connection holds.
pub use ironcache_storage::{
    ActiveExpiry, Admit, Keyspace, ScanCursor, Store, UnixMillis, Watch, WatchEntry,
};
