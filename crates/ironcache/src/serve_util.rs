// SPDX-License-Identifier: MIT OR Apache-2.0
//! Two small helpers that nearly every serve submodule calls: the reply-encoder shim and the
//! routing-token uppercaser.

use ironcache_server::ProtoVersion;

/// Encode `value` and append the bytes to `out`. `Vec<u8>` is a `bytes::BufMut` sink, so
/// `encode` writes the reply STRAIGHT into `out` -- no per-reply `BytesMut` allocation and no
/// intermediate copy (the encoder is generic over the sink; PROTOCOL.md's zero-copy note).
pub(crate) fn encode_into(out: &mut Vec<u8>, value: &ironcache_server::Value, proto: ProtoVersion) {
    ironcache_protocol::encode(out, value, proto);
}

/// ASCII-uppercase the command token for routing classification (RESP command tokens are
/// ASCII; mirrors the dispatcher's own case-insensitive token handling). The classified
/// token is used ONLY to pick a route; dispatch re-uppercases its own copy. `pub(crate)`
/// so the [`crate::coordinator`] drain loop classifies the same way (keyed vs whole-keyspace).
///
/// Delegates to the canonical [`ironcache_server::cmd_util::ascii_upper`], whose stack-backed
/// `UpperToken` classifies the per-command token with NO heap allocation on this hot path.
pub(crate) fn ascii_upper(b: &[u8]) -> ironcache_server::cmd_util::UpperToken {
    ironcache_server::cmd_util::ascii_upper(b)
}
