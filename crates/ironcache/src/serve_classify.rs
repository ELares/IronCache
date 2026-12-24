// SPDX-License-Identifier: MIT OR Apache-2.0
//! The commands that the serve router handles apart from all the others (#625): those that start or end a
//! subscription, and the coordinator's internal verbs, which no client may send. How a command runs whose
//! keys are on several shards is in `serve_spanning.rs`.

use super::{ShardState, encode_into};
use ironcache_server::{ConnState, Request};
use std::cell::RefCell;
use std::rc::Rc;

/// Whether `cmd_upper` starts or ends a subscription (SERVER_PUSH.md #20).
///
/// Their confirmations are pushes, one for each channel, and not a reply. So they cannot be queued in a
/// `MULTI`: there is no place for them among the replies of the `EXEC`.
pub(crate) fn is_subscribe_command(cmd_upper: &[u8]) -> bool {
    matches!(
        cmd_upper,
        b"SUBSCRIBE"
            | b"UNSUBSCRIBE"
            | b"PSUBSCRIBE"
            | b"PUNSUBSCRIBE"
            // Sharded Pub/Sub (#410).
            | b"SSUBSCRIBE"
            | b"SUNSUBSCRIBE"
    )
}

/// Reply the standard unknown-command error for a CLIENT-issued INTERNAL verb (like the
/// coordinator's `__ICPUBLISH`, COORDINATOR.md #107). A client must never reach it: this renders
/// the SAME `-ERR unknown command ...` reply the dispatch `_ =>` arm renders for a genuinely
/// unknown token (name + leading args, single-quoted), and bumps commands_processed like every
/// other reply path so the rejection still counts.
pub(crate) fn reject_internal_verb(
    conn: &ConnState,
    state_rc: &Rc<RefCell<ShardState>>,
    request: &Request,
    out: &mut Vec<u8>,
) {
    state_rc.borrow_mut().counters.on_command();
    let name = String::from_utf8_lossy(request.command()).into_owned();
    let rest: Vec<&[u8]> = request.args[1..].iter().map(bytes::Bytes::as_ref).collect();
    encode_into(
        out,
        &ironcache_server::Value::error(ironcache_protocol::ErrorReply::unknown_command(
            &name, &rest,
        )),
        conn.proto,
    );
}
