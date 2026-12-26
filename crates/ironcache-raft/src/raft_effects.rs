// SPDX-License-Identifier: MIT OR Apache-2.0
//! Raft effects split out of `lib.rs` (#625): the `TimerOp` arm/cancel taxonomy and the `Effects` set a step returns (outbound messages, timer ops, persistence intents). Behavior-preserving relocation; re-exported from the crate root.

use core::time::Duration;

use crate::{NodeId, RaftMsg};

// ---------------------------------------------------------------------------
// Effects.
// ---------------------------------------------------------------------------

/// A timer arm or cancel a step intends, mirroring the sim's timer model.
///
/// The engine never touches a clock directly; it asks the caller to (re)arm or
/// cancel a logical timer identified by a `token` ([`ELECTION_TIMEOUT`] or
/// [`HEARTBEAT`]). Re-arming a token replaces it (latest arm wins), which is how
/// "reset my election timeout" is expressed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimerOp {
    /// Arm `token` to fire `after` the current time. Replaces any prior arm.
    Set {
        /// The timer identifier ([`ELECTION_TIMEOUT`] / [`HEARTBEAT`]).
        token: u64,
        /// How long after "now" the timer should fire.
        after: Duration,
    },
    /// Cancel `token` if armed (a no-op otherwise).
    Cancel {
        /// The timer identifier to cancel.
        token: u64,
    },
}

/// The non-persistent effects a single step intends: outbound messages and timer
/// operations.
///
/// Persistence is NOT recorded here; it is written through [`RaftStorage`] during
/// the step (the paper requires persistent state be stable before the RPC reply
/// is sent, and modeling it as a deferred effect would break that ordering).
/// `sends` and `timer_ops` are in issue order; the caller drains them after the
/// step returns (timer ops then sends, by the sim's convention).
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Effects {
    /// Messages to send, as `(destination, message)`, in issue order.
    pub sends: Vec<(NodeId, RaftMsg)>,
    /// Timer arm / cancel operations, in issue order.
    pub timer_ops: Vec<TimerOp>,
}

impl Effects {
    /// An empty effect set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub(crate) fn send(&mut self, to: NodeId, msg: RaftMsg) {
        self.sends.push((to, msg));
    }

    #[inline]
    pub(crate) fn set_timer(&mut self, token: u64, after: Duration) {
        self.timer_ops.push(TimerOp::Set { token, after });
    }

    #[inline]
    pub(crate) fn cancel_timer(&mut self, token: u64) {
        self.timer_ops.push(TimerOp::Cancel { token });
    }
}
