// SPDX-License-Identifier: MIT OR Apache-2.0
//! A compact, hand-rolled binary codec for [`RaftMsg`] (HA-4a).
//!
//! The pure engine ([`ironcache_raft`]) models a Raft RPC as a plain `RaftMsg`
//! value; to drive it over the real cluster bus the adapter must serialize that
//! value to bytes on the sending node and reconstruct the IDENTICAL value on the
//! receiving node. This module is that serialization, and it is the ONE place a
//! wire-level mistake could silently corrupt consensus (a flipped field, a
//! mis-framed entry vector, a truncated payload), so it is deliberately simple,
//! self-delimiting, and round-trip tested over EVERY variant
//! ([`super::tests::codec_round_trips_every_raftmsg_variant`]).
//!
//! ## Why hand-rolled (no serde)
//!
//! The workspace carries no serde dependency on the engine crates; adding one to a
//! boundary adapter would pull a derive-macro tree into the consensus path for no
//! benefit. The `RaftMsg` surface is small and stable (four RPC variants plus the
//! local `Propose`, a handful of scalar fields, and a `Vec<LogEntry>` whose payload
//! is one of three shapes), so a fixed-layout binary encoding is both smaller and
//! easier to audit than a generic format.
//!
//! ## Layout
//!
//! Everything is little-endian and length-delimited so decode never reads past a
//! field. A `u64` is 8 bytes; a [`NodeId`] is its inner `u64`; a variable-length
//! blob (a `Bytes` payload, a config id `String`, a slot list) is a `u64` length
//! prefix followed by that many bytes / elements. Each message, entry, and payload
//! leads with a single discriminant byte. Decode is total: any malformed,
//! truncated, or unknown-discriminant input yields `None` (the caller drops the
//! frame; Raft retries via heartbeat), never a panic. The same is true for a message
//! that contradicts itself (`is_sound`): the engine relies on what it is told.
//!
//! The encoded `RaftMsg` is carried as the third argument of the cluster-bus
//! command `["RAFTMSG", <self_node_id_decimal>, <encoded-bytes>]`
//! (see [`super::RAFTMSG`]); this module owns only the third argument's bytes, not
//! the RESP framing around it.

use core::time::Duration;

use ironcache_raft::{EntryPayload, LogEntry, MembershipChange, ProposeOutcome, RaftMsg};

use crate::entry::{
    Cursor, get_entry, get_members_at_end, get_payload, put_blob, put_entry, put_members_at_end,
    put_node, put_payload, put_u64,
};

// Message discriminants (the outer `RaftMsg` variant tag).
const MSG_REQUEST_VOTE: u8 = 1;
const MSG_REQUEST_VOTE_RESP: u8 = 2;
const MSG_APPEND_ENTRIES: u8 = 3;
const MSG_APPEND_ENTRIES_RESP: u8 = 4;
const MSG_PROPOSE: u8 = 5;
// HA-9 leader-forwarding: new transport-level message tags continue from 6 (the next free value).
const MSG_FORWARD_PROPOSE: u8 = 6;
const MSG_FORWARD_PROPOSE_RESULT: u8 = 7;
// HA-3c snapshot install: new RPC message tags continue from 8 (the next free value).
const MSG_INSTALL_SNAPSHOT: u8 = 8;
const MSG_INSTALL_SNAPSHOT_RESP: u8 = 9;
// PROD-9 Pre-Vote (Ongaro section 9.6): additive RPC tags continue from 10 (the next free
// value). A peer that predates pre-vote returns None on these unknown discriminants (a
// dropped frame), so a mixed-version cluster mid-upgrade degrades to no-pre-vote rather than
// misparsing -- the frames are strictly additive and never collide with an existing tag.
const MSG_PRE_VOTE: u8 = 10;
const MSG_PRE_VOTE_RESP: u8 = 11;

// What has become of a forwarded proposal (the `ProposeOutcome` variant tag).
const OUTCOME_NOT_LEADER: u8 = 0;
const OUTCOME_COMMITTED: u8 = 1;
const OUTCOME_TOO_EARLY: u8 = 2;
const OUTCOME_TOO_FEW: u8 = 3;

// ---------------------------------------------------------------------------
// Encoding.
// ---------------------------------------------------------------------------

/// Serialize a [`RaftMsg`] to the wire bytes carried in the `RAFTMSG` command.
///
/// The inverse of [`decode_raft_msg`]; the pair round-trips every variant
/// byte-for-byte (the codec round-trip test is the gate). The output is a fresh
/// `Vec<u8>` the adapter hands to [`ironcache_clusterbus::encode_command`] as a
/// bulk-string argument.
// One flat match arm per `RaftMsg` variant (PROD-9 added the two Pre-Vote arms), so the
// function is long by construction; the per-variant layout is the clearest form and the
// decode mirror is held in lockstep, so the length is intentional rather than refactorable.
#[allow(clippy::too_many_lines)]
#[must_use]
pub fn encode_raft_msg(msg: &RaftMsg) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    match msg {
        RaftMsg::RequestVote {
            term,
            candidate,
            last_log_index,
            last_log_term,
        } => {
            out.push(MSG_REQUEST_VOTE);
            put_u64(&mut out, *term);
            put_node(&mut out, *candidate);
            put_u64(&mut out, *last_log_index);
            put_u64(&mut out, *last_log_term);
        }
        RaftMsg::RequestVoteResp { term, vote_granted } => {
            out.push(MSG_REQUEST_VOTE_RESP);
            put_u64(&mut out, *term);
            out.push(u8::from(*vote_granted));
        }
        RaftMsg::PreVote {
            term,
            candidate,
            last_log_index,
            last_log_term,
        } => {
            // PROD-9 Pre-Vote: byte-identical layout to RequestVote (term, candidate, the
            // two up-to-date fields), distinguished only by the MSG_PRE_VOTE tag.
            out.push(MSG_PRE_VOTE);
            put_u64(&mut out, *term);
            put_node(&mut out, *candidate);
            put_u64(&mut out, *last_log_index);
            put_u64(&mut out, *last_log_term);
        }
        RaftMsg::PreVoteResp { term, vote_granted } => {
            out.push(MSG_PRE_VOTE_RESP);
            put_u64(&mut out, *term);
            out.push(u8::from(*vote_granted));
        }
        RaftMsg::AppendEntries {
            term,
            leader,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
        } => {
            out.push(MSG_APPEND_ENTRIES);
            put_u64(&mut out, *term);
            put_node(&mut out, *leader);
            put_u64(&mut out, *prev_log_index);
            put_u64(&mut out, *prev_log_term);
            put_u64(&mut out, *leader_commit);
            // The entries vector, length-prefixed so decode knows exactly how many
            // to read (a heartbeat is simply a zero-length vector).
            put_u64(&mut out, entries.len() as u64);
            for entry in entries {
                put_entry(&mut out, entry);
            }
        }
        RaftMsg::AppendEntriesResp {
            term,
            success,
            match_index,
        } => {
            out.push(MSG_APPEND_ENTRIES_RESP);
            put_u64(&mut out, *term);
            out.push(u8::from(*success));
            put_u64(&mut out, *match_index);
        }
        RaftMsg::Propose { payload } => {
            out.push(MSG_PROPOSE);
            put_payload(&mut out, payload);
        }
        RaftMsg::ForwardPropose { corr, payload } => {
            // HA-9: the correlation id then the opaque payload to propose on the leader.
            out.push(MSG_FORWARD_PROPOSE);
            put_u64(&mut out, *corr);
            put_payload(&mut out, payload);
        }
        RaftMsg::ForwardProposeResult { corr, outcome } => {
            out.push(MSG_FORWARD_PROPOSE_RESULT);
            put_u64(&mut out, *corr);
            put_outcome(&mut out, *outcome);
        }
        RaftMsg::InstallSnapshot {
            term,
            leader_id,
            last_included_index,
            last_included_term,
            offset,
            data,
            done,
            members,
        } => {
            // HA-3c: term, leader, the snapshot's (index, term). PROD-9: the chunk OFFSET,
            // the chunk bytes as a length-prefixed blob, and the `done` last-chunk flag (a
            // single byte). HA-3d: the members (voter + learner node sets) as of the
            // snapshot, each a length-prefixed list of NodeIds, so an installing
            // follower can rebuild its configuration (its log below the snapshot is gone).
            // The new `offset` / `done` fields are positioned BETWEEN the meta and the
            // members; they extend the frame additively (an old peer that predates chunking
            // returns None on decode rather than misparsing, see decode_raft_msg).
            out.push(MSG_INSTALL_SNAPSHOT);
            put_u64(&mut out, *term);
            put_node(&mut out, *leader_id);
            put_u64(&mut out, *last_included_index);
            put_u64(&mut out, *last_included_term);
            put_u64(&mut out, *offset);
            put_blob(&mut out, data);
            out.push(u8::from(*done));
            put_members_at_end(&mut out, members);
        }
        RaftMsg::InstallSnapshotResp {
            term,
            last_included_index,
            installed,
            next_offset,
        } => {
            // HA-3c: the follower's term (the leader steps down on a higher one) PLUS the
            // ECHOED snapshot index. PROD-9: the `installed` flag (the final chunk was
            // applied) and the `next_offset` the follower next expects (for a buffered /
            // rejected chunk). The leader advances match_index/next_index from the echoed
            // index only on `installed`, NOT from its own current snapshot meta, so a second
            // compaction inside the in-flight InstallSnapshot window can never over-advance
            // the follower's match_index (Figure 13).
            out.push(MSG_INSTALL_SNAPSHOT_RESP);
            put_u64(&mut out, *term);
            put_u64(&mut out, *last_included_index);
            out.push(u8::from(*installed));
            put_u64(&mut out, *next_offset);
        }
    }
    out
}

/// Append a [`ProposeOutcome`]: its discriminant byte, then a number, whatever the outcome is. That is the index of the
/// entry, the time to wait in nanoseconds, or nothing in particular.
fn put_outcome(out: &mut Vec<u8>, outcome: ProposeOutcome) {
    let (tag, number) = match outcome {
        ProposeOutcome::NotLeader => (OUTCOME_NOT_LEADER, 0),
        ProposeOutcome::Committed(index) => (OUTCOME_COMMITTED, index),
        ProposeOutcome::TooEarly(wait) => {
            let nanos = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
            (OUTCOME_TOO_EARLY, nanos)
        }
        ProposeOutcome::TooFew => (OUTCOME_TOO_FEW, 0),
    };
    out.push(tag);
    put_u64(out, number);
}

// ---------------------------------------------------------------------------
// Decoding.
// ---------------------------------------------------------------------------

/// Deserialize a [`RaftMsg`] from the `RAFTMSG` command's encoded-bytes argument.
///
/// The inverse of [`encode_raft_msg`]. Returns `None` for ANY input that is not a
/// byte-exact encoding of some `RaftMsg` (unknown discriminant, short buffer,
/// non-UTF-8 config string, or trailing bytes after a complete message), and for a
/// message that no node can have written; the caller treats a `None` as a dropped frame.
#[must_use]
pub fn decode_raft_msg(buf: &[u8]) -> Option<RaftMsg> {
    let mut cur = Cursor::new(buf);
    let msg = match cur.u8()? {
        MSG_REQUEST_VOTE => RaftMsg::RequestVote {
            term: cur.u64()?,
            candidate: cur.node()?,
            last_log_index: cur.u64()?,
            last_log_term: cur.u64()?,
        },
        MSG_REQUEST_VOTE_RESP => RaftMsg::RequestVoteResp {
            term: cur.u64()?,
            vote_granted: cur.bool()?,
        },
        MSG_PRE_VOTE => RaftMsg::PreVote {
            term: cur.u64()?,
            candidate: cur.node()?,
            last_log_index: cur.u64()?,
            last_log_term: cur.u64()?,
        },
        MSG_PRE_VOTE_RESP => RaftMsg::PreVoteResp {
            term: cur.u64()?,
            vote_granted: cur.bool()?,
        },
        MSG_APPEND_ENTRIES => {
            let term = cur.u64()?;
            let leader = cur.node()?;
            let prev_log_index = cur.u64()?;
            let prev_log_term = cur.u64()?;
            let leader_commit = cur.u64()?;
            let count = usize::try_from(cur.u64()?).ok()?;
            let mut entries = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                entries.push(get_entry(&mut cur)?);
            }
            RaftMsg::AppendEntries {
                term,
                leader,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            }
        }
        MSG_APPEND_ENTRIES_RESP => RaftMsg::AppendEntriesResp {
            term: cur.u64()?,
            success: cur.bool()?,
            match_index: cur.u64()?,
        },
        MSG_PROPOSE => RaftMsg::Propose {
            payload: get_payload(&mut cur)?,
        },
        MSG_FORWARD_PROPOSE => RaftMsg::ForwardPropose {
            corr: cur.u64()?,
            payload: get_payload(&mut cur)?,
        },
        MSG_FORWARD_PROPOSE_RESULT => RaftMsg::ForwardProposeResult {
            corr: cur.u64()?,
            outcome: get_outcome(&mut cur)?,
        },
        MSG_INSTALL_SNAPSHOT => RaftMsg::InstallSnapshot {
            // Read in WIRE order: term, leader, (index, term), PROD-9 (offset, data blob,
            // done), then the HA-3d members (voters then learners). Field order in
            // this literal matches the encode order so the cursor reads sequentially correct;
            // a truncated frame (e.g. an old encoder that omitted offset/done) returns None at
            // the first missing field, dropping the frame rather than misparsing.
            term: cur.u64()?,
            leader_id: cur.node()?,
            last_included_index: cur.u64()?,
            last_included_term: cur.u64()?,
            offset: cur.u64()?,
            data: cur.blob()?,
            done: cur.bool()?,
            members: get_members_at_end(&mut cur)?,
        },
        MSG_INSTALL_SNAPSHOT_RESP => RaftMsg::InstallSnapshotResp {
            term: cur.u64()?,
            last_included_index: cur.u64()?,
            installed: cur.bool()?,
            next_offset: cur.u64()?,
        },
        _ => return None,
    };
    // Reject trailing bytes: a complete message must consume the whole frame.
    Some(msg).filter(|msg| cur.at_end() && is_sound(msg))
}

/// No log gets as long as this, and there are never so many elections. From here on, there is still room to count.
pub(crate) const MOST: u64 = 1 << 62;

/// Whether the log of a node can have an entry of this term at this index. Only where a log begins, there is none.
pub(crate) fn is_place(index: u64, term: u64) -> bool {
    index <= MOST && term <= MOST && (index == 0) == (term == 0)
}

/// Whether a node can have written this message.
fn is_sound(msg: &RaftMsg) -> bool {
    let its_term = term_of(msg).unwrap_or(0);
    let is_right = match *msg {
        RaftMsg::RequestVote {
            last_log_index: index,
            last_log_term: term,
            ..
        }
        | RaftMsg::PreVote {
            last_log_index: index,
            last_log_term: term,
            ..
        } => is_place(index, term) && term <= its_term,
        RaftMsg::AppendEntries {
            prev_log_index,
            prev_log_term,
            ref entries,
            leader_commit,
            ..
        } => {
            // Each entry comes right after the one before it, and is no older.
            let mut before = (prev_log_index, prev_log_term);
            let follows = |entry: &LogEntry| {
                let is_next = entry.index == before.0 + 1 && entry.term >= before.1.max(1);
                before = (entry.index, entry.term);
                let is_whole = match &entry.payload {
                    EntryPayload::Members(all) => all.cluster != 0 && all.are_known(),
                    _ => true,
                };
                is_next && is_whole
            };
            is_place(prev_log_index, prev_log_term)
                && entries.iter().all(follows)
                && before.1 <= its_term
                && leader_commit <= MOST
        }
        RaftMsg::AppendEntriesResp { match_index, .. } => match_index <= MOST,
        RaftMsg::InstallSnapshot {
            last_included_index: index,
            last_included_term: term,
            ref members,
            ..
        } => is_place(index, term) && (1..=its_term).contains(&term) && members.are_known(),
        RaftMsg::InstallSnapshotResp {
            last_included_index,
            ..
        } => last_included_index <= MOST,
        RaftMsg::Propose { ref payload } => !matches!(
            payload,
            EntryPayload::ConfigChange(_) | EntryPayload::Members(_)
        ),
        // Any node can ask for a node to come or to go. But only the leader knows which one has everything that it needs to
        // get a vote, and it writes down who the members are without being asked.
        RaftMsg::ForwardPropose { ref payload, .. } => !matches!(
            payload,
            EntryPayload::ConfigChange(
                MembershipChange::AddVoter(_) | MembershipChange::PromoteLearner(_)
            ) | EntryPayload::Members(_)
        ),
        RaftMsg::RequestVoteResp { .. }
        | RaftMsg::PreVoteResp { .. }
        | RaftMsg::ForwardProposeResult { .. } => true,
    };
    is_right && its_term <= MOST
}

/// The term in this message, if it has one.
pub(crate) fn term_of(msg: &RaftMsg) -> Option<u64> {
    match *msg {
        RaftMsg::RequestVote { term, .. }
        | RaftMsg::RequestVoteResp { term, .. }
        | RaftMsg::PreVote { term, .. }
        | RaftMsg::PreVoteResp { term, .. }
        | RaftMsg::AppendEntries { term, .. }
        | RaftMsg::AppendEntriesResp { term, .. }
        | RaftMsg::InstallSnapshot { term, .. }
        | RaftMsg::InstallSnapshotResp { term, .. } => Some(term),
        RaftMsg::Propose { .. }
        | RaftMsg::ForwardPropose { .. }
        | RaftMsg::ForwardProposeResult { .. } => None,
    }
}

/// Read a [`ProposeOutcome`] by its discriminant byte, then the number.
fn get_outcome(cur: &mut Cursor<'_>) -> Option<ProposeOutcome> {
    let (tag, number) = (cur.u8()?, cur.u64()?);
    match tag {
        OUTCOME_NOT_LEADER => Some(ProposeOutcome::NotLeader),
        OUTCOME_COMMITTED => Some(ProposeOutcome::Committed(number)),
        OUTCOME_TOO_EARLY => Some(ProposeOutcome::TooEarly(Duration::from_nanos(number))),
        OUTCOME_TOO_FEW => Some(ProposeOutcome::TooFew),
        _ => None,
    }
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;
