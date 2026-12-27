// SPDX-License-Identifier: MIT OR Apache-2.0
//! The bytes of an entry of the log. They are the same in a message to another node ([`codec`](crate::codec)) and on the
//! disk ([`storage`](crate::storage)).
//!
//! Everything is little-endian. A `u64` is 8 bytes; a [`NodeId`] is its inner `u64`; whatever has no fixed length
//! begins with its length, or with the number of its elements. Each kind of entry, change and command begins with a byte
//! of its own. A log may have been written by an older version, and a message by a newer one, so what there is stays as
//! it is, and something new gets a new byte.

use ironcache_raft::{
    Claim, ConfigCmd, EntryPayload, FoundingNode, LogEntry, Members, MembershipChange, NodeId,
};

// Payload discriminants (the `EntryPayload` variant tag).
const PAYLOAD_NOOP: u8 = 0;
const PAYLOAD_BYTES: u8 = 1;
const PAYLOAD_CONFIG: u8 = 2;
// HA-3d raft cluster-membership change: the next free payload discriminant.
const PAYLOAD_CONFIG_CHANGE: u8 = 3;
// Who the members are (ADR-0040).
const PAYLOAD_MEMBERS: u8 = 4;

// Membership-change discriminants (the `MembershipChange` variant tag, HA-3d).
const MEMBER_ADD_VOTER: u8 = 0;
const MEMBER_REMOVE_VOTER: u8 = 1;
const MEMBER_ADD_LEARNER: u8 = 2;
const MEMBER_PROMOTE_LEARNER: u8 = 3;
const MEMBER_REMOVE_LEARNER: u8 = 4;

// Config-command discriminants (the `ConfigCmd` variant tag).
const CFG_ADD_NODE: u8 = 0;
const CFG_REMOVE_NODE: u8 = 1;
const CFG_SET_SLOT_OWNER: u8 = 2;
const CFG_ASSIGN_SLOTS: u8 = 3;
const CFG_SET_CONFIG_EPOCH: u8 = 4;
const CFG_ASSIGN_REPLICA: u8 = 5;
const CFG_PROMOTE_REPLICA: u8 = 6;
// HA-6 online slot migration: new discriminants continue from 7 (the next free value).
const CFG_SET_SLOT_MIGRATING: u8 = 7;
const CFG_SET_SLOT_IMPORTING: u8 = 8;
const CFG_SET_SLOT_STABLE: u8 = 9;
// UNASSIGN slots (CLUSTER DELSLOTS / DELSLOTSRANGE / FLUSHSLOTS): the next free discriminant.
const CFG_UNASSIGN_SLOTS: u8 = 10;
// Replicas of whole nodes (ADR-0036).
const CFG_SET_PRIMARY: u8 = 11;
const CFG_FAIL_OVER: u8 = 12;
// The beginning of a new cluster.
const CFG_FORM: u8 = 13;
// What a primary serves.
const CFG_SERVES: u8 = 14;

/// Append a [`LogEntry`]: its term, index, then its payload.
pub(crate) fn put_entry(out: &mut Vec<u8>, entry: &LogEntry) {
    put_u64(out, entry.term);
    put_u64(out, entry.index);
    put_payload(out, &entry.payload);
}

/// Append an [`EntryPayload`] led by its discriminant byte.
pub(crate) fn put_payload(out: &mut Vec<u8>, payload: &EntryPayload) {
    match payload {
        EntryPayload::Noop => out.push(PAYLOAD_NOOP),
        EntryPayload::Bytes(bytes) => {
            out.push(PAYLOAD_BYTES);
            put_blob(out, bytes);
        }
        EntryPayload::Config(cmd) => {
            out.push(PAYLOAD_CONFIG);
            put_config(out, cmd);
        }
        EntryPayload::ConfigChange(change) => {
            out.push(PAYLOAD_CONFIG_CHANGE);
            put_membership(out, *change);
        }
        EntryPayload::Members(members) => {
            out.push(PAYLOAD_MEMBERS);
            put_u64(out, members.cluster);
            put_voters_and_learners(out, members);
        }
    }
}

/// Append a [`MembershipChange`] led by its discriminant byte, then the one NodeId it
/// names (HA-3d). Every variant carries exactly one node.
fn put_membership(out: &mut Vec<u8>, change: MembershipChange) {
    match change {
        MembershipChange::AddVoter(node) => {
            out.push(MEMBER_ADD_VOTER);
            put_node(out, node);
        }
        MembershipChange::RemoveVoter(node) => {
            out.push(MEMBER_REMOVE_VOTER);
            put_node(out, node);
        }
        MembershipChange::AddLearner(node) => {
            out.push(MEMBER_ADD_LEARNER);
            put_node(out, node);
        }
        MembershipChange::PromoteLearner(node) => {
            out.push(MEMBER_PROMOTE_LEARNER);
            put_node(out, node);
        }
        MembershipChange::RemoveLearner(node) => {
            out.push(MEMBER_REMOVE_LEARNER);
            put_node(out, node);
        }
    }
}

/// The voters, then the learners. Each time how many there are, then their ids in ascending order.
fn put_voters_and_learners(out: &mut Vec<u8>, members: &Members) {
    for nodes in [&members.voters, &members.learners] {
        put_u64(out, nodes.len() as u64);
        for &node in nodes {
            put_node(out, node);
        }
    }
}

/// The members as of a snapshot, at the end of a message or a file. The number of the cluster comes last, and only if there
/// is one: older versions know neither of it.
pub(crate) fn put_members_at_end(out: &mut Vec<u8>, members: &Members) {
    put_voters_and_learners(out, members);
    if members.cluster != 0 {
        put_u64(out, members.cluster);
    }
}

/// The nodes of a new cluster: how many there are, then each with its id, its address and its ranges of slots.
fn put_founding_nodes(out: &mut Vec<u8>, nodes: &[FoundingNode]) {
    put_u64(out, nodes.len() as u64);
    for node in nodes {
        put_str(out, &node.id);
        put_str(out, &node.host);
        put_u16(out, node.port);
        put_u64(out, node.slots.len() as u64);
        for &[first, last] in &node.slots {
            put_u16(out, first);
            put_u16(out, last);
        }
    }
}

/// Append a [`ConfigCmd`] led by its discriminant byte.
fn put_config(out: &mut Vec<u8>, cmd: &ConfigCmd) {
    match cmd {
        ConfigCmd::Form { nodes } => {
            out.push(CFG_FORM);
            put_founding_nodes(out, nodes);
        }
        ConfigCmd::AddNode { id, host, port } => {
            out.push(CFG_ADD_NODE);
            put_str(out, id);
            put_str(out, host);
            put_u16(out, *port);
        }
        ConfigCmd::RemoveNode { id } => {
            out.push(CFG_REMOVE_NODE);
            put_str(out, id);
        }
        ConfigCmd::SetSlotOwner { slot, node } => {
            out.push(CFG_SET_SLOT_OWNER);
            put_u16(out, *slot);
            put_str(out, node);
        }
        ConfigCmd::AssignSlots { node, slots } => {
            out.push(CFG_ASSIGN_SLOTS);
            put_str(out, node);
            put_u64(out, slots.len() as u64);
            for slot in slots {
                put_u16(out, *slot);
            }
        }
        ConfigCmd::UnassignSlots { slots } => {
            // The inverse of AssignSlots; a length-prefixed slot list with NO node string (every
            // node clears the same slots). A distinct discriminant keeps it unambiguous on the wire.
            out.push(CFG_UNASSIGN_SLOTS);
            put_u64(out, slots.len() as u64);
            for slot in slots {
                put_u16(out, *slot);
            }
        }
        ConfigCmd::SetConfigEpoch(epoch) => {
            out.push(CFG_SET_CONFIG_EPOCH);
            put_u64(out, *epoch);
        }
        ConfigCmd::SetPrimary { node, primary } => {
            out.push(CFG_SET_PRIMARY);
            put_str(out, node);
            put_str(out, primary);
        }
        ConfigCmd::FailOver {
            from,
            to,
            run,
            on_its_own,
        } => {
            out.push(CFG_FAIL_OVER);
            put_str(out, from);
            put_str(out, to);
            out.push(u8::from(run.is_some()));
            put_u64(out, run.unwrap_or(0));
            // 0: somebody has asked for it.
            let claim = on_its_own.map_or(0, |claim| 1 + u8::from(claim.others_first));
            out.push(claim);
        }
        ConfigCmd::Serves {
            node,
            run,
            patience,
        } => {
            out.push(CFG_SERVES);
            put_str(out, node);
            put_u64(out, *run);
            put_u64(out, *patience);
        }
        ConfigCmd::AssignReplica { node, slots } => {
            // Same shape as AssignSlots (node string + length-prefixed slot list); a distinct
            // discriminant keeps the two unambiguous on the wire.
            out.push(CFG_ASSIGN_REPLICA);
            put_str(out, node);
            put_u64(out, slots.len() as u64);
            for slot in slots {
                put_u16(out, *slot);
            }
        }
        ConfigCmd::PromoteReplica { slots, new_primary } => {
            // Encoded length-prefixed-slots-then-node (the slots lead here, vs the
            // node-then-slots shape of AssignSlots/AssignReplica, matching the variant's field
            // order); a distinct discriminant keeps it unambiguous on the wire + in the log.
            out.push(CFG_PROMOTE_REPLICA);
            put_u64(out, slots.len() as u64);
            for slot in slots {
                put_u16(out, *slot);
            }
            put_str(out, new_primary);
        }
        ConfigCmd::SetSlotMigrating { slot, dest } => {
            // HA-6: a single slot + the dest node id (slot-then-node, matching the variant's field
            // order); a distinct discriminant keeps it unambiguous on the wire + in the log.
            out.push(CFG_SET_SLOT_MIGRATING);
            put_u16(out, *slot);
            put_str(out, dest);
        }
        ConfigCmd::SetSlotImporting { slot, src, dest } => {
            // HA-6: a single slot + the src node id + the dest node id (slot-then-src-then-dest,
            // matching the variant's field order). The discriminant is UNCHANGED; the `dest` field
            // is appended, so the decoder reads src then dest in the same order.
            out.push(CFG_SET_SLOT_IMPORTING);
            put_u16(out, *slot);
            put_str(out, src);
            put_str(out, dest);
        }
        ConfigCmd::SetSlotStable { slot } => {
            // HA-6: just the slot (clears its migration state).
            out.push(CFG_SET_SLOT_STABLE);
            put_u16(out, *slot);
        }
    }
}

pub(crate) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}

pub(crate) fn put_node(out: &mut Vec<u8>, id: NodeId) {
    put_u64(out, id.0);
}

/// A length-prefixed byte blob: a `u64` length then the bytes.
pub(crate) fn put_blob(out: &mut Vec<u8>, bytes: &[u8]) {
    put_u64(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

/// A length-prefixed UTF-8 string (encoded as a byte blob of its UTF-8 bytes).
pub(crate) fn put_str(out: &mut Vec<u8>, s: &str) {
    put_blob(out, s.as_bytes());
}

/// A forward-only cursor over the encoded bytes. Every read is bounds-checked and
/// returns `None` on a short buffer, so a truncated or corrupt frame can never
/// over-read; the whole decode bubbles the `None` up to the caller. A message is dropped then
/// (Raft re-sends on the next heartbeat), and a log on the disk is damaged.
pub(crate) struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Cursor { buf, pos: 0 }
    }

    pub(crate) fn u8(&mut self) -> Option<u8> {
        let b = *self.buf.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    pub(crate) fn u16(&mut self) -> Option<u16> {
        let end = self.pos.checked_add(2)?;
        let slice = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(u16::from_le_bytes([slice[0], slice[1]]))
    }

    pub(crate) fn u64(&mut self) -> Option<u64> {
        let end = self.pos.checked_add(8)?;
        let slice = self.buf.get(self.pos..end)?;
        self.pos = end;
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(slice);
        Some(u64::from_le_bytes(bytes))
    }

    pub(crate) fn node(&mut self) -> Option<NodeId> {
        Some(NodeId(self.u64()?))
    }

    pub(crate) fn bool(&mut self) -> Option<bool> {
        // Any non-zero byte decodes as true; the encoder only ever writes 0/1.
        Some(self.u8()? != 0)
    }

    /// A length-prefixed byte blob: read the `u64` length, then exactly that many
    /// bytes (bounds-checked).
    pub(crate) fn blob(&mut self) -> Option<Vec<u8>> {
        let len = usize::try_from(self.u64()?).ok()?;
        let end = self.pos.checked_add(len)?;
        let slice = self.buf.get(self.pos..end)?;
        self.pos = end;
        Some(slice.to_vec())
    }

    /// A length-prefixed UTF-8 string; rejects invalid UTF-8 (returns `None`).
    pub(crate) fn string(&mut self) -> Option<String> {
        String::from_utf8(self.blob()?).ok()
    }

    /// Whether the cursor has consumed the whole buffer (a well-formed frame has no
    /// trailing bytes; trailing garbage is rejected so a corrupt tail is not
    /// silently ignored).
    pub(crate) fn at_end(&self) -> bool {
        self.pos == self.buf.len()
    }
}

/// Read a [`LogEntry`] (term, index, payload).
pub(crate) fn get_entry(cur: &mut Cursor<'_>) -> Option<LogEntry> {
    let term = cur.u64()?;
    let index = cur.u64()?;
    let payload = get_payload(cur)?;
    Some(LogEntry {
        term,
        index,
        payload,
    })
}

/// Read an [`EntryPayload`] by its discriminant byte.
pub(crate) fn get_payload(cur: &mut Cursor<'_>) -> Option<EntryPayload> {
    match cur.u8()? {
        PAYLOAD_NOOP => Some(EntryPayload::Noop),
        PAYLOAD_BYTES => Some(EntryPayload::Bytes(cur.blob()?)),
        PAYLOAD_CONFIG => Some(EntryPayload::Config(get_config(cur)?)),
        PAYLOAD_CONFIG_CHANGE => Some(EntryPayload::ConfigChange(get_membership(cur)?)),
        PAYLOAD_MEMBERS => {
            let cluster = cur.u64()?;
            let members = get_voters_and_learners(cur)?;
            Some(EntryPayload::Members(Members { cluster, ..members }))
        }
        _ => None,
    }
}

/// Read a [`MembershipChange`] by its discriminant byte, then the one NodeId (HA-3d).
fn get_membership(cur: &mut Cursor<'_>) -> Option<MembershipChange> {
    match cur.u8()? {
        MEMBER_ADD_VOTER => Some(MembershipChange::AddVoter(cur.node()?)),
        MEMBER_REMOVE_VOTER => Some(MembershipChange::RemoveVoter(cur.node()?)),
        MEMBER_ADD_LEARNER => Some(MembershipChange::AddLearner(cur.node()?)),
        MEMBER_PROMOTE_LEARNER => Some(MembershipChange::PromoteLearner(cur.node()?)),
        MEMBER_REMOVE_LEARNER => Some(MembershipChange::RemoveLearner(cur.node()?)),
        _ => None,
    }
}

/// Read what [`put_voters_and_learners`] has written.
fn get_voters_and_learners(cur: &mut Cursor<'_>) -> Option<Members> {
    let mut nodes = || (0..cur.u64()?).map(|_| cur.node()).collect::<Option<_>>();
    Some(Members {
        cluster: 0,
        voters: nodes()?,
        learners: nodes()?,
    })
}

/// Read what [`put_members_at_end`] has written.
pub(crate) fn get_members_at_end(cur: &mut Cursor<'_>) -> Option<Members> {
    let mut members = get_voters_and_learners(cur)?;
    if !cur.at_end() {
        members.cluster = cur.u64()?;
    }
    Some(members)
}

/// Read what [`put_founding_nodes`] has written.
fn get_founding_nodes(cur: &mut Cursor<'_>) -> Option<Vec<FoundingNode>> {
    let mut nodes = Vec::new();
    for _ in 0..cur.u64()? {
        let (id, host, port) = (cur.string()?, cur.string()?, cur.u16()?);
        let mut slots = Vec::new();
        for _ in 0..cur.u64()? {
            slots.push([cur.u16()?, cur.u16()?]);
        }
        nodes.push(FoundingNode {
            id,
            host,
            port,
            slots,
        });
    }
    Some(nodes)
}

/// Read a [`ConfigCmd`] by its discriminant byte.
fn get_config(cur: &mut Cursor<'_>) -> Option<ConfigCmd> {
    match cur.u8()? {
        CFG_FORM => Some(ConfigCmd::Form {
            nodes: get_founding_nodes(cur)?,
        }),
        CFG_ADD_NODE => Some(ConfigCmd::AddNode {
            id: cur.string()?,
            host: cur.string()?,
            port: cur.u16()?,
        }),
        CFG_REMOVE_NODE => Some(ConfigCmd::RemoveNode { id: cur.string()? }),
        CFG_SET_SLOT_OWNER => Some(ConfigCmd::SetSlotOwner {
            slot: cur.u16()?,
            node: cur.string()?,
        }),
        CFG_ASSIGN_SLOTS => {
            let node = cur.string()?;
            let count = usize::try_from(cur.u64()?).ok()?;
            let mut slots = Vec::with_capacity(count.min(16384));
            for _ in 0..count {
                slots.push(cur.u16()?);
            }
            Some(ConfigCmd::AssignSlots { node, slots })
        }
        CFG_SET_CONFIG_EPOCH => Some(ConfigCmd::SetConfigEpoch(cur.u64()?)),
        CFG_UNASSIGN_SLOTS => {
            let count = usize::try_from(cur.u64()?).ok()?;
            let mut slots = Vec::with_capacity(count.min(16384));
            for _ in 0..count {
                slots.push(cur.u16()?);
            }
            Some(ConfigCmd::UnassignSlots { slots })
        }
        CFG_SET_PRIMARY => Some(ConfigCmd::SetPrimary {
            node: cur.string()?,
            primary: cur.string()?,
        }),
        CFG_FAIL_OVER => Some(ConfigCmd::FailOver {
            from: cur.string()?,
            to: cur.string()?,
            run: {
                let is_known = cur.bool()?;
                Some(cur.u64()?).filter(|_| is_known)
            },
            on_its_own: match cur.u8()? {
                0 => None,
                claim @ (1 | 2) => Some(Claim {
                    others_first: claim == 2,
                }),
                _ => return None,
            },
        }),
        CFG_SERVES => Some(ConfigCmd::Serves {
            node: cur.string()?,
            run: cur.u64()?,
            patience: cur.u64()?,
        }),
        CFG_ASSIGN_REPLICA => {
            let node = cur.string()?;
            let count = usize::try_from(cur.u64()?).ok()?;
            let mut slots = Vec::with_capacity(count.min(16384));
            for _ in 0..count {
                slots.push(cur.u16()?);
            }
            Some(ConfigCmd::AssignReplica { node, slots })
        }
        CFG_PROMOTE_REPLICA => {
            let count = usize::try_from(cur.u64()?).ok()?;
            let mut slots = Vec::with_capacity(count.min(16384));
            for _ in 0..count {
                slots.push(cur.u16()?);
            }
            let new_primary = cur.string()?;
            Some(ConfigCmd::PromoteReplica { slots, new_primary })
        }
        CFG_SET_SLOT_MIGRATING => Some(ConfigCmd::SetSlotMigrating {
            slot: cur.u16()?,
            dest: cur.string()?,
        }),
        CFG_SET_SLOT_IMPORTING => Some(ConfigCmd::SetSlotImporting {
            // Read in WIRE order: slot, then src, then the appended dest. The struct-literal field
            // order here matches the encode order so the cursor reads sequentially correct.
            slot: cur.u16()?,
            src: cur.string()?,
            dest: cur.string()?,
        }),
        CFG_SET_SLOT_STABLE => Some(ConfigCmd::SetSlotStable { slot: cur.u16()? }),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::storage::crc32;

    /// A log-entry vector exercising every [`EntryPayload`] shape, including every
    /// [`ConfigCmd`] variant inside a `Config` payload.
    // A flat builder enumerating one entry per payload/ConfigCmd shape; it is intentionally long
    // (it names the whole taxonomy in one place) and grows by one block per new variant.
    #[allow(clippy::too_many_lines)]
    pub(crate) fn every_kind_of_entry() -> Vec<LogEntry> {
        let founding_node = |digit: &str, port, slots: &[[u16; 2]]| FoundingNode {
            id: digit.repeat(40),
            host: format!("node-{digit}.example"),
            port,
            slots: slots.to_vec(),
        };
        vec![
            LogEntry {
                term: 5,
                index: 5,
                payload: EntryPayload::Noop,
            },
            LogEntry {
                term: 5,
                index: 6,
                payload: EntryPayload::Bytes(b"opaque-client-command".to_vec()),
            },
            LogEntry {
                term: 5,
                index: 7,
                payload: EntryPayload::Config(ConfigCmd::AddNode {
                    id: "1111111111111111111111111111111111111111".to_owned(),
                    host: "10.0.0.7".to_owned(),
                    port: 6379,
                }),
            },
            LogEntry {
                term: 6,
                index: 8,
                payload: EntryPayload::Config(ConfigCmd::RemoveNode {
                    id: "2222222222222222222222222222222222222222".to_owned(),
                }),
            },
            LogEntry {
                term: 6,
                index: 9,
                payload: EntryPayload::Config(ConfigCmd::SetSlotOwner {
                    slot: 16_383,
                    node: "3333333333333333333333333333333333333333".to_owned(),
                }),
            },
            LogEntry {
                term: 7,
                index: 10,
                payload: EntryPayload::Config(ConfigCmd::AssignSlots {
                    node: "4444444444444444444444444444444444444444".to_owned(),
                    slots: vec![0, 1, 2, 100, 8191, 8192, 16_383],
                }),
            },
            LogEntry {
                term: 7,
                index: 11,
                payload: EntryPayload::Config(ConfigCmd::AssignSlots {
                    // An empty slot list is a valid (if degenerate) batch.
                    node: "5555555555555555555555555555555555555555".to_owned(),
                    slots: vec![],
                }),
            },
            LogEntry {
                term: 8,
                index: 12,
                payload: EntryPayload::Config(ConfigCmd::SetConfigEpoch(u64::MAX)),
            },
            LogEntry {
                term: 8,
                index: 13,
                payload: EntryPayload::Config(ConfigCmd::AssignReplica {
                    node: "6666666666666666666666666666666666666666".to_owned(),
                    slots: vec![0, 1, 2, 100, 8191, 8192, 16_383],
                }),
            },
            LogEntry {
                term: 8,
                index: 14,
                payload: EntryPayload::Config(ConfigCmd::AssignReplica {
                    // An empty replica slot list is a valid (if degenerate) batch.
                    node: "7777777777777777777777777777777777777777".to_owned(),
                    slots: vec![],
                }),
            },
            LogEntry {
                term: 9,
                index: 15,
                payload: EntryPayload::Config(ConfigCmd::PromoteReplica {
                    // The slots-then-node wire shape must round-trip byte-for-byte.
                    slots: vec![0, 1, 2, 100, 8191, 8192, 16_383],
                    new_primary: "8888888888888888888888888888888888888888".to_owned(),
                }),
            },
            LogEntry {
                term: 9,
                index: 16,
                payload: EntryPayload::Config(ConfigCmd::PromoteReplica {
                    // An empty promotion slot list is a valid (if degenerate) batch.
                    slots: vec![],
                    new_primary: "9999999999999999999999999999999999999999".to_owned(),
                }),
            },
            LogEntry {
                term: 10,
                index: 17,
                payload: EntryPayload::Config(ConfigCmd::SetSlotMigrating {
                    // HA-6: slot-then-node wire shape must round-trip byte-for-byte (incl. the
                    // boundary slot 16383).
                    slot: 16_383,
                    dest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
                }),
            },
            LogEntry {
                term: 10,
                index: 18,
                payload: EntryPayload::Config(ConfigCmd::SetSlotImporting {
                    // HA-6: slot-then-src-then-dest wire shape must round-trip byte-for-byte; the
                    // distinct src/dest ids prove both string fields decode in order.
                    slot: 0,
                    src: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_owned(),
                    dest: "cccccccccccccccccccccccccccccccccccccccc".to_owned(),
                }),
            },
            LogEntry {
                term: 10,
                index: 19,
                payload: EntryPayload::Config(ConfigCmd::SetSlotStable { slot: 8192 }),
            },
            LogEntry {
                term: 10,
                index: 20,
                payload: EntryPayload::Config(ConfigCmd::UnassignSlots {
                    // The inverse of AssignSlots: a length-prefixed slot list with NO node string
                    // must round-trip byte-for-byte (incl. the boundary slot 16383).
                    slots: vec![0, 1, 2, 100, 8191, 8192, 16_383],
                }),
            },
            LogEntry {
                term: 10,
                index: 21,
                payload: EntryPayload::Config(ConfigCmd::UnassignSlots {
                    // An empty UN-assign slot list is a valid (if degenerate) batch.
                    slots: vec![],
                }),
            },
            // Two ids each: different ones, so that a mix-up would show.
            LogEntry {
                term: 10,
                index: 22,
                payload: EntryPayload::Config(ConfigCmd::SetPrimary {
                    node: "dddddddddddddddddddddddddddddddddddddddd".to_owned(),
                    primary: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned(),
                }),
            },
            LogEntry {
                term: 10,
                index: 23,
                payload: EntryPayload::Config(ConfigCmd::FailOver {
                    from: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned(),
                    to: "dddddddddddddddddddddddddddddddddddddddd".to_owned(),
                    run: Some(u64::MAX - 7),
                    on_its_own: None,
                }),
            },
            LogEntry {
                term: 10,
                index: 24,
                payload: EntryPayload::Config(ConfigCmd::Serves {
                    node: "dddddddddddddddddddddddddddddddddddddddd".to_owned(),
                    run: 1 << 40,
                    patience: u64::MAX - 1,
                }),
            },
            LogEntry {
                term: 10,
                index: 25,
                payload: EntryPayload::Config(ConfigCmd::Form {
                    // Nodes with several ranges of slots, with one and with none.
                    nodes: vec![
                        founding_node("a", 6379, &[[0, 100], [102, 16_383]]),
                        founding_node("b", 6380, &[]),
                        founding_node("c", 65_535, &[[101, 101]]),
                    ],
                }),
            },
            LogEntry {
                term: 10,
                index: 26,
                payload: EntryPayload::Config(ConfigCmd::Form { nodes: vec![] }),
            },
            // HA-3d: a LogEntry of every MembershipChange shape inside a ConfigChange
            // payload, exercising the new wire discriminant + the one-NodeId tail.
            LogEntry {
                term: 11,
                index: 27,
                payload: EntryPayload::ConfigChange(MembershipChange::AddVoter(NodeId(5))),
            },
            LogEntry {
                term: 11,
                index: 28,
                payload: EntryPayload::ConfigChange(MembershipChange::RemoveVoter(NodeId(3))),
            },
            LogEntry {
                term: 12,
                index: 29,
                payload: EntryPayload::ConfigChange(MembershipChange::AddLearner(NodeId(8))),
            },
            LogEntry {
                term: 12,
                index: 30,
                payload: EntryPayload::ConfigChange(MembershipChange::PromoteLearner(NodeId(8))),
            },
            LogEntry {
                term: 12,
                index: 31,
                payload: EntryPayload::ConfigChange(MembershipChange::RemoveLearner(NodeId(8))),
            },
            LogEntry {
                term: 12,
                index: 32,
                payload: EntryPayload::Members(Members {
                    cluster: u64::MAX - 3,
                    voters: [NodeId(1), NodeId(u64::MAX)].into(),
                    learners: [NodeId(7)].into(),
                }),
            },
            LogEntry {
                term: 12,
                index: 33,
                payload: EntryPayload::Config(ConfigCmd::FailOver {
                    from: "a".repeat(40),
                    to: "b".repeat(40),
                    run: None,
                    on_its_own: Some(Claim { others_first: true }),
                }),
            },
        ]
    }

    /// Older versions refuse a snapshot with more in it than they know.
    #[test]
    fn the_number_of_a_cluster_comes_last_and_only_if_there_is_one() {
        let mut members = Members::of([NodeId(1), NodeId(2)].into());
        let mut expected = Vec::new();
        for number in [2, 1, 2, 0] {
            put_u64(&mut expected, number);
        }
        for cluster in [0, 9] {
            members.cluster = cluster;
            if cluster != 0 {
                put_u64(&mut expected, cluster);
            }
            let mut bytes = Vec::new();
            put_members_at_end(&mut bytes, &members);
            assert_eq!(bytes, expected);
            let mut cur = Cursor::new(&bytes);
            assert_eq!(get_members_at_end(&mut cur).as_ref(), Some(&members));
            assert!(cur.at_end());
        }
    }

    /// A node has to be able to read what an older version has written to its disk. The checksum is that of the bytes
    /// which all versions have written so far. If this fails, then the format has changed. For something new there is a new
    /// kind of entry, at the end.
    #[test]
    fn the_bytes_of_the_entries_stay_the_same() {
        let mut bytes = Vec::new();
        for entry in every_kind_of_entry() {
            // What was there before this kind of entry is as it was.
            if matches!(entry.payload, EntryPayload::Members(_)) {
                assert_eq!((bytes.len(), crc32(&bytes)), (1817, 0x2efa_d382));
            }
            let from = bytes.len();
            put_entry(&mut bytes, &entry);
            let mut cur = Cursor::new(&bytes[from..]);
            assert_eq!(get_entry(&mut cur), Some(entry));
            assert!(cur.at_end());
        }
        assert_eq!((bytes.len(), crc32(&bytes)), (2006, 0x2e66_bcab));
    }
}
