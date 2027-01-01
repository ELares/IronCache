// SPDX-License-Identifier: MIT OR Apache-2.0
//! What two nodes need to know when one of them copies the other (docs/design/REPLICATION.md).
//!
//! A replica has a copy of everything that its primary has. Each of its shards gets its part from the shards of the
//! primary that have it, over connections of its own. Nothing of this goes through the Raft log or over the
//! cluster bus, so that a lot of data on its way can't hold up a vote.
//!
//! This crate has the parts that don't depend on a server:
//!
//! - [`pairing`]: which shards of the two nodes have keys in common, also if one has more shards than the other
//! - [`wire`]: what the two ends of a connection say to each other
//! - [`kvcodec`]: how a key and its value are written down, there and in the files of a snapshot
//! - [`part`]: what a few elements of a large collection are now, for somebody who has the others
//! - [`status`]: how far each copy is. That decides who may take the place of a primary, whether a replica may
//!   answer reads, and what `WAIT` and `INFO` say.
//!
//! The copying itself is in the binary (`replication`), next to the shards and their stores.

#![forbid(unsafe_code)]

pub mod kvcodec;
pub mod pairing;
pub mod part;
pub mod status;
pub mod wire;

pub use kvcodec::{RecordHead, RecordSource, decode_kvobj, encode_kvobj, record_len, write_entry};
