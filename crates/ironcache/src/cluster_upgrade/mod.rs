// SPDX-License-Identifier: MIT OR Apache-2.0
//! `ironcache upgrade --cluster`: gives every node of a cluster a new version, one after the other. Meanwhile
//! clients go on reading and writing.
//!
//! - [`inventory`]: how each node is reached, from a file.
//! - [`nodes`]: what the nodes say about the cluster, and how they are told to do something.
//! - [`plan`]: which step comes next.
//! - [`roll`]: does one step after the other.
//! - [`programs`]: how a node gets the new version.
//!
//! The command can be stopped at any time and run again. It goes on where it was, because the next step follows
//! only from how the cluster is.

use ironcache_repl::wire;

use crate::upgrade::resp::AskError;

pub mod inventory;
pub mod nodes;
pub mod plan;
pub mod programs;
pub mod roll;

/// Why an upgrade does not go on. The cluster is still working then.
#[derive(Debug, thiserror::Error)]
pub enum UpgradeError {
    /// A node does not answer, or refuses to say how the cluster is.
    #[error("the node {node} does not say how the cluster is: {why}")]
    Silent {
        /// Its id in the inventory.
        node: String,
        /// Its answer.
        why: AskError,
    },
    /// The inventory has the address of another node.
    #[error("{address} is not the node {node}, as the inventory says, but {found}")]
    WrongNode {
        /// The id in the inventory.
        node: String,
        /// The address in the inventory.
        address: String,
        /// The id of the node with this address.
        found: String,
    },
    /// A node cannot copy others or be copied.
    #[error(
        "the version {version} of the node {node} copies data in another way (protocol {}, not {}). So this \
         cluster has to be stopped as a whole, and started again with the new version. See docs/UPGRADE.md",
        .protocol.map_or_else(|| "unknown".to_owned(), |number| number.to_string()),
        wire::VERSION
    )]
    OtherProtocol {
        /// Its id.
        node: String,
        /// Its version.
        version: String,
        /// What it says about its protocol.
        protocol: Option<u16>,
    },
    /// The inventory is not complete, or has too much.
    #[error("the cluster has the nodes {cluster}, but the inventory has {inventory}")]
    OtherNodes {
        /// The ids of all nodes that the cluster has.
        cluster: String,
        /// The ids of those in the inventory.
        inventory: String,
    },
    /// Nobody could take the place of a primary.
    #[error(
        "the primary {0} has no replica that can take its place meanwhile. Give it one (CLUSTER REPLICATE), or run \
         `ironcache upgrade` on this node when the cluster can do without it for a moment"
    )]
    NoReplica(String),
    /// The cluster is not as it should be.
    #[error("this is not possible now: {0}")]
    NotNow(String),
    /// Nothing has got better for a long time.
    #[error("gave up after a long time. The last thing to do was: {0}")]
    TooLong(String),
    /// A node has not got the new version.
    #[error("the upgrade of the node {node} has failed: {why}")]
    NotUpgraded {
        /// Its id.
        node: String,
        /// What the program said that should have done it.
        why: String,
    },
    /// A node has got another version.
    #[error("after its upgrade the node {node} has the version {version}, and not {expected}")]
    OtherVersion {
        /// Its id.
        node: String,
        /// The version that it has now.
        version: String,
        /// The version that it should have.
        expected: String,
    },
    /// No replica has taken the place of a primary. Everything is as it was.
    #[error("the replica {replica} has not taken the place of its primary {primary}: {why}")]
    NotReplaced {
        /// The id of the replica.
        replica: String,
        /// The id of the primary.
        primary: String,
        /// What went wrong.
        why: String,
    },
    /// It is not known whether a replica has taken the place of a primary.
    #[error(
        "the replica {replica} was told to take the place of its primary {primary}, but {primary} does not say that \
         this has happened: {why}. Look at CLUSTER NODES on every node. If {primary} is cut off from the others, \
         stop it, because what clients still write there is lost"
    )]
    NotSure {
        /// The id of the replica.
        replica: String,
        /// The id of the primary.
        primary: String,
        /// The last answers.
        why: String,
    },
}
