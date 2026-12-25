// SPDX-License-Identifier: MIT OR Apache-2.0
//! The file with all nodes of a cluster, and how each of them is reached.
//!
//! ```toml
//! [[node]]
//! id             = "0123456789abcdef0123456789abcdef01234567" # as in CLUSTER NODES
//! resp_addr      = "10.0.0.1:6379"                            # where it serves clients
//! auth           = "a password"                               # of the default user, if there is one
//! ssh_target     = "deploy@node-a.example"                    # for ssh, or for a command of your own
//! upgrade_source = "--to v1.2.3"                              # what `ironcache upgrade` gets on this node
//! ```
//!
//! The nodes that have no data belong in here as well. What each node does is not written down: the cluster is asked.

use std::io;
use std::path::Path;

use serde::Deserialize;

/// How a node is reached. (This cannot be printed, because it may have a password.)
#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    /// What the cluster calls it.
    pub id: String,
    /// The host and the port where it serves clients.
    pub resp_addr: String,
    /// The password of the default user.
    #[serde(default)]
    pub auth: Option<String>,
    /// Where to log in for the upgrade.
    pub ssh_target: String,
    /// The arguments for `ironcache upgrade` on this node.
    pub upgrade_source: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Inventory {
    /// The nodes to ask how the cluster is. All of them are asked now.
    #[serde(default, rename = "seeds")]
    _seeds: Vec<String>,
    #[serde(default, rename = "node")]
    nodes: Vec<Target>,
}

/// What is wrong with an inventory.
#[derive(Debug, thiserror::Error)]
pub enum InventoryError {
    /// The file cannot be read.
    #[error(transparent)]
    Unreadable(#[from] io::Error),
    /// It is no TOML, or something is missing or not known. (The line itself is not shown: it may have a password.)
    #[error("line {line}: {why}")]
    Malformed {
        /// The number of the line, from 1 on.
        line: usize,
        /// What is wrong there.
        why: String,
    },
    /// There is no `[[node]]`.
    #[error("there is no [[node]]")]
    NoNodes,
    /// Two nodes have the same id.
    #[error("there are two nodes with the id {0:?}")]
    SameId(String),
    /// Something is empty.
    #[error("the {field} of the node {id:?} is empty")]
    Empty {
        /// The id of the node.
        id: String,
        /// What is empty.
        field: &'static str,
    },
    /// This is no address.
    #[error("the resp_addr of the node {id:?} is {address:?}, and not a host and a port")]
    NoAddress {
        /// The id of the node.
        id: String,
        /// What there is.
        address: String,
    },
}

/// The nodes in the file `path`.
///
/// # Errors
/// If the file cannot be read, or something is wrong with it.
pub fn load(path: &Path) -> Result<Vec<Target>, InventoryError> {
    parse(&std::fs::read_to_string(path)?)
}

fn parse(text: &str) -> Result<Vec<Target>, InventoryError> {
    let inventory: Inventory = toml::from_str(text).map_err(|error| {
        let start = error.span().map_or(0, |span| span.start);
        let before = text.bytes().take(start).filter(|byte| *byte == b'\n');
        InventoryError::Malformed {
            line: before.count() + 1,
            why: error.message().to_owned(),
        }
    })?;
    let mut nodes = inventory.nodes;
    if nodes.is_empty() {
        return Err(InventoryError::NoNodes);
    }
    for node in &mut nodes {
        let id = node.id.trim().to_owned();
        node.auth.take_if(|password| password.is_empty());
        for (field, text) in [
            ("id", &mut node.id),
            ("resp_addr", &mut node.resp_addr),
            ("ssh_target", &mut node.ssh_target),
            ("upgrade_source", &mut node.upgrade_source),
        ] {
            *text = text.trim().to_owned();
            if text.is_empty() {
                return Err(InventoryError::Empty { id, field });
            }
        }
        if !is_address(&node.resp_addr) {
            let address = node.resp_addr.clone();
            return Err(InventoryError::NoAddress { id, address });
        }
    }
    nodes.sort_unstable_by(|one, other| one.id.cmp(&other.id));
    match nodes.windows(2).find(|pair| pair[0].id == pair[1].id) {
        Some(pair) => Err(InventoryError::SameId(pair[0].id.clone())),
        None => Ok(nodes),
    }
}

/// Whether this is a host and a port.
fn is_address(address: &str) -> bool {
    let port = |port: &str| port.parse::<u16>().is_ok_and(|port| port > 0);
    let parts = address.rsplit_once(':');
    parts.is_some_and(|(host, rest)| !host.is_empty() && port(rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NODE_B: &str = r#"
        [[node]]
        id             = "b"
        resp_addr      = "10.0.0.2:6379"
        auth           = "secret"
        ssh_target     = "deploy@b.example"
        upgrade_source = "--to v1.2.3"
    "#;

    const NODE_A: &str = r#"
        [[node]]
        id             = " a "
        resp_addr      = "[::1]:6379"
        auth           = ""
        ssh_target     = "a.example"
        upgrade_source = "--to v1.2.3 --unit cache"
    "#;

    #[test]
    fn the_nodes_come_in_the_order_of_their_ids() {
        for seeds in ["", "seeds = [\"b\"]\n"] {
            let nodes = parse(&format!("{seeds}{NODE_B}{NODE_A}")).unwrap();
            let nodes = nodes.iter().map(|node| {
                let auth = node.auth.as_deref().unwrap_or("-");
                let (id, address) = (&node.id, &node.resp_addr);
                format!(
                    "{id} {address} {auth} {} {}",
                    node.ssh_target, node.upgrade_source
                )
            });
            assert_eq!(
                nodes.collect::<Vec<_>>(),
                [
                    "a [::1]:6379 - a.example --to v1.2.3 --unit cache",
                    "b 10.0.0.2:6379 secret deploy@b.example --to v1.2.3",
                ]
            );
        }
    }

    #[test]
    fn a_mistake_is_found_before_anything_is_done() {
        let error = |text: &str| parse(text).err().unwrap().to_string();
        let without = |what: &str, instead: &str| error(&NODE_B.replace(what, instead));
        assert_eq!(error("seeds = [\"b\"]"), "there is no [[node]]");
        let twice = NODE_B.repeat(2);
        assert_eq!(error(&twice), "there are two nodes with the id \"b\"");
        assert_eq!(
            without("deploy@b.example", " "),
            "the ssh_target of the node \"b\" is empty"
        );
        for address in [
            "10.0.0.2",
            "10.0.0.2:",
            "10.0.0.2:0",
            "10.0.0.2:99999",
            ":6379",
        ] {
            assert_eq!(
                without("10.0.0.2:6379", address),
                format!(
                    "the resp_addr of the node \"b\" is {address:?}, and not a host and a port"
                )
            );
        }
        // A setting that is not known, and a password without its second quotation mark.
        let unknown = without("auth", "atuh");
        assert!(unknown.starts_with("line 5: "), "{unknown}");
        assert!(unknown.contains("atuh"), "{unknown}");
        let open = without("\"secret\"", "\"secret");
        assert!(open.starts_with("line 5: "), "{open}");
        assert!(!open.contains("secret"), "{open}");

        let missing = load(Path::new("/no/such/file")).err().unwrap();
        assert!(matches!(missing, InventoryError::Unreadable(_)));
    }
}
