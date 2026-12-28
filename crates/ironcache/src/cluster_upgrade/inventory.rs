// SPDX-License-Identifier: MIT OR Apache-2.0
//! The file with all nodes of a cluster, and how each of them is reached.
//!
//! ```toml
//! [[node]]
//! id             = "0123456789abcdef0123456789abcdef01234567" # as in CLUSTER NODES
//! resp_addr      = "10.0.0.1:6379"                            # where it serves clients
//! user           = "operator"                                 # if that is not the default user
//! auth           = "a password"                               # of this user, if there is one
//! tls_ca         = "/etc/ironcache/ca.pem"                    # if clients need TLS: who has signed its certificate
//! tls_name       = "node-a.example"                           # and the name in it, if that is not the host above
//! ssh_target     = "deploy@node-a.example"                    # for ssh, or for a command of your own
//! upgrade_source = "--to v1.2.3"                              # what `ironcache upgrade` gets on this node
//! ```
//!
//! The nodes that have no data belong in here as well. What each node does is not written down: the cluster is asked.

use std::io;
use std::path::{Path, PathBuf};

use ironcache_runtime::TlsConfigError;
use serde::Deserialize;

use crate::client::{Server, tls_for};

/// How a node is reached.
#[derive(Debug, Clone)]
pub struct Target {
    /// What the cluster calls it.
    pub id: String,
    /// Where it serves clients.
    pub server: Server,
    /// Where to log in for the upgrade.
    pub ssh_target: String,
    /// The arguments for `ironcache upgrade` on this node.
    pub upgrade_source: String,
}

/// A `[[node]]`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Node {
    id: String,
    resp_addr: String,
    #[serde(default)]
    user: Option<String>,
    #[serde(default)]
    auth: Option<String>,
    #[serde(default)]
    tls_ca: Option<PathBuf>,
    #[serde(default)]
    tls_name: Option<String>,
    /// Use TLS, but take any certificate. This only matters without `tls_ca`.
    #[serde(default)]
    tls_insecure_skip_verify: bool,
    ssh_target: String,
    upgrade_source: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Inventory {
    /// The nodes to ask how the cluster is. All of them are asked now.
    #[serde(default, rename = "seeds")]
    _seeds: Vec<String>,
    #[serde(default, rename = "node")]
    nodes: Vec<Node>,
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
    /// Without the file this node would be asked without TLS, and get the password in plain text.
    #[error("the node {0:?} has a tls_name, but no tls_ca")]
    NoCa(String),
    /// The certificate of a node cannot be checked.
    #[error("TLS of the node {id:?}: {why}")]
    Tls {
        /// The id of the node.
        id: String,
        /// What is wrong.
        why: TlsConfigError,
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
    if inventory.nodes.is_empty() {
        return Err(InventoryError::NoNodes);
    }
    let nodes = inventory.nodes.into_iter().map(target);
    let mut nodes = nodes.collect::<Result<Vec<_>, _>>()?;
    nodes.sort_unstable_by(|one, other| one.id.cmp(&other.id));
    match nodes.windows(2).find(|pair| pair[0].id == pair[1].id) {
        Some(pair) => Err(InventoryError::SameId(pair[0].id.clone())),
        None => Ok(nodes),
    }
}

fn target(mut node: Node) -> Result<Target, InventoryError> {
    let id = node.id.trim().to_owned();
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
    let address = node.resp_addr;
    if !is_address(&address) {
        return Err(InventoryError::NoAddress { id, address });
    }
    let (ca, name) = (node.tls_ca.as_deref(), node.tls_name.as_deref());
    if name.is_some() && ca.is_none() {
        return Err(InventoryError::NoCa(id));
    }
    let tls = match tls_for(&address, ca, name, node.tls_insecure_skip_verify) {
        Ok(tls) => tls,
        Err(why) => return Err(InventoryError::Tls { id, why }),
    };
    let is_there = |text: &String| !text.is_empty();
    Ok(Target {
        id,
        server: Server {
            address,
            user: node.user.filter(is_there),
            password: node.auth.filter(is_there),
            tls,
        },
        ssh_target: node.ssh_target,
        upgrade_source: node.upgrade_source,
    })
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
        user           = "operator"
        auth           = "secret"
        ssh_target     = "deploy@b.example"
        upgrade_source = "--to v1.2.3"
    "#;

    const NODE_A: &str = r#"
        [[node]]
        id             = " a "
        resp_addr      = "[::1]:6379"
        user           = ""
        auth           = ""
        ssh_target     = "a.example"
        upgrade_source = "--to v1.2.3 --unit cache"
    "#;

    #[test]
    fn the_nodes_come_in_the_order_of_their_ids() {
        for seeds in ["", "seeds = [\"b\"]\n"] {
            let nodes = parse(&format!("{seeds}{NODE_B}{NODE_A}")).unwrap();
            let nodes = nodes.iter().map(|node| {
                let (id, server) = (&node.id, &node.server);
                let user = server.user.as_deref().unwrap_or("-");
                let password = server.password.as_deref().unwrap_or("-");
                format!(
                    "{id} {} {user} {password} {} {}",
                    server.address, node.ssh_target, node.upgrade_source
                )
            });
            assert_eq!(
                nodes.collect::<Vec<_>>(),
                [
                    "a [::1]:6379 - - a.example --to v1.2.3 --unit cache",
                    "b 10.0.0.2:6379 operator secret deploy@b.example --to v1.2.3",
                ]
            );
        }
    }

    #[test]
    fn a_node_with_tls_says_how_to_recognize_it() {
        let tls = |lines: &str| {
            let nodes = parse(&format!("{NODE_B}{lines}\n"));
            let nodes = nodes.map_err(|error| error.to_string());
            nodes.map(|nodes| nodes[0].server.tls.is_some())
        };
        let ca = format!(
            "tls_ca = '{}/../ironcache-runtime/tests/tls/cert.pem'",
            env!("CARGO_MANIFEST_DIR")
        );
        assert_eq!(tls(""), Ok(false));
        assert_eq!(tls("tls_insecure_skip_verify = true"), Ok(true));
        assert_eq!(tls(&ca), Ok(true));
        assert_eq!(tls(&format!("{ca}\ntls_name = 'b.example'")), Ok(true));

        let no_name =
            "TLS of the node \"b\": \"no name\" is neither the name of a host nor an IP address";
        let wrong = tls(&format!("{ca}\ntls_name = 'no name'"));
        assert_eq!(wrong, Err(no_name.to_owned()));
        let missing = tls("tls_ca = '/no/such/file'").unwrap_err();
        assert!(missing.starts_with("TLS of the node \"b\": "), "{missing}");
        assert!(missing.contains("/no/such/file"), "{missing}");
        // This is not the same as no TLS, which would give away the password.
        let no_ca = "the node \"b\" has a tls_name, but no tls_ca";
        assert_eq!(tls("tls_name = 'b.example'"), Err(no_ca.to_owned()));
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
        assert!(unknown.starts_with("line 6: "), "{unknown}");
        assert!(unknown.contains("atuh"), "{unknown}");
        let open = without("\"secret\"", "\"secret");
        assert!(open.starts_with("line 6: "), "{open}");
        assert!(!open.contains("secret"), "{open}");

        let missing = load(Path::new("/no/such/file")).err().unwrap();
        assert!(matches!(missing, InventoryError::Unreadable(_)));
    }
}
