// SPDX-License-Identifier: MIT OR Apache-2.0
//! What can be wrong with a configuration file, and how to say it.

use std::fmt;

use serde::Deserialize;

use crate::{ClusterNode, KNOWN_TOML_KEYS};

/// Something in a TOML file that is not as it should be.
///
/// The error of the library shows the whole line, and the value that it does not like. That may be a password, and what a server
/// says at its start is kept in a log. So this only says where it is, and what should be there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mistake {
    place: String,
    what: String,
}

impl Mistake {
    /// The same as `error`, which came from reading `text`.
    #[must_use]
    pub fn of(text: &str, error: &toml::de::Error) -> Self {
        let place = if let Some(span) = error.span() {
            let before = text.bytes().take(span.start);
            let line = 1 + before.filter(|&byte| byte == b'\n').count();
            format!("line {line}")
        } else {
            // Then the library names the key, but only here.
            let whole = error.to_string();
            let key = whole.trim_end().rsplit_once("\nin ");
            key.map_or("somewhere", |(_, key)| key).to_owned()
        };
        Mistake {
            place,
            what: without_value(error.message()),
        }
    }
}

impl fmt::Display for Mistake {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.place, self.what)
    }
}

/// `invalid type: integer 1234, expected a string` becomes `invalid type, expected a string`.
fn without_value(message: &str) -> String {
    for kind in ["invalid type", "invalid value"] {
        let is_it = message.strip_prefix(kind);
        if is_it.is_some_and(|rest| rest.starts_with(": ")) {
            let expected = message.rsplit_once(", expected ").map(|(_, what)| what);
            return expected.map_or(kind.to_owned(), |what| format!("{kind}, expected {what}"));
        }
    }
    message.to_owned()
}

/// The keys in the `cluster_topology` of the file `text` that mean nothing there: for each of them, what is wrong with it.
///
/// In TOML, whatever comes after the head of a table belongs to that table. So a setting that somebody adds at the end of the
/// file becomes a part of the last node, and the server would start without it, for example without its password.
pub(crate) fn strange_keys(text: &str) -> Vec<String> {
    #[derive(Deserialize)]
    struct File {
        cluster_topology: Option<Topology>,
    }
    #[derive(Deserialize)]
    struct Topology {
        nodes: Vec<Node>,
        #[serde(flatten)]
        others: toml::Table,
    }
    #[derive(Deserialize)]
    struct Node {
        #[serde(flatten)]
        known: ClusterNode,
        #[serde(flatten)]
        others: toml::Table,
    }
    let file = toml::from_str::<File>(text).ok();
    let Some(topology) = file.and_then(|file| file.cluster_topology) else {
        return Vec::new();
    };
    let mut strange = Vec::new();
    let mut look = |place: &str, table: &toml::Table| {
        for key in table.keys() {
            strange.push(if KNOWN_TOML_KEYS.contains(&key.as_str()) {
                format!(
                    "the setting '{key}' stands below {place}, so for TOML it is a part of that. The settings of the \
                     server have to come before the topology"
                )
            } else {
                format!("{place} has the key '{key}', which does not exist")
            });
        }
    };
    look("[cluster_topology]", &topology.others);
    for node in &topology.nodes {
        look(&format!("the node '{}'", node.known.id), &node.others);
    }
    strange
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConfigError, ConfigOverlay};

    fn error_of(text: &str) -> String {
        ConfigOverlay::from_toml_str(text).unwrap_err().to_string()
    }

    #[test]
    fn a_mistake_is_told_without_the_value() {
        for (text, what) in [
            (
                "port = 1\nrequirepass = my\"s3cret\"",
                "line 2: missing opening quote, expected `\"`",
            ),
            (
                "\n\nrequirepass = 53\n",
                "line 3: invalid type, expected a string",
            ),
            (
                "port = \"s3cret, expected s3cret\"",
                "line 1: invalid type, expected u16",
            ),
            ("port = 53000000", "line 1: invalid value, expected u16"),
            (
                "[[cluster_topology.nodes]]\nid = 53",
                "line 2: invalid type, expected a string",
            ),
            // It does not matter whether other keys may be there. If there are some, only the name is known.
            (
                "ignore_unknown_config_keys = true\nport = \"s3cret\"",
                "line 2: invalid type, expected u16",
            ),
            (
                "ignore_unknown_config_keys = true\nport = \"s3cret\"\nrequirepas = \"s3cret\"",
                "`port`: invalid type, expected u16",
            ),
        ] {
            let error = error_of(text);
            assert_eq!(error, format!("config file parse error: {what}"));
            assert!(!error.contains("53"));
            let source =
                std::error::Error::source(&ConfigOverlay::from_toml_str(text).unwrap_err())
                    .map(ToString::to_string);
            assert_eq!(source, None);
        }
        // A key is no secret, and it has to be found.
        let error = error_of("port = 1\nrequirepas = \"s3cret\"");
        let begin =
            "config file parse error: line 2: unknown field `requirepas`, expected one of `bind`,";
        assert!(error.starts_with(begin), "{error}");
        assert!(!error.contains("s3cret"));
    }

    /// A file with two nodes. `in_topology` stands before the first of them, and `at_end` at the end.
    fn with_topology(in_topology: &str, at_end: &str) -> String {
        let node = |digit: &str, slots| {
            let id = digit.repeat(40);
            format!(
                "[[cluster_topology.nodes]]\nid = \"{id}\"\nhost = \"h\"\nport = 1\nslots = {slots}\n"
            )
        };
        let nodes = [node("a", "[[0, 16383]]"), node("b", "[]")].concat();
        format!("port = 7000\n{in_topology}{nodes}\n{at_end}")
    }

    #[test]
    fn a_setting_below_the_topology_is_not_ignored() {
        let below = |place: &str, key: &str| {
            format!(
                "the setting '{key}' stands below {place}, so for TOML it is a part of that. The settings of the \
                 server have to come before the topology"
            )
        };
        let last = format!("the node '{}'", "b".repeat(40));
        let table = "[cluster_topology]\nmaxmemory = \"1gb\"\nnode = 1\n";
        for (text, strange) in [
            (with_topology("", ""), vec![]),
            ("port = 7000".to_owned(), vec![]),
            (
                with_topology(
                    "",
                    "requirepass = \"s3cret\"\nreplica-of = \"a\"\nmaxmemory = \"1gb\"",
                ),
                vec![
                    below(&last, "maxmemory"),
                    format!("{last} has the key 'replica-of', which does not exist"),
                    below(&last, "requirepass"),
                ],
            ),
            (
                with_topology(table, ""),
                vec![
                    below("[cluster_topology]", "maxmemory"),
                    "[cluster_topology] has the key 'node', which does not exist".to_owned(),
                ],
            ),
        ] {
            assert_eq!(strange_keys(&text), strange, "{text}");
            match (ConfigOverlay::from_toml_str(&text), strange.first()) {
                (Ok(_), None) => {}
                (Err(ConfigError::Invalid { field, reason }), Some(first)) => {
                    assert_eq!((field, &reason), ("cluster_topology", first));
                }
                (parsed, _) => panic!("{parsed:?} for {text}"),
            }
            // Whoever wants that can go on without them.
            let lenient = ConfigOverlay::from_toml_str_lenient(&text, true).unwrap();
            assert_eq!(lenient.port, Some(7000));
            assert_eq!((lenient.requirepass, lenient.maxmemory), (None, None));
            let text = format!("ignore_unknown_config_keys = true\n{text}");
            let lenient = ConfigOverlay::from_toml_str(&text).unwrap();
            assert_eq!(lenient.port, Some(7000));
        }
    }
}
