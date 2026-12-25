// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which sections of `INFO` a client has asked for.

use bytes::Bytes;

/// What comes after `INFO`: the names of any number of sections.
#[derive(Debug, Default)]
pub struct Sections(Vec<String>);

impl Sections {
    /// The sections with these names, in upper or lower case. A name that Redis does not have either is
    /// no error, only nothing is shown for it.
    #[must_use]
    pub fn of(names: &[Bytes]) -> Self {
        let lower = |name: &Bytes| String::from_utf8_lossy(name).to_ascii_lowercase();
        Sections(names.iter().map(lower).collect())
    }

    /// Whether the section `name` is to be shown.
    #[must_use]
    pub fn has(&self, name: &str) -> bool {
        // Who names no section gets all but this one.
        let by_default = name != "commandstats";
        let mut asked = self.0.iter().map(String::as_str);
        self.0.is_empty() && by_default
            || asked.any(|asked| match asked {
                "all" | "everything" => true,
                "default" => by_default,
                _ => asked == name,
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_sections_that_are_asked_for_are_shown() {
        let shown = |names: &[&'static str]| -> Vec<&str> {
            let names = names.iter().map(|name| Bytes::from_static(name.as_bytes()));
            let sections = Sections::of(&names.collect::<Vec<_>>());
            let all = ["server", "commandstats", "errorstats", "keyspace"];
            all.into_iter().filter(|name| sections.has(name)).collect()
        };
        assert_eq!(shown(&[]), ["server", "errorstats", "keyspace"]);
        assert_eq!(shown(&["default"]), shown(&[]));
        assert_eq!(shown(&["ALL"]).len(), 4);
        assert_eq!(shown(&["everything"]).len(), 4);
        assert_eq!(shown(&["Keyspace"]), ["keyspace"]);
        assert_eq!(
            shown(&["keyspace", "nosuch", "SERVER"]),
            ["server", "keyspace"]
        );
        assert_eq!(shown(&["default", "commandstats"]).len(), 4);
        assert!(shown(&["nosuch"]).is_empty());
    }
}
