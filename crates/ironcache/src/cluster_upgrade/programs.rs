// SPDX-License-Identifier: MIT OR Apache-2.0
//! How a node gets the new version: another program does that.

use std::process::Command;

use super::inventory::Target;

/// The program that gives a node the new version. It must end with 0 only when the node runs with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Installer {
    /// `ssh <ssh_target> ironcache upgrade <upgrade_source> --yes`. A connection that is dead ends after a minute, and does
    /// not hold up the upgrade for ever.
    Ssh,
    /// The words of a command. In each of them `{id}`, `{source}` and `{target}` stand for the `id`, the
    /// `upgrade_source` and the `ssh_target` of the node.
    Command(Vec<String>),
}

impl Installer {
    /// From a command such as `docker compose up -d --force-recreate --wait {id}`. `None` if there is no word.
    #[must_use]
    pub fn from_template(template: &str) -> Option<Self> {
        let words: Vec<String> = template.split_whitespace().map(str::to_owned).collect();
        (!words.is_empty()).then_some(Self::Command(words))
    }

    /// What is run for `node`.
    fn words(&self, node: &Target) -> Vec<String> {
        match self {
            Self::Ssh => {
                let ssh = ["ssh", "-o", "ServerAliveInterval=15"].into_iter();
                let ssh = ssh.chain(["-o", "ServerAliveCountMax=4", &node.ssh_target]);
                let words = ssh.chain(["ironcache", "upgrade"]);
                let words = words.chain(node.upgrade_source.split_whitespace());
                words.chain(["--yes"]).map(str::to_owned).collect()
            }
            Self::Command(words) => {
                let words = words.iter().map(|word| word.replace("{id}", &node.id));
                let words = words.map(|word| word.replace("{source}", &node.upgrade_source));
                words
                    .map(|word| word.replace("{target}", &node.ssh_target))
                    .collect()
            }
        }
    }

    /// Give `node` the new version, and wait until it runs with it.
    ///
    /// # Errors
    /// What the program says if it fails.
    pub fn run(&self, node: &Target) -> Result<(), String> {
        let words = self.words(node);
        let program = &words[0];
        let output = Command::new(program).args(&words[1..]).output();
        let output = output.map_err(|why| format!("{program} cannot be started: {why}"))?;
        if output.status.success() {
            return Ok(());
        }
        let said = String::from_utf8_lossy(&output.stderr);
        Err(format!("{program}: {}: {}", output.status, said.trim()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::Server;

    fn node() -> Target {
        Target {
            id: "node-a".to_owned(),
            server: Server::at("127.0.0.1:6379"),
            ssh_target: "deploy@host".to_owned(),
            upgrade_source: "--to v2".to_owned(),
        }
    }

    #[test]
    fn the_command_is_made_for_each_node() {
        let words = |installer: &Installer| installer.words(&node()).join("|");
        assert_eq!(
            words(&Installer::Ssh),
            "ssh|-o|ServerAliveInterval=15|-o|ServerAliveCountMax=4|deploy@host|ironcache|upgrade|\
             --to|v2|--yes"
        );
        let command = "run  --wait {id} {source} x-{id}-{target}\n";
        assert_eq!(
            words(&Installer::from_template(command).unwrap()),
            "run|--wait|node-a|--to v2|x-node-a-deploy@host"
        );
        for nothing in ["", " \n"] {
            assert_eq!(Installer::from_template(nothing), None);
        }
    }

    #[test]
    fn the_command_has_to_succeed() {
        let run = |command: &str| Installer::from_template(command).unwrap().run(&node());
        assert_eq!(run("true {id}"), Ok(()));
        let ls = run("ls /no/such/folder/of/{id}").unwrap_err();
        assert!(ls.starts_with("ls: exit status: "), "{ls}");
        assert!(ls.contains("/no/such/folder/of/node-a"), "{ls}");
        let unknown = run("no-such-program-as-this {id}").unwrap_err();
        let start = "no-such-program-as-this cannot be started: ";
        assert!(unknown.starts_with(start), "{unknown}");
    }
}
