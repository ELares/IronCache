// SPDX-License-Identifier: MIT OR Apache-2.0
//! Which step comes next until all nodes of a cluster have a new version.
//!
//! That follows only from how the cluster is now:
//!
//! 1. As long as some node knows no leader, or some replica has no complete copy: wait.
//! 2. If a node without slots of its own has another version, it is upgraded. Those that only vote come first, and
//!    then the replicas.
//! 3. If a primary has another version, one of its replicas takes its place. It is a replica then, so its turn
//!    comes with the second rule.
//!
//! So there are always at least two complete copies of all data when a node is stopped, and clients miss a primary
//! only for the moment in which another one takes its place.

use std::fmt;

use super::UpgradeError;
use super::nodes::Seen;

/// The nodes of a cluster, in the order of their ids.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cluster(Vec<Node>);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Node {
    id: String,
    version: String,
    has_leader: bool,
    role: Role,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Role {
    /// It has no data, and only votes.
    Voter,
    /// It has slots.
    Primary,
    /// It copies the node `of`.
    Replica {
        of: String,
        /// How many changes it lacks. `None`: its copy is not complete.
        missing: Option<u64>,
    },
}

/// Something to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Wait until this node knows a leader.
    FindLeader(String),
    /// Wait until the replica has a complete copy of its primary.
    Copy {
        /// The id of the replica.
        replica: String,
        /// The id of its primary.
        primary: String,
    },
    /// Give this node the new version.
    Upgrade {
        /// Its id.
        node: String,
        /// The version that it has.
        version: String,
    },
    /// Let the replica take the place of its primary.
    TakeOver {
        /// The id of the replica.
        replica: String,
        /// The id of its primary.
        primary: String,
    },
}

impl Step {
    /// Whether it is only a matter of time.
    #[must_use]
    pub fn is_a_wait(&self) -> bool {
        matches!(self, Self::FindLeader(_) | Self::Copy { .. })
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FindLeader(node) => write!(f, "wait until {node} knows a leader"),
            Self::Copy { replica, primary } => {
                write!(f, "wait until {replica} has everything from {primary}")
            }
            Self::Upgrade { node, version } => write!(f, "upgrade {node} (now {version})"),
            Self::TakeOver { replica, primary } => {
                write!(f, "let {replica} take the place of {primary}")
            }
        }
    }
}

impl Cluster {
    /// From what each node says. They must see the same cluster ([`Seen::agrees_with`]).
    #[must_use]
    pub fn new(seen: &[Seen]) -> Self {
        let copy = |replica: &Seen, of: &str| {
            let primary = seen.iter().find(|one| one.id == of)?;
            // Each of the two may not have noticed yet that the other one is gone.
            primary.missing(&replica.id).filter(|_| replica.has_copy)
        };
        let role = |one: &Seen| match one.member(&one.id) {
            Some(member) => match &member.primary {
                Some(of) => Role::Replica {
                    of: of.clone(),
                    missing: copy(one, of),
                },
                None if member.slots.is_empty() => Role::Voter,
                None => Role::Primary,
            },
            None => Role::Voter,
        };
        let nodes = seen.iter().map(|one| Node {
            id: one.id.clone(),
            version: one.version.clone(),
            has_leader: one.has_leader,
            role: role(one),
        });
        let mut nodes: Vec<Node> = nodes.collect();
        nodes.sort_unstable_by(|one, other| one.id.cmp(&other.id));
        Self(nodes)
    }

    /// The next step on the way to `version`. `None`: there is nothing left to do. The copy of a replica counts as
    /// complete only if it lacks no more than `most_missing` changes. (0: that does not matter.)
    ///
    /// # Errors
    /// If there is no way, because a primary has no replica.
    pub fn next(&self, version: &str, most_missing: u64) -> Result<Option<Step>, UpgradeError> {
        let is_old = |node: &&Node| node.version != version;
        let replicas_of = |id: &str| {
            let replicas = self.0.iter().filter_map(|node| match &node.role {
                Role::Replica { of, missing } if of == id => Some((*missing, node)),
                _ => None,
            });
            replicas.collect::<Vec<_>>()
        };
        // This one comes first, so that nothing is touched if the end cannot be reached.
        let mut last_step = None;
        for primary in self.0.iter().filter(is_old) {
            if primary.role == Role::Primary {
                let replicas = replicas_of(&primary.id);
                // This is the first one of those that lack the least.
                let best = replicas.iter().min_by_key(|(missing, _)| *missing);
                let Some((_, replica)) = best else {
                    return Err(UpgradeError::NoReplica(primary.id.clone()));
                };
                last_step.get_or_insert_with(|| Step::TakeOver {
                    replica: replica.id.clone(),
                    primary: primary.id.clone(),
                });
            }
        }

        if let Some(node) = self.0.iter().find(|node| !node.has_leader) {
            return Ok(Some(Step::FindLeader(node.id.clone())));
        }
        let is_enough = |missing: u64| most_missing == 0 || missing <= most_missing;
        for node in &self.0 {
            if let Role::Replica { of, missing } = &node.role {
                if !missing.is_some_and(is_enough) {
                    return Ok(Some(Step::Copy {
                        replica: node.id.clone(),
                        primary: of.clone(),
                    }));
                }
            }
        }
        let others = self.0.iter().filter(is_old);
        let others = others.filter(|node| node.role != Role::Primary);
        if let Some(node) = others.min_by_key(|node| node.role != Role::Voter) {
            return Ok(Some(Step::Upgrade {
                node: node.id.clone(),
                version: node.version.clone(),
            }));
        }
        Ok(last_step)
    }

    /// All steps on the way to `version`, if everything goes well.
    ///
    /// # Errors
    /// If there is no way ([`Self::next`]).
    pub fn all_steps(
        mut self,
        version: &str,
        most_missing: u64,
    ) -> Result<Vec<Step>, UpgradeError> {
        let mut steps = Vec::new();
        while let Some(step) = self.next(version, most_missing)? {
            for node in &mut self.0 {
                node.play(&step, version);
            }
            steps.push(step);
        }
        Ok(steps)
    }
}

impl Node {
    /// It is as it will be after this step.
    fn play(&mut self, step: &Step, version: &str) {
        match step {
            Step::FindLeader(node) => self.has_leader |= self.id == *node,
            Step::Copy { replica, .. } if self.id == *replica => self.note_missing(Some(0)),
            Step::Upgrade { node, .. } if self.id == *node => {
                version.clone_into(&mut self.version);
                self.note_missing(None);
            }
            Step::TakeOver { replica, primary } => {
                let was_its_replica =
                    matches!(&self.role, Role::Replica { of, .. } if of == primary);
                if self.id == *replica {
                    self.role = Role::Primary;
                } else if self.id == *primary || was_its_replica {
                    self.role = Role::Replica {
                        of: replica.clone(),
                        missing: None,
                    };
                }
            }
            Step::Copy { .. } | Step::Upgrade { .. } => {}
        }
    }

    fn note_missing(&mut self, count: Option<u64>) {
        if let Role::Replica { missing, .. } = &mut self.role {
            *missing = count;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// From a text such as `a:1 has slots, b:1 copies a, c:2 votes`: ids with versions, and what they do. A replica
    /// may lack something: `b:1 copies a without 7`, or `b:1 copies a without all`.
    fn cluster(text: &str) -> Cluster {
        let nodes = text.split(", ").map(|node| {
            let words: Vec<&str> = node.split(' ').collect();
            let (id, version) = words[0].split_once(':').unwrap();
            let replica = |of: &str, missing| Role::Replica {
                of: of.to_owned(),
                missing,
            };
            let role = match words[1..] {
                ["has", "slots"] => Role::Primary,
                ["votes"] => Role::Voter,
                ["copies", of] => replica(of, Some(0)),
                ["copies", of, "without", "all"] => replica(of, None),
                ["copies", of, "without", count] => replica(of, Some(count.parse().unwrap())),
                _ => panic!("{node}"),
            };
            Node {
                id: id.to_owned(),
                version: version.to_owned(),
                has_leader: true,
                role,
            }
        });
        Cluster(nodes.collect())
    }

    fn steps(text: &str) -> Vec<String> {
        let steps = cluster(text).all_steps("2", 0).unwrap();
        steps.iter().map(Step::to_string).collect()
    }

    #[test]
    fn a_primary_gives_its_place_away_before_its_upgrade() {
        // The order of the nodes in a real cluster is that of their ids.
        assert_eq!(
            steps("a:1 has slots, b:1 copies a, c:1 copies a, d:1 votes"),
            [
                "upgrade d (now 1)",
                "upgrade b (now 1)",
                "wait until b has everything from a",
                "upgrade c (now 1)",
                "wait until c has everything from a",
                "let b take the place of a",
                "wait until a has everything from b",
                "wait until c has everything from b",
                "upgrade a (now 1)",
                "wait until a has everything from b",
            ]
        );
        // Two primaries, and a node that does nothing but vote.
        assert_eq!(
            steps("a:1 has slots, b:1 copies c, c:1 has slots, d:1 copies a, e:1 votes"),
            [
                "upgrade e (now 1)",
                "upgrade b (now 1)",
                "wait until b has everything from c",
                "upgrade d (now 1)",
                "wait until d has everything from a",
                "let d take the place of a",
                "wait until a has everything from d",
                "upgrade a (now 1)",
                "wait until a has everything from d",
                "let b take the place of c",
                "wait until c has everything from b",
                "upgrade c (now 1)",
                "wait until c has everything from b",
            ]
        );
    }

    #[test]
    fn an_upgrade_goes_on_where_it_was() {
        // Everything is done.
        assert_eq!(
            steps("a:2 has slots, b:2 copies a, c:2 votes"),
            [""; 0],
            "nothing is left to do"
        );
        // The last node has just started again.
        assert_eq!(
            steps("a:2 copies b without all, b:2 has slots"),
            ["wait until a has everything from b"]
        );
        // The replica has just taken over.
        assert_eq!(
            steps("a:1 copies b without all, b:2 has slots"),
            [
                "wait until a has everything from b",
                "upgrade a (now 1)",
                "wait until a has everything from b",
            ]
        );
        // The primary has the new version already, so it keeps its place.
        assert_eq!(
            steps("a:2 has slots, b:1 copies a"),
            ["upgrade b (now 1)", "wait until b has everything from a"]
        );
        let mut without_leader = cluster("a:2 has slots, b:2 copies a");
        without_leader.0[1].has_leader = false;
        let steps = without_leader.all_steps("2", 0).unwrap();
        assert_eq!(steps, [Step::FindLeader("b".to_owned())]);
    }

    #[test]
    fn the_replica_that_lacks_the_least_takes_over() {
        let next = |text: &str, most_missing| {
            let step = cluster(text).next("2", most_missing).unwrap();
            step.unwrap().to_string()
        };
        let behind = "a:1 has slots, b:2 copies a without 7, c:2 copies a without 5";
        assert_eq!(next(behind, 0), "let c take the place of a");
        assert_eq!(next(behind, 7), "let c take the place of a");
        assert_eq!(next(behind, 6), "wait until b has everything from a");
        let equal = "a:1 has slots, b:2 copies a without 5, c:2 copies a without 5";
        assert_eq!(next(equal, 0), "let b take the place of a");
        let incomplete = "a:1 has slots, b:2 copies a, c:2 copies a without all";
        assert_eq!(next(incomplete, 0), "wait until c has everything from a");
    }

    #[test]
    fn a_primary_without_a_replica_is_found_before_anything_is_done() {
        let alone = |text: &str| match cluster(text).next("2", 0) {
            Err(UpgradeError::NoReplica(id)) => id,
            other => panic!("{other:?}"),
        };
        assert_eq!(alone("a:1 has slots, b:1 copies a, c:1 has slots"), "c");
        assert_eq!(alone("a:2 has slots, b:1 votes, c:1 has slots"), "c");
        assert_eq!(
            steps("a:2 has slots, b:1 votes"),
            ["upgrade b (now 1)"],
            "the primary has the new version already"
        );
    }

    #[test]
    fn both_sides_have_to_say_that_a_copy_is_complete() {
        let nodes = |me: &str| {
            let line = |id: &str, port, flags: &str, rest: &str| {
                let myself = if id == me { "myself," } else { "" };
                format!("{id} h:{port}@1{port} {myself}{flags} {rest}\n")
            };
            line("a", 1, "master,leader", "- 0 0 0 connected 0-16383")
                + &line("b", 2, "slave", "a 0 0 0 connected")
                + &line("c", 3, "master", "- 0 0 0 connected")
        };
        let seen = |id: &str, info: &str| Seen::new(info, &nodes(id));
        let online = "ironcache_version:1\r\nslave0:ip=h,port=2,state=online,offset=8,lag=0\r\n\
                      master_repl_offset:10\r\n";
        let copying = online.replace("online", "send_bulk");
        let [up, down] = ["up", "down"].map(|state| {
            format!(
                "ironcache_version:1\r\nmaster_link_status:{state}\r\nmaster_repl_offset:10\r\n"
            )
        });
        for (primary, replica, expected) in [
            (
                online,
                &up,
                "a:1 has slots, b:1 copies a without 2, c:1 votes",
            ),
            (
                &copying,
                &up,
                "a:1 has slots, b:1 copies a without all, c:1 votes",
            ),
            (
                online,
                &down,
                "a:1 has slots, b:1 copies a without all, c:1 votes",
            ),
        ] {
            let voter = "ironcache_version:1\r\nmaster_repl_offset:0\r\n";
            // In any order.
            let nodes = [seen("c", voter), seen("b", replica), seen("a", primary)];
            assert_eq!(Cluster::new(&nodes), cluster(expected));
        }
    }
}
