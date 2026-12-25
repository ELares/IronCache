// SPDX-License-Identifier: MIT OR Apache-2.0
//! Gives all nodes of a cluster a new version, one step after the other.

use std::time::Duration;

use ironcache_repl::wire;

use super::UpgradeError;
use super::inventory::Target;
use super::nodes::{World, normalize_version};
use super::plan::{Cluster, Step};
use crate::upgrade::resp::AskError;

/// How long to wait before the next look at the cluster.
const LOOK: Duration = Duration::from_millis(500);
/// The same while clients wait.
const SHORT_LOOK: Duration = Duration::from_millis(50);
/// So long a replica may take to become a primary while the writes on the old one are held.
const TAKE_OVER: Duration = Duration::from_secs(10);
/// So long the old one may take after that to hear of it.
const HEAR_OF_IT: Duration = Duration::from_secs(5);

/// How patient an upgrade is.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// The copy of a replica only counts as complete if it lacks no more changes than this. (0: that does not
    /// matter.)
    pub most_missing: u64,
    /// So long the last changes of a primary may take on their way to its replicas while its writes are held.
    pub last_changes: Duration,
    /// The writes on a primary are held for at least so long, unless a replica takes its place earlier.
    pub least_hold: Duration,
    /// How many times to look at the cluster (twice in a second) when there is nothing to do but wait.
    pub looks: usize,
}

/// An upgrade of a cluster.
pub struct Roll<W> {
    world: W,
    nodes: Vec<Target>,
    version: String,
    limits: Limits,
    /// Whether every node has answered once. As long as that is not so, something is wrong with the inventory if
    /// one does not.
    has_met_all: bool,
}

impl<W: World> Roll<W> {
    /// Of these `nodes`, which come in the order of their ids, to `version`.
    #[must_use]
    pub fn new(world: W, nodes: Vec<Target>, version: &str, limits: Limits) -> Self {
        Self {
            world,
            nodes,
            version: normalize_version(version),
            limits,
            has_met_all: false,
        }
    }

    /// What there is to do. Nothing is changed.
    ///
    /// # Errors
    /// If the upgrade is not possible, or not now.
    pub fn preview(&mut self) -> Result<Vec<Step>, UpgradeError> {
        let cluster = self.look()?.map_err(UpgradeError::NotNow)?;
        cluster.all_steps(&self.version, self.limits.most_missing)
    }

    /// Do all of it. `tell` gets a line whenever something else begins.
    ///
    /// # Errors
    /// If it does not go on.
    pub fn run(&mut self, tell: &mut dyn FnMut(&str)) -> Result<(), UpgradeError> {
        while let Some(step) = self.next_step(tell)? {
            tell(&step.to_string());
            match step {
                Step::Upgrade { node, .. } => self.upgrade(&self.target(&node))?,
                Step::TakeOver { replica, primary } => {
                    self.replace(&self.target(&primary), &self.target(&replica))?;
                }
                // Next time there may be something else to do.
                Step::FindLeader(_) | Step::Copy { .. } => {}
            }
        }
        Ok(())
    }

    /// How to reach the node with this id. Every step is about a node of the inventory.
    fn target(&self, id: &str) -> Target {
        let mut nodes = self.nodes.iter();
        nodes.find(|node| node.id == id).expect("it is one").clone()
    }

    /// Wait until there is something to do. `None`: all is done.
    fn next_step(&mut self, tell: &mut dyn FnMut(&str)) -> Result<Option<Step>, UpgradeError> {
        let mut waiting_for = String::new();
        for _ in 0..self.limits.looks {
            let why = match self.look()? {
                Err(why) => why,
                Ok(cluster) => match cluster.next(&self.version, self.limits.most_missing)? {
                    Some(step) if step.is_a_wait() => step.to_string(),
                    step => return Ok(step),
                },
            };
            if why != waiting_for {
                tell(&why);
                waiting_for = why;
            }
            self.world.sleep(LOOK);
        }
        Err(UpgradeError::TooLong(waiting_for))
    }

    /// How the cluster is, or what has to happen before that is clear.
    fn look(&mut self) -> Result<Result<Cluster, String>, UpgradeError> {
        let mut seen = Vec::with_capacity(self.nodes.len());
        for node in &self.nodes {
            let one = match self.world.look(node) {
                Ok(one) => one,
                Err(why) if self.has_met_all => {
                    return Ok(Err(format!("wait until {} answers ({why})", node.id)));
                }
                Err(why) => {
                    let node = node.id.clone();
                    return Err(UpgradeError::Silent { node, why });
                }
            };
            if one.id != node.id {
                return Err(UpgradeError::WrongNode {
                    node: node.id.clone(),
                    address: node.resp_addr.clone(),
                    found: one.id,
                });
            }
            if one.protocol != Some(wire::VERSION) {
                return Err(UpgradeError::OtherProtocol {
                    node: one.id,
                    version: one.version,
                    protocol: one.protocol,
                });
            }
            seen.push(one);
        }
        self.has_met_all = true;

        let Some(first) = seen.first() else {
            return Ok(Ok(Cluster::new(&seen)));
        };
        // Not all of them hear of a change at the same moment.
        if let Some(other) = seen.iter().find(|other| !other.agrees_with(first)) {
            let (first, other) = (&first.id, &other.id);
            return Ok(Err(format!(
                "wait until {first} and {other} see the same cluster"
            )));
        }
        let members: Vec<&str> = first.members.iter().map(|one| one.id.as_str()).collect();
        let nodes: Vec<&str> = self.nodes.iter().map(|node| node.id.as_str()).collect();
        if members != nodes {
            return Err(UpgradeError::OtherNodes {
                cluster: members.join(", "),
                inventory: nodes.join(", "),
            });
        }
        Ok(Ok(Cluster::new(&seen)))
    }

    /// Give `node` the new version.
    fn upgrade(&mut self, node: &Target) -> Result<(), UpgradeError> {
        let done = self.world.upgrade(node);
        done.map_err(|why| UpgradeError::NotUpgraded {
            node: node.id.clone(),
            why,
        })?;
        for _ in 0..self.limits.looks {
            if let Ok(seen) = self.world.look(node) {
                if seen.version == self.version {
                    return Ok(());
                }
                // Another attempt would end like this one.
                return Err(UpgradeError::OtherVersion {
                    node: node.id.clone(),
                    version: seen.version,
                    expected: self.version.clone(),
                });
            }
            self.world.sleep(LOOK);
        }
        let node = &node.id;
        Err(UpgradeError::TooLong(format!("wait until {node} answers")))
    }

    /// Let `replica` take the place of `primary`. No write is lost that a client has been told is done.
    ///
    /// For this the clients of the old primary have to wait with what they write until it knows itself that it is
    /// none any more, and sends them to the new one. If it let them go on earlier, it would say that a write is
    /// done, and throw it away a moment later.
    fn replace(&mut self, primary: &Target, replica: &Target) -> Result<(), UpgradeError> {
        let Limits { last_changes, .. } = self.limits;
        let least = last_changes.saturating_add(TAKE_OVER + HEAR_OF_IT);
        let hold = self.limits.least_hold.max(least);
        // The writes are held at least until then, because they are not held yet.
        let end = self.world.now().saturating_add(hold);
        let failed = |why: String| UpgradeError::NotReplaced {
            replica: replica.id.clone(),
            primary: primary.id.clone(),
            why,
        };

        let is_ready = match self.world.hold_writes(primary, hold) {
            Ok(()) => self.has_everything(primary, replica),
            Err(why) => Err(format!("its writes cannot be held ({why})")),
        };
        if let Err(why) = is_ready {
            // If nobody hears this, the clients go on when the time is over.
            let _ = self.world.release_writes(primary);
            return Err(failed(why));
        }

        // The last answer of the replica.
        let mut answer = None;
        let mut why = String::from("it is a primary there");
        while self.world.now() < end {
            let time = end.saturating_duration_since(self.world.now());
            let time = time.saturating_sub(HEAR_OF_IT);
            if !matches!(answer, Some(Ok(()))) && !time.is_zero() {
                let is_first = answer.is_none();
                let result = self.world.take_over(replica, time);
                if let Err(error) = &result {
                    // Without a leader it is not certain that nothing comes of this. All others say no before they
                    // do anything. Later on, it may say no because it has worked already.
                    let is_certain = matches!(
                        error,
                        AskError::Refused(said) if !said.starts_with("CLUSTERDOWN")
                    );
                    if is_first && is_certain {
                        let _ = self.world.release_writes(primary);
                        return Err(failed(error.to_string()));
                    }
                    why = format!("{} says {error}", replica.id);
                }
                answer = Some(result);
            }
            match self.world.look(primary) {
                Ok(seen) => {
                    let itself = seen.member(&primary.id);
                    if itself.is_some_and(|member| member.primary.is_some()) {
                        let _ = self.world.release_writes(primary);
                        return Ok(());
                    }
                }
                Err(error) => why = format!("{} says {error}", primary.id),
            }
            self.world.sleep(SHORT_LOOK);
        }
        Err(UpgradeError::NotSure {
            replica: replica.id.clone(),
            primary: primary.id.clone(),
            why,
        })
    }

    /// Whether `replica` has everything from `primary`, whose writes are held.
    fn has_everything(&mut self, primary: &Target, replica: &Target) -> Result<(), String> {
        let no_answer =
            |why: AskError| format!("{} does not say how far it is ({why})", primary.id);
        let seen = self.world.look(primary).map_err(no_answer)?;
        let all = seen.replicas.len();
        if seen.missing(&replica.id).is_none() {
            return Err("it has no complete copy any more".to_owned());
        }
        // The primary counts all of them, and does not say which ones have everything.
        let time = self.limits.last_changes;
        let count = self.world.wait_for_replicas(primary, all, time);
        if count.map_err(no_answer)? < all {
            return Err(format!("the last changes have not arrived within {time:?}"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster_upgrade::nodes::{Member, Seen};
    use ironcache_env::Monotonic;
    use std::io::{Error, ErrorKind};
    use std::ops::Range;

    /// How long it takes until a replica has what clients have written.
    const DELAY: Duration = Duration::from_millis(300);

    /// Something that goes wrong once.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Fault {
        /// A node does not get the new version.
        NotInstalled,
        /// A node gets a wrong version.
        WrongVersion,
        /// A primary does not hold the writes.
        NotHeld,
        /// The last changes do not come to the replicas.
        Stuck,
        /// A replica does not want to take over.
        Refused,
        /// There is no leader.
        NoLeader,
        /// Nothing comes of it when a replica is told to take over, and it does not say so.
        Forgotten,
        /// A replica takes over, but does not say so.
        NoAnswer,
        /// A primary does not hear that another node has taken its place.
        CutOff,
    }

    /// A made-up cluster whose clients write all the time. The clock stands still unless something is done.
    struct Made {
        now: Duration,
        nodes: Vec<Node>,
        /// How it was before the last change, for the nodes that have not heard of that.
        before: Vec<Member>,
        log: Vec<String>,
        fault: Option<Fault>,
        /// Whether a write is lost that a client was told is done.
        has_lost: bool,
    }

    struct Node {
        role: Member,
        version: &'static str,
        protocol: Option<u16>,
        /// It does not answer before this time.
        starts_at: Duration,
        /// Its copy is complete from this time on.
        copied_at: Duration,
        /// Until then it does not know of the last change.
        hears_at: Duration,
        /// In this time its clients wait with what they want to write.
        held: Range<Duration>,
    }

    impl Made {
        /// From a text such as `a has slots, b copies a, c votes`.
        fn new(text: &str) -> Self {
            let nodes = text.split(", ").map(|node| {
                let words: Vec<&str> = node.split(' ').collect();
                let (primary, slots) = match words[1..] {
                    ["has", slots] => (None, slots),
                    ["copies", primary] => (Some(primary.to_owned()), ""),
                    _ => (None, ""),
                };
                Node {
                    role: Member {
                        id: words[0].to_owned(),
                        address: format!("{}:1", words[0]),
                        primary,
                        slots: slots.to_owned(),
                    },
                    version: "1",
                    protocol: Some(wire::VERSION),
                    starts_at: Duration::ZERO,
                    copied_at: Duration::ZERO,
                    hears_at: Duration::ZERO,
                    held: Duration::ZERO..Duration::ZERO,
                }
            });
            Self {
                now: Duration::from_secs(1),
                nodes: nodes.collect(),
                before: Vec::new(),
                log: Vec::new(),
                fault: None,
                has_lost: false,
            }
        }

        fn node(&mut self, target: &Target) -> &mut Node {
            let mut nodes = self.nodes.iter_mut();
            let node = nodes.find(|node| node.role.address == target.resp_addr);
            node.unwrap()
        }

        fn roles(&self) -> Vec<Member> {
            self.nodes.iter().map(|node| node.role.clone()).collect()
        }

        /// So much time passes, and clients write wherever they can.
        fn pass(&mut self, time: Duration) {
            let end = self.now + time;
            for node in &self.nodes {
                let mut before = self.before.iter().filter(|one| one.primary.is_none());
                let was_primary = before.any(|one| one.id == node.role.id);
                let is_replaced = was_primary && node.role.primary.is_some();
                // As long as it has not heard of it, it takes what they write.
                if is_replaced && self.now < node.hears_at {
                    self.has_lost |= node.held.end < end.min(node.hears_at);
                }
            }
            self.now = end;
        }

        fn goes_wrong(&mut self, fault: Fault) -> bool {
            self.fault.take_if(|next| *next == fault).is_some()
        }
    }

    fn millis(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn refused(why: &str) -> Result<(), AskError> {
        Err(AskError::Refused(why.to_owned()))
    }

    impl World for Made {
        fn look(&mut self, node: &Target) -> Result<Seen, AskError> {
            self.pass(millis(1));
            let now = self.now;
            let one = self.node(node);
            if now < one.starts_at {
                return Err(Error::from(ErrorKind::ConnectionRefused).into());
            }
            let mut seen = Seen {
                id: one.role.id.clone(),
                version: one.version.to_owned(),
                protocol: one.protocol,
                has_copy: one.role.primary.is_some() && one.copied_at <= now,
                has_leader: true,
                ..Seen::default()
            };
            let has_heard = one.hears_at <= now;
            seen.members = if has_heard {
                self.roles()
            } else {
                self.before.clone()
            };
            for other in &self.nodes {
                if other.role.primary.as_ref() == Some(&seen.id) {
                    let missing = (other.copied_at <= now).then_some(0);
                    seen.replicas.push((other.role.address.clone(), missing));
                }
            }
            Ok(seen)
        }

        fn upgrade(&mut self, node: &Target) -> Result<(), String> {
            if self.goes_wrong(Fault::NotInstalled) {
                return Err("no space left".to_owned());
            }
            self.log.push(format!("upgrade {}", node.id));
            for other in &self.nodes {
                let is_there = other.starts_at.max(other.copied_at) <= self.now;
                assert!(is_there, "{} is not ready", other.role.id);
            }
            let slots = &self.node(node).role.slots;
            assert_eq!(slots, "", "nobody has the data of this node");
            self.pass(Duration::from_secs(5));
            let version = if self.goes_wrong(Fault::WrongVersion) {
                "1.5"
            } else {
                "2"
            };
            let now = self.now;
            let one = self.node(node);
            (one.version, one.starts_at) = (version, now + millis(700));
            if one.role.primary.is_some() {
                one.copied_at = now + millis(2600);
            }
            Ok(())
        }

        fn hold_writes(&mut self, node: &Target, time: Duration) -> Result<(), AskError> {
            if self.goes_wrong(Fault::NotHeld) {
                return refused("ERR no");
            }
            self.log.push(format!("hold {}", node.id));
            self.pass(millis(2));
            let now = self.now;
            self.node(node).held = now..now + time;
            Ok(())
        }

        fn release_writes(&mut self, node: &Target) -> Result<(), AskError> {
            self.log.push(format!("release {}", node.id));
            let now = self.now;
            self.node(node).held = now..now;
            Ok(())
        }

        fn wait_for_replicas(
            &mut self,
            node: &Target,
            count: usize,
            time: Duration,
        ) -> Result<usize, AskError> {
            if self.goes_wrong(Fault::Stuck) {
                self.pass(time);
                return Ok(count - 1);
            }
            let end = self.node(node).held.start + DELAY;
            self.pass(end.saturating_sub(self.now).min(time));
            Ok(count)
        }

        fn take_over(&mut self, node: &Target, time: Duration) -> Result<(), AskError> {
            self.pass(millis(3));
            if self.goes_wrong(Fault::Refused) {
                return refused("ERR no");
            }
            if self.goes_wrong(Fault::NoLeader) {
                return refused("CLUSTERDOWN NOTLEADER");
            }
            if self.goes_wrong(Fault::Forgotten) {
                self.pass(time);
                return Err(Error::from(ErrorKind::TimedOut).into());
            }
            let Some(primary) = self.node(node).role.primary.clone() else {
                return refused("ERR You should send CLUSTER FAILOVER to a replica");
            };
            self.log.push(format!("{} takes over", node.id));
            self.before = self.roles();
            let is_cut_off = self.goes_wrong(Fault::CutOff);
            let now = self.now;
            for other in &mut self.nodes {
                other.hears_at = now + millis(40);
                if other.role.id == primary {
                    // The replica must have everything, and nobody may write any more.
                    let since = other.held.start + DELAY;
                    self.has_lost |= now < since || other.held.end <= now;
                    other.hears_at = now
                        + if is_cut_off {
                            Duration::MAX / 2
                        } else {
                            millis(170)
                        };
                }
                if other.role.id == node.id {
                    (other.role.primary, other.role.slots) = (None, "slots".to_owned());
                } else if other.role.id == primary || other.role.primary.as_ref() == Some(&primary)
                {
                    (other.role.primary, other.role.slots) = (Some(node.id.clone()), String::new());
                    other.copied_at = now + millis(3100);
                }
            }
            if self.goes_wrong(Fault::NoAnswer) {
                self.pass(millis(60));
                return Err(Error::from(ErrorKind::ConnectionReset).into());
            }
            Ok(())
        }

        fn now(&self) -> Monotonic {
            Monotonic::from_since_origin(self.now)
        }

        fn sleep(&mut self, time: Duration) {
            self.pass(time);
        }
    }

    const LIMITS: Limits = Limits {
        most_missing: 0,
        last_changes: Duration::from_secs(20),
        least_hold: Duration::ZERO,
        looks: 100,
    };

    /// An upgrade of the cluster `text` to the version 2.
    fn roll(text: &str) -> Roll<Made> {
        let world = Made::new(text);
        let nodes = world.roles().into_iter().map(|role| Target {
            id: role.id,
            resp_addr: role.address,
            auth: None,
            ssh_target: String::new(),
            upgrade_source: String::new(),
        });
        let nodes = nodes.collect();
        Roll::new(world, nodes, "v2", LIMITS)
    }

    /// Run it. Returns what it has told, and why it has stopped.
    fn run(roll: &mut Roll<Made>) -> (Vec<String>, Option<String>) {
        let mut told = Vec::new();
        let result = roll.run(&mut |line| told.push(line.to_owned()));
        (told, result.err().map(|error| error.to_string()))
    }

    /// Two primaries with a replica each, and a node that only votes.
    const FIVE: &str = "a has slots, b copies c, c has slots, d copies a, e votes";

    fn assert_is_done(roll: &Roll<Made>) {
        let nodes = &roll.world.nodes;
        assert!(nodes.iter().all(|node| node.version == "2"));
        let now = roll.world.now;
        assert!(
            nodes.iter().all(|node| node.held.end <= now),
            "nobody waits"
        );
        assert!(!roll.world.has_lost);
    }

    #[test]
    fn all_nodes_are_upgraded_and_nothing_is_lost() {
        let mut roll = roll(FIVE);
        assert_eq!(run(&mut roll).1, None);
        assert_is_done(&roll);
        let done = roll.world.log.join(", ");
        assert_eq!(
            done,
            "upgrade e, upgrade b, upgrade d, hold a, d takes over, release a, upgrade a, \
             hold c, b takes over, release c, upgrade c"
        );
        // There is nothing left to do.
        assert_eq!(run(&mut roll), (vec![], None));
        assert_eq!(roll.world.log.join(", "), done);
    }

    #[test]
    fn it_tells_what_it_does_and_what_it_waits_for() {
        let mut roll = roll("a has slots, b copies a");
        let steps = roll.preview().unwrap();
        assert!(roll.world.log.is_empty(), "this was only a preview");
        let (told, error) = run(&mut roll);
        assert_eq!(error, None);
        assert_eq!(
            told,
            [
                "upgrade b (now 1)",
                "wait until b has everything from a",
                "let b take the place of a",
                "wait until a has everything from b",
                "upgrade a (now 1)",
                "wait until a has everything from b",
            ]
        );
        let steps: Vec<String> = steps.iter().map(Step::to_string).collect();
        assert_eq!(steps, told);
    }

    #[test]
    fn after_a_mishap_it_goes_on_where_it_was() {
        let not_replaced = "the replica d has not taken the place of its primary a: ";
        for (fault, error) in [
            (
                Fault::NotInstalled,
                "the upgrade of the node e has failed: no space left",
            ),
            (
                Fault::WrongVersion,
                "after its upgrade the node e has the version 1.5, and not 2",
            ),
            (Fault::NotHeld, "its writes cannot be held (ERR no)"),
            (Fault::Stuck, "the last changes have not arrived within 20s"),
            (Fault::Refused, "ERR no"),
        ] {
            let mut roll = roll(FIVE);
            roll.world.fault = Some(fault);
            let is_failover = !error.contains("the node e");
            let error = if is_failover {
                format!("{not_replaced}{error}")
            } else {
                error.to_owned()
            };
            assert_eq!(run(&mut roll).1, Some(error));
            if is_failover {
                assert_eq!(roll.world.log.last().unwrap(), "release a", "{fault:?}");
            }
            assert_eq!(run(&mut roll).1, None, "{fault:?}");
            assert_is_done(&roll);
        }
    }

    #[test]
    fn without_a_clear_answer_the_old_primary_shows_what_has_happened() {
        for fault in [Fault::NoLeader, Fault::Forgotten, Fault::NoAnswer] {
            let mut roll = roll(FIVE);
            roll.world.fault = Some(fault);
            let (_, error) = run(&mut roll);
            if fault == Fault::Forgotten {
                // It took so long that there was no time for another attempt. The clients had to wait as long,
                // because it might have happened after all.
                let start = "the replica d was told to take the place of its primary a, but a does not say that this \
                             has happened: d says timed out. ";
                assert!(error.unwrap().starts_with(start));
                let hold = roll.world.nodes[0].held.clone();
                assert_eq!(hold.end.saturating_sub(hold.start), Duration::from_secs(35));
                assert_eq!(roll.world.log.last().unwrap(), "hold a");
                assert_eq!(run(&mut roll).1, None);
            } else {
                assert_eq!(error, None, "{fault:?}");
            }
            assert_is_done(&roll);
        }

        let mut roll = roll(FIVE);
        roll.world.fault = Some(Fault::CutOff);
        let error = run(&mut roll).1.unwrap();
        assert!(
            error.contains("this has happened: it is a primary there. "),
            "{error}"
        );
        assert_eq!(roll.world.log.last().unwrap(), "d takes over");
    }

    #[test]
    fn nothing_is_touched_if_something_is_wrong_from_the_start() {
        let says = |text: &str, change: fn(&mut Roll<Made>), start: &str| {
            let mut roll = roll(text);
            change(&mut roll);
            let preview = roll.preview().unwrap_err().to_string();
            let (told, error) = run(&mut roll);
            assert_eq!((told, error.as_ref()), (vec![], Some(&preview)));
            assert!(preview.starts_with(start), "{preview}");
            assert!(roll.world.log.is_empty());
        };
        let alone = "the primary c has no replica that can take its place meanwhile. ";
        says("a has slots, b copies a, c has slots", |_| (), alone);
        says(
            FIVE,
            |roll| roll.world.nodes[1].starts_at = Duration::MAX,
            "the node b does not say how the cluster is: connection refused",
        );
        says(
            FIVE,
            |roll| roll.nodes[1].resp_addr = "c:1".to_owned(),
            "c:1 is not the node b, as the inventory says, but c",
        );
        says(
            FIVE,
            |roll| _ = roll.nodes.pop(),
            "the cluster has the nodes a, b, c, d, e, but the inventory has a, b, c, d",
        );
        says(
            FIVE,
            |roll| roll.world.nodes[3].protocol = None,
            "the version 1 of the node d copies data in another way (protocol unknown, not 1). ",
        );
        says(
            FIVE,
            |roll| roll.world.nodes[4].protocol = Some(7),
            "the version 1 of the node e copies data in another way (protocol 7, not 1). ",
        );
    }

    #[test]
    fn it_does_not_wait_for_ever() {
        let mut roll = roll("a has slots, b copies a");
        let start = roll.world.now;
        roll.world.nodes[1].copied_at = Duration::MAX;
        let (told, error) = run(&mut roll);
        assert_eq!(told, ["wait until b has everything from a"]);
        let end = "The last thing to do was: wait until b has everything from a";
        assert!(error.unwrap().ends_with(end));
        let waited = roll.world.now.saturating_sub(start);
        assert!(waited >= Duration::from_secs(50) && waited < Duration::from_secs(51));
        assert!(roll.world.log.is_empty());

        // Nor while the nodes do not see the same cluster. A preview does not wait at all.
        roll.world.before = roll.world.roles();
        roll.world.before[1].primary = None;
        roll.world.nodes[1].hears_at = Duration::MAX;
        let why = "wait until a and b see the same cluster";
        let preview = roll.preview().unwrap_err().to_string();
        assert_eq!(preview, format!("this is not possible now: {why}"));
        let (told, error) = run(&mut roll);
        assert_eq!(told, [why]);
        assert!(error.unwrap().ends_with(why));
        // Or if one has stopped.
        roll.world.nodes[0].starts_at = Duration::MAX;
        assert_eq!(
            run(&mut roll).0,
            ["wait until a answers (connection refused)"]
        );
    }
}
