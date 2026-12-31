// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the Helm chart (`deploy/helm/ironcache`) makes of its values: does the server take the configuration, and does it
//! say who has which slots and who copies whom?
//!
//! Only `helm` can render the chart. GitHub's machines have it. Elsewhere these tests do nothing without it.

#![allow(clippy::print_stderr)] // Says why a test was skipped.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use toml::{Table, Value};

const CHART: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../deploy/helm/ironcache");

const FOR_K3S: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../deploy/helm/ironcache/values-k3s.yaml"
);

fn has_helm() -> bool {
    let version = Command::new("helm").arg("version").output();
    let has_it = version.is_ok_and(|output| output.status.success());
    let is_on_github = std::env::var_os("GITHUB_ACTIONS").is_some();
    assert!(has_it || !is_on_github, "there is no helm any more");
    if !has_it {
        eprintln!("skipped: there is no helm");
    }
    has_it
}

/// Everything that the chart renders with these options, or why it does not.
fn render(options: &[&str]) -> Result<String, String> {
    let mut helm = Command::new("helm");
    helm.args(["template", "ic", CHART, "--set", "clusterSecret.value=x"]);
    let output = helm.args(options).output().unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    if output.status.success() {
        Ok(text(output.stdout))
    } else {
        Err(text(output.stderr))
    }
}

/// The file with this name in the ConfigMap.
fn file(rendered: &str, name: &str) -> String {
    let begins = format!("\n  {name}: |\n");
    let (_, lines) = rendered.split_once(&begins).unwrap();
    let lines = lines.lines();
    let its = lines.take_while(|line| line.is_empty() || line.starts_with("    "));
    let its: Vec<&str> = its.map(|line| line.get(4..).unwrap_or("")).collect();
    its.join("\n")
}

/// A folder of its own for each test.
fn folder(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("ic-chart-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The configuration of the pod with this number. The script of the init container writes it, and it does so here as well,
/// only in another folder. Then the server has to take it.
fn configuration(rendered: &str, pod: usize, dir: &Path) -> Table {
    let base = dir.join("base.toml");
    let done = dir.join(format!("{pod}.toml"));
    std::fs::write(&base, file(rendered, "ironcache.base.toml")).unwrap();
    let script = file(rendered, "stamp-identity.sh")
        .replace("/config/ironcache.base.toml", base.to_str().unwrap())
        .replace("/run/ironcache/ironcache.toml", done.to_str().unwrap());
    let mut shell = Command::new("sh");
    shell.args(["-c", &script]);
    shell.env("HOSTNAME", format!("ic-ironcache-{pod}"));
    assert!(shell.output().unwrap().status.success(), "{script}");

    let mut server = Command::new(env!("CARGO_BIN_EXE_ironcache"));
    let checked = server.arg("check").arg("--config").arg(&done).output();
    let checked = checked.unwrap();
    let written = std::fs::read_to_string(&done).unwrap();
    let says = String::from_utf8_lossy(&checked.stderr);
    assert!(checked.status.success(), "{says}\n{written}");
    written.parse().unwrap()
}

fn text<'a>(table: &'a Table, key: &str) -> &'a str {
    table[key].as_str().unwrap()
}

fn topology(config: &Table) -> Vec<&Table> {
    let nodes = config["cluster_topology"]["nodes"].as_array().unwrap();
    nodes.iter().map(|node| node.as_table().unwrap()).collect()
}

/// Which slots the nodes have, and whom they copy.
fn view(topology: &[&Table]) -> String {
    let number_of = |id: &Value| {
        let is_it = |node: &&Table| node["id"] == *id;
        topology.iter().position(is_it).unwrap()
    };
    let one = |(number, node): (usize, &&Table)| {
        let slots = node["slots"].as_array().unwrap();
        match (slots.as_slice(), node.get("replica_of")) {
            ([run], None) => format!("{number} has {}-{}", run[0], run[1]),
            ([], Some(primary)) => format!("{number} copies {}", number_of(primary)),
            other => panic!("node {number}: {other:?}"),
        }
    };
    let all: Vec<String> = topology.iter().enumerate().map(one).collect();
    all.join(", ")
}

/// Values, and what becomes of them.
const CLUSTERS: &[(&str, &str)] = &[
    (
        "replicas=3",
        "0 has 0-5460, 1 has 5461-10921, 2 has 10922-16383",
    ),
    (
        "replicas=5",
        "0 has 0-3275, 1 has 3276-6552, 2 has 6553-9829, 3 has 9830-13106, 4 has 13107-16383",
    ),
    (
        "replicas=6,cluster.replicasPerPrimary=1,image.tag=2026.1224.1",
        "0 has 0-5460, 1 has 5461-10921, 2 has 10922-16383, 3 copies 0, 4 copies 1, 5 copies 2",
    ),
    (
        "replicas=6,cluster.replicasPerPrimary=2,cluster.minReplicasToWrite=2,image.tag=2026.1224.1",
        "0 has 0-8191, 1 has 8192-16383, 2 copies 0, 3 copies 1, 4 copies 0, 5 copies 1",
    ),
    (
        "replicas=3,cluster.replicasPerPrimary=2,image.tag=2026.1224.1",
        "0 has 0-16383, 1 copies 0, 2 copies 0",
    ),
];

#[test]
fn the_nodes_of_a_cluster_have_what_the_values_say() {
    if !has_helm() {
        return;
    }
    let dir = folder("cluster");
    for (values, expected) in CLUSTERS {
        let rendered = render(&["--set", values]).unwrap();
        let first = configuration(&rendered, 0, &dir);
        let nodes = topology(&first);
        assert_eq!(view(&nodes), *expected, "{values}");
        let ids: BTreeSet<&str> = nodes.iter().map(|node| text(node, "id")).collect();
        assert_eq!(ids.len(), nodes.len(), "{values}");
        for (pod, node) in nodes.iter().enumerate() {
            let its = configuration(&rendered, pod, &dir);
            assert_eq!(its["cluster_announce_id"], node["id"], "{values}: {pod}");
            assert_eq!(its["cluster_topology"], first["cluster_topology"]);
            assert_eq!(its["port"], node["port"]);
            let name = format!("ic-ironcache-{pod}.ic-ironcache-headless.");
            assert!(text(node, "host").starts_with(&name), "{node}");
        }
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn the_server_takes_what_other_values_make() {
    if !has_helm() {
        return;
    }
    let dir = folder("others");
    // The example from the comment in values.yaml.
    let own = "extraConfig=maxmemory = \"1536mb\"\nmaxmemory_policy = \"allkeys-lru\"\n";
    let cluster = render(&["--set", "persistence.enabled=false", "--set", own]).unwrap();
    let config = configuration(&cluster, 2, &dir);
    assert_eq!(text(&config, "maxmemory"), "1536mb");
    assert_eq!(topology(&config).len(), 3);
    assert!(!config.contains_key("save_interval_secs"));

    let single = render(&["-f", FOR_K3S, "--set", own]).unwrap();
    let config = configuration(&single, 0, &dir);
    assert_eq!(text(&config, "maxmemory"), "1536mb");
    assert_eq!(config["save_interval_secs"], Value::Integer(900));
    assert!(config.keys().all(|key| !key.starts_with("cluster")));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Replicas that would never be there, or never take over, are refused, and the reason is one of these.
#[test]
fn replicas_that_can_not_work_are_refused() {
    let one_each = "cluster.replicasPerPrimary=1";
    let new = "image.tag=2026.1224.1";
    let refused = [
        (vec!["replicas=5", one_each, new], "a multiple of 2"),
        (vec!["replicas=2", one_each, new], "replicas=3 or more"),
        (vec!["replicas=6", one_each, "image.tag=0.1.0"], "0.1.0"),
        (
            vec!["replicas=6", one_each, new, "cluster.enabled=false"],
            "cluster.enabled=true",
        ),
        (
            vec!["replicas=6", one_each, new, "cluster.minReplicasToWrite=2"],
            "refuse every write",
        ),
        (vec!["cluster.replicasPerPrimary=-1"], "replicasPerPrimary"),
    ];
    if !has_helm() {
        return;
    }
    for (values, why) in refused {
        let values = values.join(",");
        let said = render(&["--set", &values]).unwrap_err();
        assert!(said.contains(why), "{values}: {said}");
    }
    // The same with replicas that can work.
    render(&["--set", &["replicas=6", one_each, new].join(",")]).unwrap();
}
