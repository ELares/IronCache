// SPDX-License-Identifier: MIT OR Apache-2.0
//! What the Helm chart (`deploy/helm/ironcache`) makes of its values: does the server take the configuration, and does it
//! say who has which slots and who copies whom? And does Kubernetes let the chart change what is there already?
//!
//! Only `helm` can render the chart. GitHub's machines have it. Elsewhere these tests do nothing without it.

#![allow(clippy::print_stderr)] // Says why a test was skipped.

use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, BufReader, Write as _};
use std::net::{TcpListener, TcpStream};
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
    render_that(Path::new(CHART), options)
}

/// The same for a chart in another folder.
fn render_that(chart: &Path, options: &[&str]) -> Result<String, String> {
    let mut helm = Command::new("helm");
    helm.args(["template", "ic"]).arg(chart);
    helm.args(["--set", "clusterSecret.value=x"]);
    // It must never ask a real cluster, and has nothing to remember.
    helm.env("KUBECONFIG", "/dev/null")
        .env("KUBECACHEDIR", "/dev/null");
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

/// What is rendered, without the labels of the objects themselves.
fn without_labels(rendered: &str) -> String {
    let mut is_label = false;
    let mut kept = String::new();
    for line in rendered.lines() {
        is_label = line == "  labels:" || is_label && line.starts_with("    ");
        if !is_label {
            kept.push_str(line);
            kept.push('\n');
        }
    }
    kept
}

/// A new version of the chart must not restart pods that are the same as before. And if it changed the volumes, Kubernetes
/// would refuse it.
#[test]
fn another_version_of_the_chart_only_has_other_labels() {
    if !has_helm() {
        return;
    }
    let dir = folder("version");
    let mut copy = Command::new("cp");
    let copied = copy.arg("-R").arg(CHART).arg(&dir).status();
    assert!(copied.unwrap().success());
    let newer = dir.join("ironcache");
    let about = std::fs::read_to_string(newer.join("Chart.yaml")).unwrap();
    let (before, after) = about.split_once("\nversion: ").unwrap();
    let (_, after) = after.split_once('\n').unwrap();
    let about = format!("{before}\nversion: 99.0.0\n{after}");
    std::fs::write(newer.join("Chart.yaml"), about).unwrap();

    let everything = "console.enabled=true,networkPolicy.enabled=true,metrics.serviceMonitor.enabled=true,\
                      metrics.prometheusRule.enabled=true,metrics.grafanaDashboard.enabled=true";
    for options in [["--set", everything], ["-f", FOR_K3S]] {
        let now = render(&options).unwrap();
        let later = render_that(&newer, &options).unwrap();
        assert!(later.contains("\n    helm.sh/chart: ironcache-99.0.0\n"));
        assert_eq!(without_labels(&now), without_labels(&later));
    }
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The StatefulSet of a release that is there already. Without the name of the release in it, Helm takes it for somebody else's.
fn installed(chart: &str, spec: &Json) -> Json {
    let labels = json!({"app.kubernetes.io/managed-by": "Helm", "helm.sh/chart": chart});
    let release =
        json!({"meta.helm.sh/release-name": "ic", "meta.helm.sh/release-namespace": "default"});
    let about = json!({"name": "ic-ironcache", "labels": labels, "annotations": release});
    json!({"apiVersion": "apps/v1", "kind": "StatefulSet", "metadata": about, "spec": spec})
}

/// Kubernetes, as far as `helm` asks it before it changes anything. There is nothing in it but this StatefulSet.
fn kubernetes(version: &str, running: Option<Json>) -> String {
    let kinds = |group: &str, kinds: &[(&str, &str)]| {
        let one = |&(name, kind): &(&str, &str)| json!({"name": name, "kind": kind, "singularName": "", "namespaced": true, "verbs": ["get"]});
        let kinds: Vec<Json> = kinds.iter().map(one).collect();
        json!({"kind": "APIResourceList", "groupVersion": group, "resources": kinds})
    };
    let group = |name: &str| {
        let version = json!({"groupVersion": format!("{name}/v1"), "version": "v1"});
        json!({"name": name, "versions": [version], "preferredVersion": version})
    };
    let core = [
        ("secrets", "Secret"),
        ("configmaps", "ConfigMap"),
        ("services", "Service"),
    ];
    let minor = version.split('.').nth(1);
    let mut answers = BTreeMap::from([
        (
            "/version",
            json!({"major": "1", "minor": minor, "gitVersion": format!("v{version}")}),
        ),
        ("/api", json!({"kind": "APIVersions", "versions": ["v1"]})),
        (
            "/apis",
            json!({"kind": "APIGroupList", "groups": [group("apps"), group("policy")]}),
        ),
        ("/api/v1", kinds("v1", &core)),
        (
            "/apis/apps/v1",
            kinds("apps/v1", &[("statefulsets", "StatefulSet")]),
        ),
        (
            "/apis/policy/v1",
            kinds(
                "policy/v1",
                &[("poddisruptionbudgets", "PodDisruptionBudget")],
            ),
        ),
    ]);
    if let Some(running) = running {
        answers.insert(
            "/apis/apps/v1/namespaces/default/statefulsets/ic-ironcache",
            running,
        );
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
        for client in listener.incoming() {
            answer(&client.unwrap(), &answers);
        }
    });
    address
}

fn answer(mut client: &TcpStream, answers: &BTreeMap<&str, Json>) {
    let mut lines = BufReader::new(client).lines().map(Result::unwrap);
    let request = lines.next().unwrap();
    assert!(lines.any(|line| line.is_empty()));
    let path = request.split([' ', '?']).nth(1).unwrap();
    let (status, body) = match answers.get(path) {
        Some(body) => ("200 OK", body.to_string()),
        None => (
            "404 Not Found",
            json!({"kind": "Status", "status": "Failure", "reason": "NotFound", "code": 404})
                .to_string(),
        ),
    };
    let head = format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nConnection: close");
    write!(
        client,
        "{head}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .unwrap();
}

/// What the chart renders if this StatefulSet is there already, in this version of Kubernetes.
fn upgrade(version: &str, running: Option<Json>, values: &str) -> Result<String, String> {
    let address = kubernetes(version, running);
    let at = ["--kube-apiserver", &address, "--kube-version", version];
    let looks = ["--dry-run=server", "--disable-openapi-validation"];
    render(&[&looks[..], &at, &["--set", values]].concat())
}

/// The labels of the volumes, and how many old revisions Kubernetes is to remember.
fn labels_and_history(rendered: &str) -> (String, String) {
    let after = |text: &str| rendered.split_once(text).unwrap().1;
    let volumes =
        after("\n  volumeClaimTemplates:\n    - metadata:\n        name: data\n        labels:\n");
    let labels = volumes.lines().take_while(|line| *line != "      spec:");
    let labels: Vec<&str> = labels.map(str::trim).collect();
    let history = after("\n  revisionHistoryLimit: ").lines().next();
    (labels.join(", "), history.unwrap().to_owned())
}

/// Kubernetes never lets the volumes change, and before 1.33 not the number of old revisions either. The chart of 0.1.0 said
/// nothing about these revisions (then it is 10), and named its own version in the labels of the volumes.
#[test]
fn what_kubernetes_never_changes_stays_as_it_is() {
    if !has_helm() {
        return;
    }
    let own = "app.kubernetes.io/instance: ic, app.kubernetes.io/name: ironcache";
    let earlier = "app.kubernetes.io/instance: ic, app.kubernetes.io/managed-by: Helm, \
                   app.kubernetes.io/name: ironcache, helm.sh/chart: ironcache-0.2.0";
    let labels = json!({
        "app.kubernetes.io/instance": "ic",
        "app.kubernetes.io/managed-by": "Helm",
        "app.kubernetes.io/name": "ironcache",
        "helm.sh/chart": "ironcache-0.2.0",
    });
    let volumes = json!([{"metadata": {"name": "data", "labels": labels}}]);
    let from_010 = json!({"revisionHistoryLimit": 10, "volumeClaimTemplates": volumes});
    let from_010 = installed("ironcache-0.2.0", &from_010);
    let without_volumes = installed("ironcache-0.2.0", &json!({"revisionHistoryLimit": 10}));
    for (version, running, labels, history) in [
        ("1.32.9", Some(from_010.clone()), earlier, "10"),
        ("1.33.0", Some(from_010), earlier, "3"),
        ("1.32.9", Some(without_volumes), own, "10"),
        ("1.32.9", None, own, "3"),
        ("1.33.0", None, own, "3"),
    ] {
        let what = format!("{version}: {running:?}");
        let rendered = upgrade(version, running, "replicas=3").unwrap();
        let expected = (labels.to_owned(), history.to_owned());
        assert_eq!(labels_and_history(&rendered), expected, "{what}");
    }
}

/// The nodes of 0.1.0 do not talk to later ones, so they can't be replaced one after the other. And what it saves when it is
/// stopped can be incomplete, so somebody has to save before, also in a single server.
#[test]
fn the_first_release_has_to_stop_before_it_gets_a_later_one() {
    if !has_helm() {
        return;
    }
    let (first, later) = ("ironcache-0.2.0", "ironcache-0.4.0");
    let new = "image.tag=2026.1224.1";
    let single = "image.tag=2026.1224.1,replicas=1,cluster.enabled=false";
    for (chart, tag, nodes, values, has_to_stop) in [
        (first, "latest", 3, new, true),
        (first, "0.1.0", 3, new, true),
        (later, "0.1.0", 3, new, true),
        (later, "v0.1.0@sha256:0123", 3, new, true),
        (first, "latest", 1, single, true),
        // It has stopped.
        (first, "latest", 0, new, false),
        (later, "0.1.0", 0, new, false),
        (first, "latest", 0, single, false),
        // It is the same release.
        (first, "latest", 3, "image.tag=0.1.0", false),
        (first, "latest", 3, "image.tag=latest", false),
        (later, "0.1.0", 3, "image.tag=0.1.0@sha256:0123", false),
        // It is a later one. In other charts "latest" can be anything.
        (later, "2026.1224.1", 3, "image.tag=2026.1231.1", false),
        (later, "10.1.0", 3, new, false),
        (later, "latest", 3, new, false),
    ] {
        let containers =
            json!([{"name": "ironcache", "image": format!("ghcr.io/elares/ironcache:{tag}")}]);
        let template = json!({"spec": {"containers": containers}});
        let running = installed(chart, &json!({"replicas": nodes, "template": template}));
        let rendered = upgrade("1.33.0", Some(running), values);
        let what = format!("{nodes} nodes with {chart} and {tag}, then {values}");
        match rendered {
            Ok(_) => assert!(!has_to_stop, "{what}"),
            Err(why) => {
                assert!(has_to_stop, "{what}: {why}");
                let says = "kubectl -n default scale statefulset ic-ironcache --replicas=0";
                assert!(why.contains(says), "{what}: {why}");
            }
        }
    }
}
