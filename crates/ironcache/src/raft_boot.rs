// SPDX-License-Identifier: MIT OR Apache-2.0
//! Raft-governance boot wiring (HA-4c): stand up the per-node Raft control plane that
//! GOVERNS the shared `Arc<SlotMap>` when `cluster_mode == Raft`.
//!
//! This module is reached ONLY from the raft-mode branch of [`crate::serve::run_server`]; the
//! DEFAULT (`cluster_mode == Static`) path never calls it, so a static node pays ZERO new cost
//! and is byte-unchanged. It performs the four steps the HA-4c design calls for:
//!
//! 1. Derive the voters to begin with + peer cluster-bus addresses from `cluster_topology`: each
//!    topology node's string id maps to a stable `NodeId(u64)` (the top 64 bits of the
//!    id), and its cluster-bus address is its advertised `host:bus_port(port)`
//!    (the same `+10000` offset `CLUSTER NODES` already reports as the gossip `@cport`).
//! 2. Take the [`ConfigSm`] of the caller, over ONE shared `Arc<SlotMap>` seeded
//!    `empty_self(self_id, bind, port)` (a fresh cluster-enabled node owning zero slots, exactly
//!    like the slice-3 no-topology boot). This Arc is BOTH `ctx.cluster` (so routing + the CLUSTER
//!    projection read committed state with NO change to those readers) AND the [`ConfigSm`]'s map
//!    (which applies committed entries into it, as soon as this node may act on them:
//!    [`ConfigSm::held_back`]). The control-plane task is the sole writer; the shards read
//!    concurrently.
//! 3. Build the engine ([`RaftNode`]) with [`FileStorage`] (durable, fsync-backed), the
//!    [`ConfigSm`] over the shared map, the voters to begin with, and the peer bus-address map.
//! 4. Spawn a DEDICATED OS thread with its own current-thread tokio runtime + `LocalSet`
//!    running [`RaftClusterBusNode::run`] + [`run_listener_secure`] (mirroring the per-shard
//!    bootstrap and the HA-4a loopback proof), and hand a [`RaftHandle`] back to the caller to
//!    place in `ServerContext`.
//!
//! The control-plane thread is `!Send` (the engine + `PeerConn`s are shard-local), exactly the
//! shared-nothing shape the rest of the runtime uses (ADR-0002). All time / randomness it needs
//! is read through the `SystemEnv` seam INSIDE the adapter (ADR-0003); this module reads none.
//!
//! NODE-ID SCHEME / FRESH-CLUSTER-ONLY POSTURE (F1): a `NodeId` is derived from the announce id's
//! TOP 64 bits ([`node_id_from_announce`]), which is STABLE independent of a node's position in the
//! topology -- a requirement for runtime `CLUSTER MEET` (a joiner and the leader must agree on the
//! `NodeId` from the announce id alone). An EARLIER build derived the `NodeId` from a node's
//! id-SORTED position instead. These two schemes are INCOMPATIBLE: an in-place upgrade onto a node
//! that already persisted committed Raft state (`<data_dir>/ironcache-raft-<port>.log` + its `.cfg`
//! baseline) under the old scheme would, on restart, recompute ids that no longer match the
//! persisted committed config -- the node would not be in its OWN committed voter set, causing
//! permanent quorum loss / a silent split brain. To make that impossible, raft-mode is
//! FRESH-CLUSTER-ONLY across the scheme change: [`scheme_mismatch_error`] detects the mismatch at
//! boot (the recovered committed config is non-empty yet DISJOINT from the topology-derived id set)
//! and REFUSES to boot with an actionable error. An operator upgrading an existing cluster must
//! start fresh (remove the log + sidecars) or migrate the persisted state.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use ironcache_clusterbus::{ClusterSecurity, PeerEndpoint};
use ironcache_config::{ClusterMode, ClusterTopology, Config, TlsMode};
use ironcache_env::SystemEnv;
use ironcache_raft::{NodeId, RaftConfig, RaftNode, RaftStorage};
use ironcache_raft_net::{
    Address, ConfigSm, FileStorage, IsAtWork, NodeHandle, RaftClusterBusNode, RaftHandle,
    run_listener_secure,
};
use ironcache_runtime::tokio_rt::bind_exclusive_std;
use ironcache_runtime::{Judgement, TokioRuntime, judge_cluster_certificate};

pub use ironcache_clusterbus::bus_port;

/// The durable Raft-log path for a node, keyed by its cluster-bus `port` so co-located nodes do
/// not share a log. When `data_dir` is `Some`, the log lives at
/// `<data_dir>/ironcache-raft-<port>.log` (durable across a reboot that clears the OS temp dir).
/// When `None` (the default), it lives at `<temp>/ironcache-raft-<port>.log`, the byte-unchanged
/// pre-existing behavior. This is a PURE function (it computes a path, it does NOT create the
/// directory or touch the file); the caller creates the `data_dir` directory beside opening the
/// storage so an IO error degrades safely. Reading the OS temp dir is allowed by the determinism
/// invariant (which forbids only clocks/entropy, not path reads).
#[must_use]
pub fn raft_log_path(data_dir: Option<&Path>, port: u16) -> PathBuf {
    let file = format!("ironcache-raft-{port}.log");
    match data_dir {
        Some(dir) => dir.join(file),
        None => std::env::temp_dir().join(file),
    }
}

/// A FATAL raft-mode boot error: a condition under which a node must REFUSE to boot rather than
/// silently join (or split-brain) the cluster (F1, the node-id-scheme guard), or run without being
/// a part of it: its port is in use, or it can't open its log. The control-plane
/// thread surfaces it back over the handle channel; `spawn_control_plane*` turn it into an
/// `Err(BootError)` so `run_server` aborts boot with a clear, actionable operator message.
#[derive(Debug)]
pub struct BootError(pub String);

impl std::fmt::Display for BootError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for BootError {}

/// What the control-plane thread hands back to the spawning thread: either the live `NodeHandle`
/// (boot proceeded) or a [`BootError`] (a fatal pre-flight refusal, e.g. the F1 node-id-scheme
/// mismatch detected after recovering the persisted config).
type BootResult = Result<NodeHandle, BootError>;

/// Derive a stable `NodeId(u64)` DETERMINISTICALLY from a node's 40-hex announce id
/// (HA-prod-membership). The engine's `NodeId` is a `u64`; the cluster's node identity is the
/// 40-hex string. This maps the latter to the former by parsing the FIRST 16 hex digits (the high
/// 64 bits) of the id as a `u64`. Announce ids are 160 bits of entropy, so the top 64 bits collide
/// with negligible probability for any real cluster; the mapping is a PURE function of the id
/// alone, so EVERY node computes the SAME `NodeId` for a given announce id WITHOUT needing the full
/// membership list -- which is exactly the property a RUNTIME join needs (the leader proposing
/// `AddLearner(id)` and the joining node stamping its own `RAFTMSG` `from`-id must agree on the
/// `NodeId`, and they do because both derive it from the same announce id). A non-hex / short id
/// (defensive: `Config::validate` already rejects a malformed announce id) falls back to a length-
/// salted hash so it is still deterministic and total.
#[must_use]
pub fn node_id_from_announce(id: &str) -> NodeId {
    // DELEGATE to the single source of truth in `ironcache-raft-net` (the `NodeId` owner): the same
    // mapping the leader-hint resolution re-derives over the slot-map's announce ids, so a leader
    // recognized as `NodeId(v)` resolves back to the announce id whose first 16 hex digits are `v`.
    ironcache_raft_net::node_id_from_announce(id)
}

/// Map the topology's string ids to stable `NodeId(u64)`s via [`node_id_from_announce`] (HA-4c +
/// HA-prod-membership). DERIVING each `NodeId` from the announce id ALONE (not from the node's
/// position in the topology) is what makes a RUNTIME join consistent: a node added later via
/// `CLUSTER MEET` -- which is NOT in this topology -- still gets the same `NodeId` on every node,
/// because the leader and the joining node both derive it from the same announce id. The pre-3d
/// boot is unaffected in BEHAVIOR (every topology node still maps to one stable `NodeId`, the
/// voter set is still the same SET); only the specific integer changes from a sorted-position
/// index to an id-derived value, which no consumer depends on (the serve layer + the acceptance
/// tests address nodes by their 40-hex string id over the wire, never by the raw `NodeId`).
fn node_id_map(topo: &ClusterTopology) -> BTreeMap<String, NodeId> {
    topo.nodes
        .iter()
        .map(|n| (n.id.clone(), node_id_from_announce(&n.id)))
        .collect()
}

/// Build the optional intra-cluster transport SECURITY (PROD-3) from the resolved config: the TLS
/// connector (dial side, verifying the peer against the optional cluster CA) + the TLS acceptor
/// (listener side, presenting the cluster cert/key) + the shared secret bytes. The SAME handle is
/// cloned onto the control-plane node (the dial) and the RAFTMSG listener (the accept), and reused
/// by the replication transport.
///
/// Returns:
/// * `Ok(None)` when neither TLS nor a secret is configured (the default plaintext bus, byte-
///   unchanged): the bus + repl take the pre-PROD-3 path with no handshake.
/// * `Ok(Some(_))` when TLS and/or a secret is configured (validated readable + consistent by
///   `Config::validate`, so the PEM loads here should succeed).
///
/// # Errors
///
/// Returns [`BootError`] if a configured cert/key/CA PEM cannot be loaded into a rustls config
/// (a corrupt PEM that passed the cheap readability pre-flight but rustls rejects). Mirrors the
/// client-listener TLS boot, which also fails boot loudly on a bad cert rather than starting a
/// listener that rejects every peer.
///
/// The connections over which nodes copy each other's data ([`crate::replication`]) are protected in the same way as the
/// bus, from the same `cluster_tls`/`cluster_secret`/cert/key/CA config.
pub fn build_cluster_security(config: &Config) -> Result<Option<ClusterSecurity>, BootError> {
    let tls_on = config.cluster_tls == TlsMode::On;
    let secret = config
        .cluster_secret
        .as_ref()
        .map(|s| s.as_bytes().to_vec());
    // Nothing configured -> the plaintext bus, byte-unchanged. (Config::validate already rejected an
    // empty secret and a CA-without-TLS, so we never reach here with a degenerate config.)
    if !tls_on && secret.is_none() {
        return Ok(None);
    }
    let (connector, acceptor) = if tls_on {
        // Config::validate proved cert + key are set + readable when cluster_tls = on.
        let cert = config
            .cluster_tls_cert_path
            .as_ref()
            .expect("Config::validate requires cluster_tls_cert_path when cluster_tls = on");
        let key = config
            .cluster_tls_key_path
            .as_ref()
            .expect("Config::validate requires cluster_tls_key_path when cluster_tls = on");
        // The acceptor (listener side) presents the cluster cert/key. Reuse the client-TLS builder.
        let acceptor =
            ironcache_runtime::build_acceptor(&cert.to_string_lossy(), &key.to_string_lossy())
                .map_err(|e| BootError(format!("cluster TLS acceptor build failed: {e}")))?;
        // The connector (dial side) verifies the peer cert against the cluster CA (required when TLS
        // is on -- Config::validate enforces it). The accept-any path is reachable only via the
        // explicit cluster_tls_insecure_skip_verify opt-out, which build_cluster_client_config gates +
        // warns about loudly.
        let ca = config
            .cluster_ca_path
            .as_ref()
            .map(|p| p.to_string_lossy().into_owned());
        let connector = ironcache_runtime::build_cluster_client_config(
            ca.as_deref(),
            config.cluster_tls_insecure_skip_verify,
        )
        .map_err(|e| BootError(format!("cluster TLS client config build failed: {e}")))?;
        (Some(connector), Some(acceptor))
    } else {
        // Secret-only (plaintext-but-authenticated) cluster: no TLS configs, just the secret.
        (None, None)
    };
    Ok(Some(ClusterSecurity::new(connector, acceptor, secret)))
}

/// Look at the certificate that this node shows the others as they do it. A node that none of them can reach would wait for
/// ever, and only the others would know why. If they refuse it, but not for good, the reason is returned.
///
/// # Errors
///
/// They always refuse this certificate, or something is wrong with one of the files.
pub fn check_own_certificate(config: &Config) -> Result<Option<String>, BootError> {
    let is_in_use = config.cluster_enabled
        && config.cluster_mode == ClusterMode::Raft
        && config.cluster_tls == TlsMode::On;
    let files = (&config.cluster_tls_cert_path, &config.cluster_ca_path);
    // Nodes without authorities take any certificate (`cluster_tls_insecure_skip_verify`).
    let (true, (Some(own), Some(authorities))) = (is_in_use, files) else {
        return Ok(None);
    };
    let own = own.to_string_lossy();
    let judgement = judge_cluster_certificate(&own, &authorities.to_string_lossy())
        .map_err(|e| BootError(format!("the files for cluster_tls: {e}")))?;
    let no_good = |why| {
        format!(
            "the certificate in cluster_tls_cert_path = '{own}' is no good for the other nodes: {why}"
        )
    };
    match judgement {
        Judgement::Good => Ok(None),
        Judgement::NotNow(why) => Ok(Some(no_good(why))),
        Judgement::Never(why) => Err(BootError(no_good(why))),
    }
}

/// Wire up the raft-mode control plane for THIS node. Called only from the raft-mode branch of
/// `run_server`; `cluster` is the shared map the caller will ALSO install as `ctx.cluster`.
///
/// `self_id` is this node's 40-hex announce id (already validated present in the topology by
/// `Config::validate`).
///
/// # Errors
///
/// Returns [`BootError`] when the port for the other nodes is in use, when the files for `cluster_tls` or the log can't
/// be read, and when this node has persisted Raft state whose committed voter/learner set
/// is DISJOINT from the voter set this build derives from `cluster_topology` (the F1 node-id-scheme
/// mismatch: an in-place upgrade across the sorted-position -> announce-id-derived `NodeId` change).
/// Raft-mode is FRESH-CLUSTER-ONLY across that change; the error tells the operator to start fresh
/// or migrate.
///
/// # Panics
///
/// Panics if `self_id` is not in the topology (a wiring bug: `Config::validate` already proved it
/// is present, so this is unreachable in the validated boot path).
pub fn spawn_control_plane(
    config: &Config,
    self_id: &str,
    state: ConfigSm,
    is_at_work: IsAtWork,
) -> Result<RaftHandle, BootError> {
    // If there is nothing in its log, it asks the other nodes of the topology first.
    spawn_control_plane_inner(config, self_id, state, is_at_work, false)
}

/// Boot the control plane for a node that is JOINING an already-formed cluster at runtime
/// (HA-prod-membership). If there is nothing in its log, it asks the others like any other node, but it never begins a
/// cluster with them. EVERY topology node is a peer, so the joiner can receive replication and reply. If it is new, it
/// learns that it is a member only when the leader's committed `AddLearner` (then `PromoteLearner`) entry replicates to it.
///
/// # Errors
///
/// Returns [`BootError`] under the same F1 node-id-scheme mismatch [`spawn_control_plane`]
/// documents (a previously-persisted node restarting under the new id scheme).
///
/// # Panics
///
/// Panics if `self_id` is not in the topology.
pub fn spawn_control_plane_joining(
    config: &Config,
    self_id: &str,
    state: ConfigSm,
    is_at_work: IsAtWork,
) -> Result<RaftHandle, BootError> {
    spawn_control_plane_inner(config, self_id, state, is_at_work, true)
}

/// The shared body of [`spawn_control_plane`] / [`spawn_control_plane_joining`]. In both cases the node is connected
/// to EVERY other node of its topology.
fn spawn_control_plane_inner(
    config: &Config,
    self_id: &str,
    state: ConfigSm,
    is_at_work: IsAtWork,
    joining: bool,
) -> Result<RaftHandle, BootError> {
    let topo = config
        .cluster_topology
        .as_ref()
        .expect("raft-mode boot requires a cluster_topology (Config::validate enforced it)");

    // (1) ids -> NodeId, the voter set, and this node's NodeId.
    let id_map = node_id_map(topo);
    let self_node_id = *id_map
        .get(self_id)
        .expect("self announce id must be present in the topology (validated at boot)");
    // The FULL set of node ids THIS BUILD derives from the topology under the CURRENT (announce-id)
    // scheme -- every topology node, INCLUDING self, regardless of `joining`. This is the reference
    // the F1 boot guard compares the persisted committed config against: a same-scheme restart keeps
    // its surviving ids inside this set (they overlap), while a scheme CHANGE makes the persisted set
    // fully disjoint from it.
    let topology_node_ids: BTreeSet<NodeId> = id_map.values().copied().collect();

    // (1b) Peer cluster-bus endpoints: every OTHER node id -> the [`PeerEndpoint`] (host +
    // ([`bus_port`])). (On a joining node this includes the existing voters, so it can
    // receive/reply replication.)
    //
    // K8S DNS / RESOLUTION POLICY: a peer endpoint is held as HOST + PORT, NOT a pre-resolved
    // `SocketAddr`, and is RESOLVED LAZILY at DIAL TIME (in `send_to_peer`). This is deliberate:
    //   * a peer whose DNS is not yet resolvable at boot (a sibling k8s pod still coming up) must
    //     NOT abort THIS node's boot -- the adapter retries the dial every heartbeat, so the peer
    //     joins as soon as its name resolves;
    //   * a restarted pod that keeps its stable per-pod DNS name but gets a NEW IP is re-resolved
    //     on the next dial, so we never freeze a dead first IP (the whole point of StatefulSet DNS);
    //   * a resolution failure at dial time is LOGGED loudly (never a silent peer drop), so a
    //     genuinely-misconfigured host is diagnosable instead of silently breaking quorum.
    // The OLD code `format!(...).parse::<SocketAddr>()` only accepted an IP literal and SILENTLY
    // `continue`d past a DNS hostname, quietly omitting that voter -- a hostname-addressed cluster
    // never formed and gave no error. Holding the endpoint defers (and never drops) resolution.
    let mut peers: BTreeMap<NodeId, PeerEndpoint> = topo
        .nodes
        .iter()
        .map(|n| {
            (
                id_map[&n.id],
                PeerEndpoint::new(n.host.clone(), bus_port(n.port)),
            )
        })
        .collect();
    // What is left are the others.
    peers.remove(&self_node_id);
    let own = topo.nodes.iter().find(|node| node.id == self_id);
    let own = own.map(|node| (node.host.clone(), node.port));
    let own = own.expect("the topology names this node, too");
    // The others connect to this one at the address that the topology names. That does not have to be one of its machine:
    // there may be a router in between, or the name means something else here than elsewhere (Debian gives a machine's own
    // name the address 127.0.1.1). So this node listens where it listens for its clients, and for its replicas.
    let address = SocketAddr::new(config.bind, bus_port(config.port));
    if let Some(host) = out_of_reach(config.bind, topo) {
        tracing::warn!(
            bind = %config.bind,
            host,
            "only programs on this machine can reach this node, but the nodes of its cluster are not all on one machine: \
             set bind"
        );
    }
    let listener = bind_exclusive_std(address)
        .map_err(|e| BootError(format!("the port for the other nodes of the cluster: {e}")))?;

    // (3) The durable storage path: <data_dir>/ironcache-raft-<bus-port>.log when a `data_dir` is
    // configured (durable across a reboot that clears /tmp), else <temp>/ironcache-raft-<bus-port>.log
    // (the byte-unchanged default). Either way it is keyed by the BUS port so co-located test nodes
    // do not share a log. It is the port in the topology, as it always was: with another name, the node
    // would not find its log again. An OS path read / dir create is allowed by the determinism invariant
    // (which forbids only clocks/entropy); the directory is created on the control-plane thread
    // beside FileStorage::open.
    let storage_path = raft_log_path(config.data_dir.as_deref(), bus_port(own.1));

    // The PRODUCTION RaftConfig: the engine's own default `snapshot_threshold` is 0 (compaction
    // OFF, so the determinism sweep + direct-`RaftConfig` tests stay byte-identical), but a real
    // raft-mode deployment must compact (HA-3c), so override it with the configured
    // `raft_snapshot_threshold` (default 1024, non-zero). PROD-9: the chunked-InstallSnapshot
    // chunk size comes from `raft_snapshot_chunk_bytes` (default 64 KiB, well under the bus
    // frame bound).
    //
    // The engine's default TIMING is for simulations, where nobody ever waits for a processor or a
    // disk. A node that has to wait for a few tenths of a second is nothing special, and it should
    // neither lose the leadership then nor doubt that of another one: until there is a new leader,
    // nothing can be decided. So a leader has at least a second to show up, and does so every tenth
    // of a second.
    let raft_config = RaftConfig {
        heartbeat_interval: Duration::from_millis(100),
        election_timeout_base: Duration::from_secs(1),
        election_timeout_jitter: Duration::from_secs(1),
        snapshot_threshold: config.raft_snapshot_threshold,
        snapshot_chunk_bytes: config.raft_snapshot_chunk_bytes,
        ..RaftConfig::default()
    };

    // INTRA-CLUSTER TRANSPORT SECURITY (PROD-3): build the optional TLS + shared-secret handle from
    // config. `None` (the default) is the plaintext bus, byte-unchanged. Built on the boot thread
    // (it reads the cert/key/CA PEMs); the rustls configs are Send + Sync so the handle travels to
    // the control-plane thread. A bad PEM fails boot loudly (BootError), like the client-listener TLS.
    let security = build_cluster_security(config)?;

    // Build the engine + adapter + handle on the spawned control-plane thread (the engine and its
    // FileStorage / PeerConns are !Send, so they must be constructed where they live). Hand a
    // BootResult (the Send NodeHandle, or a fatal F1 BootError) back over a std mpsc, mirroring the
    // HA-4a loopback proof's spawn pattern.
    let (handle_tx, handle_rx) = std::sync::mpsc::channel::<BootResult>();
    let outcomes = state.outcomes();
    let name = self_id.to_owned();
    std::thread::Builder::new()
        .name("ironcache-raft".to_string())
        .spawn(move || {
            let params = ControlPlaneParams {
                self_node_id,
                name,
                own,
                joining,
                topology_node_ids,
                raft_config,
                security,
                is_at_work,
            };
            let ended =
                run_control_plane_thread(params, peers, listener, &storage_path, state, &handle_tx);
            if let Err(why) = ended {
                let _ = handle_tx.send(Err(why));
            }
        })
        .expect("spawn the raft control-plane thread");

    // Wait for the thread to publish its BootResult (it does so as the first thing on the runtime,
    // right after recovering the persisted config and running the F1 scheme guard). A
    // received Err is surfaced to run_server so boot aborts cleanly.
    let handle = handle_rx
        .recv()
        .expect("the raft control-plane thread must hand back its BootResult")?;

    Ok(RaftHandle::new(handle, outcomes))
}

/// The inputs the control-plane thread needs to STAND UP THE ENGINE: this node's id, the nodes of
/// the topology, and the production [`RaftConfig`] (default timing + the configured HA-3c compaction
/// threshold). Bundled into one struct so [`run_control_plane_thread`] stays under the argument
/// cap and the engine-identity inputs are named together.
struct ControlPlaneParams {
    self_node_id: NodeId,
    /// All 40 digits of its id.
    name: String,
    /// Where the others reach this node.
    own: Address,
    /// Whether this node joins a cluster that is there already.
    joining: bool,
    /// The FULL set of node ids the topology derives under the CURRENT id scheme (every topology
    /// node, including self). The F1 boot guard compares the RECOVERED persisted committed config
    /// against this: disjointness means the persisted state was written under a different node-id
    /// scheme (an in-place upgrade hazard), so the node must refuse to boot.
    topology_node_ids: BTreeSet<NodeId>,
    raft_config: RaftConfig,
    /// The optional intra-cluster transport SECURITY (PROD-3): the TLS connector + acceptor + shared
    /// secret, cloned onto the control-plane node (dial) and the RAFTMSG listener (accept). `None` is
    /// the plaintext bus (byte-unchanged).
    security: Option<ClusterSecurity>,
    /// Whether the shards of this node are at work.
    is_at_work: IsAtWork,
}

/// The voters that the node `me` goes by as long as its log does not say who the members of the cluster are.
///
/// If there is nothing in its log, it does not know any. Either somebody who leads the cluster tells it, or it finds out
/// from the others that they are about to begin one together ([`RaftClusterBusNode::ask_first`]). Only if there are no
/// others in its topology, there is nobody to ask, and nobody to wait for.
///
/// If there is something in its log, a leader has told it already. But older versions did not write it down in there, and
/// then the topology is all there is. That of a node that has joined names this node, too, but then nobody has given it a
/// vote yet.
fn voters_to_begin_with(
    topology: &BTreeSet<NodeId>,
    me: NodeId,
    joining: bool,
    storage: &impl RaftStorage,
) -> BTreeSet<NodeId> {
    let is_new = storage.last_log_index() == 0;
    let mut voters = topology.clone();
    if joining {
        voters.remove(&me);
    }
    if is_new && (joining || topology.len() > 1) {
        voters.clear();
    }
    voters
}

/// The body of the dedicated control-plane OS thread: build a current-thread tokio runtime + a
/// `LocalSet`, construct the engine (FileStorage + ConfigSm over the
/// shared map), and run [`RaftClusterBusNode::run`] + [`run_listener_secure`] until the process ends.
///
/// An error means that the node can't start. A node that can't keep its log must not vote.
///
/// Mirrors the per-shard bootstrap (a current-thread runtime + LocalSet per OS thread) and the
/// HA-4a loopback proof exactly. The `LocalSet` keeps the engine + connections shard-local
/// (`!Send`), matching the shared-nothing model (ADR-0002).
fn run_control_plane_thread(
    params: ControlPlaneParams,
    peers: BTreeMap<NodeId, PeerEndpoint>,
    listener: std::net::TcpListener,
    storage_path: &Path,
    state: ConfigSm,
    handle_tx: &std::sync::mpsc::Sender<BootResult>,
) -> Result<(), BootError> {
    let ControlPlaneParams {
        self_node_id,
        name,
        own,
        joining,
        topology_node_ids,
        raft_config,
        security,
        is_at_work,
    } = params;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| BootError(format!("the event loop for the cluster's log: {e}")))?;
    let local = tokio::task::LocalSet::new();
    local.block_on(&rt, async move {
        // The runtime has to know the listener.
        let listener = tokio::net::TcpListener::from_std(listener)
            .map_err(|e| BootError(format!("the port for the other nodes of the cluster: {e}")))?;

        // Durable, fsync-backed storage; replays any prior log on restart (HA-4b). With the default
        // (temp-dir) path the directory is there already, a configured `data_dir` may be missing.
        let open = || {
            storage_path
                .parent()
                .map_or(Ok(()), std::fs::create_dir_all)?;
            FileStorage::open(storage_path)
        };
        let storage = open().map_err(|e| {
            let path = storage_path.display();
            BootError(format!("the cluster's log in '{path}': {e}"))
        })?;

        // The engine: this node's id, the voters to begin with, durable storage, the PRODUCTION
        // RaftConfig (default timing + the configured non-zero compaction threshold, HA-3c), and
        // the PRODUCTION ConfigSm over the SHARED Arc<SlotMap> (also ctx.cluster). Constructing it
        // RECOVERS the committed membership from the persisted baseline + the surviving log
        // (`recompute_config_from_log`), so `voters()`/`learners()` below are the AUTHORITATIVE
        // recovered config the F1 guard inspects.
        let voters = voters_to_begin_with(&topology_node_ids, self_node_id, joining, &storage);
        let raft = RaftNode::with_state_machine(self_node_id, voters, storage, raft_config, state);

        // F1 NODE-ID-SCHEME GUARD: refuse to boot on an in-place upgrade onto state persisted under
        // a DIFFERENT node-id scheme. This build derives a NodeId from the announce id's top 64 bits
        // (stable for runtime MEET); an older build derived it from the node's sorted position in the
        // topology. If a node restarts with persisted committed state from the OLD scheme, every
        // recovered id refers to a node that NO LONGER EXISTS under the new scheme -- the node would
        // not be in its own committed voter set -> permanent quorum loss / silent split brain. We
        // detect that as DISJOINTNESS: if the RECOVERED committed config (voters + learners) is
        // non-empty yet shares NO id with the set this build derives from the topology, the schemes
        // differ. A legitimate same-scheme restart -- even after a MEET/FORGET churned membership --
        // keeps the surviving nodes' derived ids inside the topology set, so they OVERLAP and this
        // never false-positives. A fresh node (empty recovered config) is inert. Raft-mode is
        // therefore FRESH-CLUSTER-ONLY across this id-scheme change (documented in the module header,
        // CONTROL_PLANE.md, and SHUTDOWN.md): start fresh, or migrate the persisted state.
        if let Some(err) = scheme_mismatch_error(
            raft.voters(),
            raft.learners(),
            &topology_node_ids,
            storage_path,
        ) {
            // Do NOT proceed to form Raft on incompatible state.
            return Err(err);
        }

        let runtime = TokioRuntime::new();
        // SECURITY (PROD-3): the SAME handle drives the dial (new_secure) and the listener
        // (run_listener_secure). `None` is the plaintext bus, byte-unchanged.
        let (mut node, handle) = RaftClusterBusNode::new_secure(
            raft,
            SystemEnv::new(),
            runtime,
            peers,
            security.clone(),
        );
        node.set_name(name);
        node.set_address(own);
        node.ask_first(topology_node_ids, !joining);
        // This comes before anybody else has the handle: a node that has just started has no contact yet.
        node.watch_contact(is_at_work);

        // Hand the Send handle back to run_server's thread so it can install it in ServerContext.
        // A receive error means run_server already moved on; nothing to do.
        let _ = handle_tx.send(Ok(handle.clone()));

        // The listener feeds Event::Inbound into the run loop's inbox. The accepted RAFTMSG
        // connections are TLS-terminated + secret-verified when `security` is configured.
        let lrt = TokioRuntime::new();
        tokio::task::spawn_local(async move {
            run_listener_secure::<TokioRuntime>(lrt, listener, handle, security).await;
        });

        // The control-plane run loop owns the engine for the process lifetime. When every
        // NodeHandle is dropped (process shutdown) the inbox closes and run() returns; here we
        // just await it so the LocalSet drives both tasks until then.
        node.run().await;
        Ok(())
    })
}

/// Whether the others can't reach a node that listens on `bind`: only programs on its own machine can, but this host of
/// the topology is another one.
fn out_of_reach(bind: IpAddr, topology: &ClusterTopology) -> Option<&str> {
    let mut hosts = topology.nodes.iter().map(|node| node.host.as_str());
    hosts.find(|host| bind.is_loopback() && !is_always_here(host))
}

/// Whether this host is, for whoever connects to it, always the own machine.
pub(crate) fn is_always_here(host: &str) -> bool {
    let is_here = |address: IpAddr| address.is_loopback() || address.is_unspecified();
    host == "localhost" || host.parse().is_ok_and(is_here)
}

/// The F1 node-id-scheme guard (PURE, so it is unit-tested directly): given the RECOVERED committed
/// membership (`recovered_voters` + `recovered_learners`, what the persisted baseline + surviving log
/// imply) and the set of node ids THIS BUILD derives from the topology (`topology_node_ids`), return
/// `Some(BootError)` when they are INCOMPATIBLE and the node must refuse to boot, or `None` when boot
/// is safe.
///
/// The check is DISJOINTNESS: a mismatch is flagged iff the recovered set is NON-EMPTY and shares NO
/// id with the topology set. The rationale (F1):
///   * A FRESH node recovers an empty config -> `None` (nothing persisted, no hazard).
///   * A SAME-SCHEME restart keeps every surviving node's derived id inside the topology set, so the
///     recovered set OVERLAPS it -> `None`. This holds even after a legitimate MEET/FORGET churn: the
///     survivors keep their announce-id-derived ids, which the topology still lists, so there is
///     always at least one shared id.
///   * A SCHEME CHANGE (the in-place upgrade from sorted-position ids to announce-id-derived ids)
///     makes EVERY recovered id refer to a node that does not exist under the new scheme, so the
///     recovered set is fully DISJOINT from the topology set -> `Some(BootError)`. Booting anyway
///     would leave the node out of its own committed voter set: permanent quorum loss / silent split
///     brain. Refusing with a clear, actionable error is the safe outcome.
///
/// `storage_path` is only used to make the error message point the operator at the exact files to
/// remove (or migrate) for a fresh start.
fn scheme_mismatch_error(
    recovered_voters: &BTreeSet<NodeId>,
    recovered_learners: &BTreeSet<NodeId>,
    topology_node_ids: &BTreeSet<NodeId>,
    storage_path: &Path,
) -> Option<BootError> {
    // The recovered committed config is voters + learners; an empty union means nothing was
    // persisted (a fresh node), which is always safe.
    let recovered_nonempty = !recovered_voters.is_empty() || !recovered_learners.is_empty();
    if !recovered_nonempty {
        return None;
    }
    // Disjoint iff NO recovered id appears in the topology set. (Disjoint with an empty topology set
    // would be vacuously true, but Config::validate guarantees a non-empty raft topology, so the
    // topology set is non-empty here; the disjointness therefore genuinely means a scheme change.)
    let overlaps = recovered_voters
        .iter()
        .chain(recovered_learners.iter())
        .any(|id| topology_node_ids.contains(id));
    if overlaps {
        return None;
    }
    // The log path is `<dir>/ironcache-raft-<port>.log`; its sidecars are `<log>.snap` (the snapshot)
    // and, of an older version, `<log>.cfg` (who the members are). Name all three so the operator knows
    // precisely what to remove for a fresh start.
    let log = storage_path.display();
    Some(BootError(format!(
        "persisted raft state at {log} uses an incompatible node-id scheme; this build derives \
         node ids from cluster_announce_id. Start a FRESH cluster (remove {log}, {log}.cfg, and \
         any {log}.snap) or migrate the persisted state."
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_config::{ClusterNode, ClusterTopology};
    use ironcache_raft::{EntryPayload, LogEntry, MemStorage};

    #[test]
    fn a_node_looks_at_its_own_certificate_before_it_shows_it_to_others() {
        let folder =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../ironcache-runtime/tests/tls/cluster");
        let with = |name: &str| {
            let file = Some(folder.join(name).with_extension("pem"));
            Config {
                cluster_enabled: true,
                cluster_mode: ClusterMode::Raft,
                cluster_tls: TlsMode::On,
                cluster_tls_cert_path: file.clone(),
                cluster_ca_path: file,
                ..Config::default()
            }
        };
        assert_eq!(check_own_certificate(&with("node")).unwrap(), None);
        let doubt = check_own_certificate(&with("expired")).unwrap().unwrap();
        assert!(
            doubt.contains("expired.pem") && doubt.contains("certificate expired"),
            "{doubt}"
        );
        let error = check_own_certificate(&with("authority"))
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("authority.pem") && error.contains("CA:TRUE"),
            "{error}"
        );
        let error = check_own_certificate(&with("no-such-file"))
            .unwrap_err()
            .to_string();
        assert!(error.contains("no-such-file.pem"), "{error}");

        // Nobody looks at it.
        for change in [
            (|config| config.cluster_tls = TlsMode::Off) as fn(&mut Config),
            |config| config.cluster_mode = ClusterMode::Static,
            |config| config.cluster_enabled = false,
            |config| config.cluster_ca_path = None,
        ] {
            let mut config = with("authority");
            change(&mut config);
            assert_eq!(check_own_certificate(&config).unwrap(), None);
        }
    }

    fn topo() -> ClusterTopology {
        ClusterTopology {
            nodes: vec![
                ClusterNode {
                    id: "2222222222222222222222222222222222222222".to_owned(),
                    host: "127.0.0.1".to_owned(),
                    port: 7002,
                    slots: vec![],
                },
                ClusterNode {
                    id: "0000000000000000000000000000000000000000".to_owned(),
                    host: "127.0.0.1".to_owned(),
                    port: 7000,
                    slots: vec![],
                },
                ClusterNode {
                    id: "1111111111111111111111111111111111111111".to_owned(),
                    host: "127.0.0.1".to_owned(),
                    port: 7001,
                    slots: vec![],
                },
            ],
        }
    }

    #[test]
    fn a_node_for_its_own_machine_only_is_out_of_reach_for_others() {
        let mut topology = topo();
        let out_of_reach = |bind: &str, topology: &ClusterTopology| {
            out_of_reach(bind.parse().unwrap(), topology).map(str::to_owned)
        };
        for host in ["127.0.0.1", "127.0.1.1", "::1", "localhost"] {
            topology.nodes[1].host = host.to_owned();
            assert_eq!(out_of_reach("127.0.0.1", &topology), None);
        }
        for host in ["10.0.0.2", "fd00::2", "cache-2.example"] {
            topology.nodes[1].host = host.to_owned();
            for bind in ["127.0.0.1", "::1"] {
                assert_eq!(out_of_reach(bind, &topology).as_deref(), Some(host));
            }
            for bind in ["0.0.0.0", "::", "10.0.0.1"] {
                assert_eq!(out_of_reach(bind, &topology), None);
            }
        }
    }

    /// The id -> NodeId mapping is DERIVED FROM THE ANNOUNCE ID ALONE (the high 64 bits of the
    /// 40-hex id), so it AGREES regardless of the topology's declaration order AND is the SAME
    /// value a runtime-joined node (not in this topology) would compute for itself -- the property
    /// a `CLUSTER MEET` join depends on. For the deterministic test ids it is the obvious prefix.
    #[test]
    fn node_id_map_is_announce_id_derived_and_order_independent() {
        let m = node_id_map(&topo());
        assert_eq!(
            m["0000000000000000000000000000000000000000"],
            NodeId(0x0000_0000_0000_0000)
        );
        assert_eq!(
            m["1111111111111111111111111111111111111111"],
            NodeId(0x1111_1111_1111_1111)
        );
        assert_eq!(
            m["2222222222222222222222222222222222222222"],
            NodeId(0x2222_2222_2222_2222)
        );
        assert_eq!(m.len(), 3);
        // Same as deriving each id directly (the map is just node_id_from_announce per node), so a
        // runtime-joined node computes its own NodeId identically without the topology.
        assert_eq!(
            node_id_from_announce("3333333333333333333333333333333333333333"),
            NodeId(0x3333_3333_3333_3333)
        );
    }

    /// `raft_log_path` joins a configured `data_dir` (durable), and falls back to the OS temp dir
    /// (byte-unchanged) when none is set. Either way the file is keyed by the bus port so
    /// co-located nodes do not share a log.
    #[test]
    fn raft_log_path_uses_data_dir_when_set_else_temp_dir() {
        // Some(data_dir): <data_dir>/ironcache-raft-<port>.log.
        let dir = Path::new("/var/lib/ironcache");
        let set = raft_log_path(Some(dir), 17_001);
        assert_eq!(set, dir.join("ironcache-raft-17001.log"));

        // None: EXACTLY the pre-existing temp-dir path (byte-unchanged default).
        let unset = raft_log_path(None, 17_001);
        let expected = std::env::temp_dir().join("ironcache-raft-17001.log");
        assert_eq!(unset, expected);

        // The port keys the file name, so two co-located nodes get distinct logs.
        let a = raft_log_path(Some(dir), 7000);
        let b = raft_log_path(Some(dir), 7001);
        assert_ne!(a, b);
        assert!(a.ends_with("ironcache-raft-7000.log"));
        assert!(b.ends_with("ironcache-raft-7001.log"));
    }

    fn ids(vals: &[u64]) -> BTreeSet<NodeId> {
        vals.iter().copied().map(NodeId).collect()
    }

    #[test]
    fn a_node_goes_by_its_topology_only_if_there_is_no_other_way() {
        let (all, me) = (ids(&[1, 2, 3, 4]), NodeId(4));
        let mut storage = MemStorage::new();
        // It has to ask the others first, or it waits for one of them, or there are no others.
        assert_eq!(voters_to_begin_with(&all, me, false, &storage), ids(&[]));
        assert_eq!(voters_to_begin_with(&all, me, true, &storage), ids(&[]));
        let (alone, nobody) = (ids(&[4]), ids(&[]));
        assert_eq!(voters_to_begin_with(&alone, me, false, &storage), alone);
        assert_eq!(voters_to_begin_with(&alone, me, true, &storage), nobody);
        // An older version has started this log. It may not say who the members are.
        storage.append(LogEntry {
            term: 1,
            index: 1,
            payload: EntryPayload::Noop,
        });
        assert_eq!(voters_to_begin_with(&all, me, false, &storage), all);
        assert_eq!(
            voters_to_begin_with(&all, me, true, &storage),
            ids(&[1, 2, 3])
        );
    }

    /// F1: the node-id-scheme guard PASSES (returns `None`) for a FRESH node. With nothing
    /// persisted (an empty recovered config), there is no scheme to mismatch, so boot proceeds.
    #[test]
    fn scheme_guard_passes_when_recovered_config_is_empty() {
        let topology = ids(&[0x1111, 0x2222, 0x3333]);
        let path = Path::new("/var/lib/ironcache/ironcache-raft-17000.log");
        assert!(
            scheme_mismatch_error(&BTreeSet::new(), &BTreeSet::new(), &topology, path).is_none()
        );
    }

    /// F1: the guard PASSES for a SAME-SCHEME restart -- the recovered committed config shares its
    /// ids with the topology set (the survivors keep their announce-id-derived ids), so it overlaps
    /// and boot proceeds. Holds even after a legitimate MEET/FORGET churn (the recovered set need
    /// not equal the topology set; one shared id is enough to prove the same scheme).
    #[test]
    fn scheme_guard_passes_when_recovered_overlaps_topology() {
        let topology = ids(&[0x1111, 0x2222, 0x3333]);
        let path = Path::new("/var/lib/ironcache/ironcache-raft-17000.log");
        // Exact match.
        assert!(
            scheme_mismatch_error(
                &ids(&[0x1111, 0x2222, 0x3333]),
                &BTreeSet::new(),
                &topology,
                path
            )
            .is_none()
        );
        // A subset (a node was FORGOTten since the snapshot): still overlaps.
        assert!(
            scheme_mismatch_error(&ids(&[0x1111]), &BTreeSet::new(), &topology, path).is_none()
        );
        // A recovered learner that overlaps the topology also proves the same scheme.
        assert!(
            scheme_mismatch_error(&BTreeSet::new(), &ids(&[0x2222]), &topology, path).is_none()
        );
        // A churned set that adds a not-yet-in-topology id (a MEET'd node) but still shares one id.
        assert!(
            scheme_mismatch_error(&ids(&[0x1111, 0x9999]), &BTreeSet::new(), &topology, path)
                .is_none()
        );
    }

    /// F1: the guard REFUSES (returns the actionable `BootError`) when the recovered committed
    /// config is non-empty yet DISJOINT from the topology set -- the in-place-upgrade hazard (the
    /// persisted ids were written under the OLD sorted-position scheme, so they refer to nodes that
    /// do not exist under the new announce-id scheme). The error names the files to remove.
    #[test]
    fn scheme_guard_refuses_on_disjoint_old_scheme_ids() {
        // The NEW scheme derives the announce-id-top-64-bit ids; an OLD-scheme persisted config used
        // sorted-position ids 0/1/2, which share NOTHING with the new set.
        let topology = ids(&[
            0x1111_1111_1111_1111,
            0x2222_2222_2222_2222,
            0x3333_3333_3333_3333,
        ]);
        let old_scheme = ids(&[0, 1, 2]);
        let path = Path::new("/var/lib/ironcache/ironcache-raft-17000.log");
        let err = scheme_mismatch_error(&old_scheme, &BTreeSet::new(), &topology, path)
            .expect("disjoint old-scheme ids must refuse boot");
        let msg = err.to_string();
        assert!(msg.contains("incompatible node-id scheme"), "got {msg:?}");
        assert!(msg.contains("cluster_announce_id"), "got {msg:?}");
        // The message points the operator at the exact files (log + .cfg + .snap sidecars).
        assert!(msg.contains("ironcache-raft-17000.log"), "got {msg:?}");
        assert!(msg.contains(".cfg"), "got {msg:?}");
        assert!(msg.contains(".snap"), "got {msg:?}");

        // A disjoint set held purely as LEARNERS is the same hazard and also refuses.
        assert!(scheme_mismatch_error(&BTreeSet::new(), &old_scheme, &topology, path).is_some());
    }

    /// F1 END-TO-END: persist a snapshot with OLD-scheme ids via `FileStorage`, then recover it
    /// through a real `RaftNode` (exactly the boot path), and confirm the recovered `voters()` feed
    /// the guard to a REFUSAL -- proving the wiring (persisted baseline -> recovered config -> guard)
    /// matches, not just the pure decision. A FRESH log over the same path then boots fine.
    #[test]
    fn scheme_guard_refuses_recovered_filestorage_baseline() {
        use ironcache_raft::{Members, RaftConfig, RaftStorage, SnapshotMeta};
        use ironcache_raft_net::FileStorage;

        // A unique temp log path so the test is hermetic and does not collide with a real node.
        let unique = format!(
            "ironcache-raft-f1-test-{}-{:?}.log",
            std::process::id(),
            std::thread::current().id()
        );
        let log_path = std::env::temp_dir().join(unique);
        let snap_path = {
            let mut p = log_path.clone().into_os_string();
            p.push(".snap");
            PathBuf::from(p)
        };
        // Clean any leftover from a prior run.
        let _ = std::fs::remove_file(&log_path);
        let _ = std::fs::remove_file(&snap_path);

        // The NEW-scheme topology and the OLD-scheme persisted ids (disjoint).
        let topology = ids(&[
            0x1111_1111_1111_1111,
            0x2222_2222_2222_2222,
            0x3333_3333_3333_3333,
        ]);
        let old_scheme = ids(&[0, 1, 2]);

        // (1) Persist a snapshot in which the members have OLD-scheme ids.
        {
            let mut storage = FileStorage::open(&log_path).expect("open file storage");
            let meta = SnapshotMeta {
                last_included_index: 1,
                last_included_term: 1,
            };
            storage.set_current_term(1);
            storage.save_snapshot(meta, &Members::of(old_scheme.clone()), b"");
        }

        // (2) Recover it through a real RaftNode (the boot path). The constructor seeds its config
        // from the persisted baseline (the constructor `voters` arg is only a fallback), so the
        // recovered voters are the OLD-scheme ids.
        let recovered = {
            let storage = FileStorage::open(&log_path).expect("reopen file storage");
            // The constructor voter set is a fresh placeholder; the baseline overrides it.
            let node = ironcache_raft::RaftNode::new(
                NodeId(0x1111_1111_1111_1111),
                ids(&[0x1111_1111_1111_1111]),
                storage,
                RaftConfig::default(),
            );
            (node.voters().clone(), node.learners().clone())
        };
        assert_eq!(
            recovered.0, old_scheme,
            "the baseline must drive the recovered voters"
        );

        // (3) The guard refuses on the recovered (disjoint) config.
        assert!(
            scheme_mismatch_error(&recovered.0, &recovered.1, &topology, &log_path).is_some(),
            "a recovered old-scheme baseline must refuse boot"
        );

        // (4) A FRESH log (baseline removed) recovers an empty config -> boot proceeds.
        let _ = std::fs::remove_file(&snap_path);
        let _ = std::fs::remove_file(&log_path);
        {
            let storage = FileStorage::open(&log_path).expect("fresh file storage");
            let node = ironcache_raft::RaftNode::new(
                NodeId(0x1111_1111_1111_1111),
                ids(&[0x1111_1111_1111_1111]),
                storage,
                RaftConfig::default(),
            );
            // A fresh node's recovered config is the constructor voter set (in-topology), which
            // overlaps -> the guard passes.
            assert!(
                scheme_mismatch_error(node.voters(), node.learners(), &topology, &log_path)
                    .is_none()
            );
        }

        // Cleanup.
        let _ = std::fs::remove_file(&log_path);
        let _ = std::fs::remove_file(&snap_path);
    }
}
