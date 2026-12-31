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
//! A [`NodeId`] is made of the first 16 digits of a node's id ([`node_id_from_announce`]), wherever the node is in the
//! topology: a node that joins a cluster and the one that lets it in have to come to the same one, and know nothing but the id.
//! So a node has to keep its id. If its log knows none of the nodes in the topology, the node does not start
//! ([`claim_log`]): it would not belong to its own cluster.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use ironcache_clusterbus::{ClusterSecurity, PeerEndpoint};
use ironcache_config::{ClusterMode, ClusterTopology, Config, TlsMode};
use ironcache_env::SystemEnv;
use ironcache_raft::{NodeId, RaftConfig, RaftNode, RaftStorage, StateMachine};
use ironcache_raft_net::{
    Address, ConfigSm, FileStorage, IfNew, IsAtWork, NodeHandle, RaftClusterBusNode, RaftHandle,
    run_listener_secure,
};
use ironcache_runtime::tokio_rt::bind_exclusive_std;
use ironcache_runtime::{Judgement, TokioRuntime, judge_cluster_certificate};

pub use ironcache_clusterbus::bus_port;

use crate::turnkey_bootstrap::plan;

/// Where a node has the log of its cluster: in its `data_dir`, or else in the system's folder for temporary files, which all
/// servers of the machine share. So the port of its cluster bus is in the name.
#[must_use]
pub fn raft_log_path(data_dir: Option<&Path>, port: u16) -> PathBuf {
    let file = format!("ironcache-raft-{port}.log");
    match data_dir {
        Some(dir) => dir.join(file),
        None => std::env::temp_dir().join(file),
    }
}

/// Why a node can't start with the log at `path`.
fn no_good(path: &Path, why: impl std::fmt::Display) -> BootError {
    BootError(format!("the cluster's log in '{}': {why}", path.display()))
}

/// Open the log of the node `me`, whose cluster bus has this port. If there is none, the node is new, or has lost it.
fn open_log(data_dir: Option<&Path>, port: u16, me: NodeId) -> Result<FileStorage, BootError> {
    let path = raft_log_path(data_dir, port);
    if let Some(dir) = data_dir {
        let was = std::fs::create_dir_all(dir).and_then(|()| earlier_log(dir, &path));
        if let Some(was) = was.map_err(|why| no_good(&path, why))? {
            // A part of its files may have the new name already, so it can't be opened yet.
            let owner = FileStorage::owner_of(&was).map_err(|why| no_good(&was, why))?;
            check_owner(owner, me, &was)?;
            tracing::info!(
                was = %was.display(),
                is = %path.display(),
                "ironcache: this node had another port the last time, so the log of its cluster gets another name"
            );
            FileStorage::rename(&was, &path).map_err(|why| no_good(&was, why))?;
        }
    }
    let mut log = FileStorage::open(&path).map_err(|why| no_good(&path, why))?;
    check_owner(log.owner(), me, &path)?;
    // The folder for temporary files belongs to everybody.
    if data_dir.is_some() {
        log.keep_room();
    }
    Ok(log)
}

/// The log at `path` must not be that of another node than `me`. What that one has told the others does not hold for this one,
/// and they count on what this one has told them.
fn check_owner(owner: Option<NodeId>, me: NodeId, path: &Path) -> Result<(), BootError> {
    let Some(NodeId(owner)) = owner.filter(|&owner| owner != me) else {
        return Ok(());
    };
    let why = format!(
        "it is that of another node, whose id begins with {owner:016x}, and this one's begins with {:016x}. Has this server got \
         the data_dir of that node, or another id (cluster_announce_id) than before? It has to keep both",
        me.0
    );
    Err(no_good(path, why))
}

/// From now on, the log of this node says whose it is. If an older version has written it, it does not do so yet.
///
/// But then it may be that of another cluster, and the node can't start with it. In its configuration, some of the other nodes
/// may be missing, and some may be wrong, but not all of them, since the node itself is among them.
fn claim_log<M: StateMachine>(
    raft: &mut RaftNode<FileStorage, M>,
    in_topology: &BTreeSet<NodeId>,
) -> Result<(), BootError> {
    let (me, path) = (raft.id(), raft.storage().path().to_owned());
    let members = raft.voters().iter().chain(raft.learners());
    if !members.clone().any(|member| in_topology.contains(member)) {
        let ids: Vec<_> = members.map(|NodeId(id)| format!("{id:016x}")).collect();
        // If nothing is in it, nobody is known.
        if !ids.is_empty() {
            return Err(BootError(format!(
                "the cluster's log in '{}' belongs to other nodes than those in cluster_topology. Their ids begin with {}. \
                 Has this server got the data_dir of another one, or do the nodes have other ids than before? They have to \
                 keep both. Only if this is to be a new cluster, move that file out of the data_dir, with its .snap and .cfg \
                 if it has these",
                path.display(),
                ids.join(", ")
            )));
        }
    }
    let log = raft.storage_mut();
    if log.owner().is_none() {
        log.set_owner(me).map_err(|why| no_good(&path, why))?;
    }
    Ok(())
}

/// What the node `me` does if there is no cluster yet.
///
/// If it is to be a replica of another node from the beginning, it gives up what it has for what that one has, and nobody
/// else may have the keys in its snapshot. `CLUSTER REPLICATE` refuses a node with keys, too. But this only matters for a new
/// cluster: in one that is there already, a replica that comes back has a snapshot in any case.
fn if_new(config: &Config, me: &str) -> IfNew {
    if config.cluster_raft_joining {
        return IfNew::Wait;
    }
    let topology = config.cluster_topology.as_ref();
    let begin = IfNew::Begin(topology.map_or(0, plan));
    let nodes = topology.iter().flat_map(|its| &its.nodes);
    let primary = nodes
        .filter(|node| node.id == me)
        .find_map(|own| own.replica_of.as_ref());
    let Some((primary, folder)) = primary.zip(config.data_dir.as_ref()) else {
        return begin;
    };
    let snapshot = ironcache_persist::read_manifest(folder);
    let keys = snapshot.iter().flat_map(|its| {
        let whole = its.entries.iter().map(|shard| shard.keys);
        whole.chain(its.deltas.iter().map(|shard| shard.puts))
    });
    match keys.fold(0, u64::saturating_add) {
        0 => begin,
        keys => IfNew::Refuse(format!(
            "its configuration says that it is a replica of '{primary}' there, so it would give up what it has for what that \
             one has, and the snapshot in '{}' has {keys} keys. If nobody needs them, move its files (dump*) out of there, and \
             start this node again. Otherwise let the two nodes change places in the configuration of all nodes",
            folder.display()
        )),
    }
}

/// The log of this node, if it does not have the name `path` yet, but one with the port that the node had the last time.
///
/// Nobody else has files in the `data_dir` of a server ([`crate::data_dir`]), so the log in there can only be its own. Without
/// it, the node would have to ask the others what it has told them. And if all of them had other ports now, none of them would
/// know, and they would begin a new cluster.
fn earlier_log(dir: &Path, path: &Path) -> io::Result<Option<PathBuf>> {
    if path.exists() {
        return Ok(None);
    }
    let mut logs = Vec::new();
    for file in dir.read_dir()? {
        let Ok(name) = file?.file_name().into_string() else {
            continue;
        };
        let port = name.strip_prefix("ironcache-raft-");
        let port = port.and_then(|port| port.strip_suffix(".log"));
        if port.is_some_and(|port| port.parse::<u16>().is_ok()) {
            logs.push(name);
        }
    }
    logs.sort();
    if logs.len() > 1 {
        return Err(io::Error::other(format!(
            "there is no such file, but more than one that this node may have had with another port: {}. Keep the one that was \
             written last, and move the others out of this folder, each with its .snap and .cfg if it has these",
            logs.join(", ")
        )));
    }
    Ok(logs.pop().map(|name| dir.join(name)))
}

/// Why a node can't start as a part of its cluster: its port is in use, or it can't open its log, or that is the one of another
/// cluster. The control-plane thread surfaces it back over the handle channel; `spawn_control_plane*` turn it into an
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
/// (boot proceeded) or why the node can't start.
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
/// If there is nothing in its log, it asks the other nodes of its topology first, whether it is to begin a cluster with them
/// or joins one that is there already ([`if_new`]). It is connected to all of them.
///
/// `self_id` is this node's 40-hex announce id (already validated present in the topology by
/// `Config::validate`).
///
/// # Errors
///
/// Returns [`BootError`] when the port for the other nodes is in use, when the files for `cluster_tls` or the log can't
/// be read, and when none of the nodes of `cluster_topology` is in the log.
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
    let topo = config
        .cluster_topology
        .as_ref()
        .expect("raft-mode boot requires a cluster_topology (Config::validate enforced it)");

    // (1) ids -> NodeId, the voter set, and this node's NodeId.
    let id_map = node_id_map(topo);
    let self_node_id = *id_map
        .get(self_id)
        .expect("self announce id must be present in the topology (validated at boot)");
    // All of them, also this one, and also if it joins.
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
    // (3) The log. The port in its name is the one in the topology, as it always was.
    let data_dir = config.data_dir.clone();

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
    // BootResult (the Send NodeHandle, or a BootError) back over a std mpsc, mirroring the
    // HA-4a loopback proof's spawn pattern.
    let (handle_tx, handle_rx) = std::sync::mpsc::channel::<BootResult>();
    let outcomes = state.outcomes();
    let name = self_id.to_owned();
    let if_new = if_new(config, self_id);
    std::thread::Builder::new()
        .name("ironcache-raft".to_string())
        .spawn(move || {
            let params = ControlPlaneParams {
                self_node_id,
                name,
                own,
                if_new,
                topology_node_ids,
                raft_config,
                security,
                is_at_work,
            };
            let ended =
                run_control_plane_thread(params, peers, address, data_dir, state, &handle_tx);
            if let Err(why) = ended {
                let _ = handle_tx.send(Err(why));
            }
        })
        .expect("spawn the raft control-plane thread");

    // Wait for the thread to publish its BootResult (it does so as the first thing on the runtime,
    // right after it has looked into its log). A received Err is surfaced to run_server so boot aborts cleanly.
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
    /// Whether this node begins a cluster if there is none yet, or joins one.
    if_new: IfNew,
    /// All nodes of the topology, also this one.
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
    listens_at: SocketAddr,
    data_dir: Option<PathBuf>,
    state: ConfigSm,
    handle_tx: &std::sync::mpsc::Sender<BootResult>,
) -> Result<(), BootError> {
    let ControlPlaneParams {
        self_node_id,
        name,
        own,
        if_new,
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
        // It has everything that this node has told the others before.
        let storage = open_log(data_dir.as_deref(), bus_port(own.1), self_node_id)?;

        // The engine: this node's id, the voters to begin with, durable storage, the PRODUCTION
        // RaftConfig (default timing + the configured non-zero compaction threshold, HA-3c), and
        // the PRODUCTION ConfigSm over the SHARED Arc<SlotMap> (also ctx.cluster). Constructing it
        // RECOVERS the committed membership from the persisted baseline + the surviving log
        // (`recompute_config_from_log`), so `voters()`/`learners()` below are those of the log.
        let joins = if_new == IfNew::Wait;
        let voters = voters_to_begin_with(&topology_node_ids, self_node_id, joins, &storage);
        let mut raft =
            RaftNode::with_state_machine(self_node_id, voters, storage, raft_config, state);
        claim_log(&mut raft, &topology_node_ids)?;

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
        // This node does not listen yet, so whoever answers there is somebody else.
        if let Some(place) = node.twin().await {
            return Err(BootError(format!(
                "another server runs with the id of this node, and listens for the others at {place}. Only one of them may \
                 run. If this is the one to keep, stop the other one first, and see to it that it can't come back. If this is \
                 meant to be another node, it needs an id of its own (cluster_announce_id), and an empty data_dir"
            )));
        }
        let listener = bind_exclusive_std(listens_at).and_then(tokio::net::TcpListener::from_std);
        let listener = listener
            .map_err(|e| BootError(format!("the port for the other nodes of the cluster: {e}")))?;
        node.ask_first(topology_node_ids, if_new);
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

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_config::{ClusterNode, ClusterTopology};
    use ironcache_raft::{EntryPayload, LogEntry, MemStorage, Members, SnapshotMeta};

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

    /// What a replica has is only what its primary has. So before a node becomes one, somebody has to look after its keys.
    #[test]
    fn a_node_with_keys_begins_no_cluster_as_a_replica() {
        use ironcache_persist::{DeltaManifestEntry, ShardManifestEntry, write_manifest_v2};

        let dir = std::env::temp_dir().join(format!("ic-raft-replica-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let [primary, me] = ["1", "2"].map(|digit| digit.repeat(40));
        let mut config = Config {
            cluster_topology: Some(topo()),
            data_dir: Some(dir.clone()),
            ..Config::default()
        };
        let save = |keys: [u64; 2], more: u64| {
            let shards = keys
                .iter()
                .zip(0..)
                .map(|(&keys, shard)| ShardManifestEntry {
                    shard,
                    file: format!("dump-shard-{shard}-1.icss"),
                    keys,
                    crc: 0,
                });
            let delta = DeltaManifestEntry {
                shard: 1,
                file: "delta".to_owned(),
                puts: more,
                tombstones: 5,
                crc: 0,
                base_epoch: 1,
                delta_epoch: 1,
            };
            write_manifest_v2(&dir, 1, 0, shards.collect(), vec![delta]).unwrap();
        };
        let copies = |config: &mut Config, primary: Option<&str>| {
            let nodes = &mut config.cluster_topology.as_mut().unwrap().nodes;
            let own = nodes.iter_mut().find(|node| node.id == me).unwrap();
            own.replica_of = primary.map(str::to_owned);
        };

        let begins =
            |config: &Config| IfNew::Begin(plan(config.cluster_topology.as_ref().unwrap()));

        save([3, 4], 5);
        assert_eq!(if_new(&config, &me), begins(&config), "it has its own keys");
        copies(&mut config, Some(&primary));
        let IfNew::Refuse(why) = if_new(&config, &me) else {
            panic!("it would lose them");
        };
        let has = format!("the snapshot in '{}' has 12 keys", dir.display());
        assert!(why.contains(&has) && why.contains(&primary), "{why}");
        // The others lose nothing.
        assert_eq!(if_new(&config, &primary), begins(&config));

        // It begins none anyway, and whoever lets it in has heard of its keys.
        config.cluster_raft_joining = true;
        assert_eq!(if_new(&config, &me), IfNew::Wait);
        copies(&mut config, None);
        assert_eq!(if_new(&config, &me), IfNew::Wait);

        config.cluster_raft_joining = false;
        copies(&mut config, Some(&primary));
        save([0, 0], 0);
        assert_eq!(
            if_new(&config, &me),
            begins(&config),
            "there is nothing in it"
        );
        std::fs::remove_dir_all(&dir).unwrap();
        assert_eq!(if_new(&config, &me), begins(&config), "there is none");
        config.data_dir = None;
        assert_eq!(if_new(&config, &me), begins(&config));
    }

    fn topo() -> ClusterTopology {
        ClusterTopology {
            nodes: vec![
                ClusterNode {
                    id: "2222222222222222222222222222222222222222".to_owned(),
                    host: "127.0.0.1".to_owned(),
                    port: 7002,
                    slots: vec![],
                    replica_of: None,
                },
                ClusterNode {
                    id: "0000000000000000000000000000000000000000".to_owned(),
                    host: "127.0.0.1".to_owned(),
                    port: 7000,
                    slots: vec![],
                    replica_of: None,
                },
                ClusterNode {
                    id: "1111111111111111111111111111111111111111".to_owned(),
                    host: "127.0.0.1".to_owned(),
                    port: 7001,
                    slots: vec![],
                    replica_of: None,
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

    /// Opens the log of the node 1, and returns its term, or why that is not possible.
    fn term_in(dir: Option<&Path>, port: u16) -> Result<u64, String> {
        let log = open_log(dir, port, NodeId(1)).map_err(|why| why.to_string())?;
        assert_eq!(log.path(), raft_log_path(dir, port));
        Ok(log.current_term())
    }

    #[test]
    fn a_node_with_another_port_finds_its_log() {
        let dir = std::env::temp_dir().join(format!("ic-raft-log-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = |name: &str| dir.join(format!("ironcache-raft-{name}"));
        // In this log, the node has reached this term.
        let write = |port: &str, term| {
            let mut log = FileStorage::open(path(&format!("{port}.log"))).unwrap();
            log.set_current_term(term);
        };
        // A new node has none, whatever else there is.
        for name in ["17001.log.snap", "17001.log.old", "old.log", "170010.log"] {
            std::fs::write(path(name), "").unwrap();
        }
        assert_eq!(term_in(Some(&dir), 17_003), Ok(0));
        std::fs::remove_file(path("17003.log")).unwrap();
        std::fs::remove_file(path("17001.log.snap")).unwrap();

        // An older version has written it, so it does not say whose it is.
        write("17001", 5);
        for port in [17_003, 17_004, 17_004] {
            assert_eq!(term_in(Some(&dir), port), Ok(5));
        }
        assert!(!path("17001.log").exists() && !path("17003.log").exists());
        // So does the room that is kept for it.
        let has_room = |port| path(&format!("{port}.log.reserve")).exists();
        assert!(has_room("17004") && !has_room("17003"));

        // As long as there is one with the right name, no other one counts.
        write("17001", 4);
        assert_eq!(term_in(Some(&dir), 17_004), Ok(5));
        // Now it does, but nobody can tell which of them is the right one.
        let why = term_in(Some(&dir), 17_002).unwrap_err();
        let both = "with another port: ironcache-raft-17001.log, ironcache-raft-17004.log. Keep";
        assert!(why.contains(both), "{why}");
        assert!(!path("17002.log").exists());
        std::fs::remove_file(path("17001.log")).unwrap();

        // The machine went down when only a part of its files had the new name.
        let mut log = FileStorage::open(path("17004.log")).unwrap();
        let noop = |index| LogEntry {
            term: 5,
            index,
            payload: EntryPayload::Noop,
        };
        log.append(noop(1));
        log.append(noop(2));
        let meta = SnapshotMeta {
            last_included_index: 1,
            last_included_term: 5,
        };
        log.save_snapshot(meta, &Members::of(ids(&[1])), b"");
        log.compact_to(1);
        std::fs::rename(path("17004.log.snap"), path("17003.log.snap")).unwrap();
        assert_eq!(term_in(Some(&dir), 17_003), Ok(5));
        assert_eq!(term_in(Some(&dir), 17_004), Ok(5));

        // Whatever port it has, it does not take the log of another node.
        let mut log = FileStorage::open(path("17004.log")).unwrap();
        log.set_owner(NodeId(2)).unwrap();
        for port in [17_004, 17_005] {
            let why = term_in(Some(&dir), port).unwrap_err();
            let expected = "17004.log': it is that of another node, whose id begins with 0000000000000002, and";
            assert!(why.contains(expected), "{why}");
        }
        assert!(path("17004.log").exists() && !path("17005.log").exists());
        std::fs::remove_dir_all(&dir).unwrap();

        // Without a `data_dir`, the log is among those of others.
        let port = ironcache_runtime::test_ports::free_ports_in_a_row(2);
        let of_another = raft_log_path(None, port + 1);
        std::fs::write(&of_another, "the log of another one").unwrap();
        assert_eq!(term_in(None, port), Ok(0));
        assert!(of_another.exists());
        let its_own = raft_log_path(None, port).with_extension("log.reserve");
        assert!(!its_own.exists(), "nobody keeps room in there");
        for file in [raft_log_path(None, port), of_another] {
            std::fs::remove_file(file).unwrap();
        }
    }

    /// Opens the log of the node 0x1111, in which these are the `members`. If there are none, it is new.
    fn node_with(dir: &Path, members: &[u64]) -> RaftNode<FileStorage> {
        let open = || open_log(Some(dir), 17_001, NodeId(0x1111)).unwrap();
        let mut storage = open();
        if !members.is_empty() {
            let meta = SnapshotMeta {
                last_included_index: 1,
                last_included_term: 1,
            };
            storage.set_current_term(1);
            storage.save_snapshot(meta, &Members::of(ids(members)), b"");
            storage = open();
        }
        RaftNode::new(NodeId(0x1111), ids(&[]), storage, RaftConfig::default())
    }

    #[test]
    fn a_node_does_not_start_with_the_log_of_another_cluster() {
        let dir = std::env::temp_dir().join(format!("ic-raft-other-{}", std::process::id()));
        let in_topology = ids(&[0x1111, 0x2222, 0x3333]);
        let claim = |members: &[u64]| {
            let _ = std::fs::remove_dir_all(&dir);
            let mut raft = node_with(&dir, members);
            let claimed = claim_log(&mut raft, &in_topology);
            (raft.storage().owner(), claimed)
        };
        // It is new, or all is as before, or some have left the cluster, or somebody has joined it.
        for members in [&[][..], &[0x1111, 0x2222, 0x3333], &[0x2222], &[1, 0x3333]] {
            let (owner, claimed) = claim(members);
            assert!(claimed.is_ok(), "{members:?}");
            assert_eq!(owner, Some(NodeId(0x1111)), "{members:?}");
        }
        // It knows none of them. The node that it belongs to has to be able to go on with it.
        let (owner, claimed) = claim(&[1, 2]);
        assert_eq!(owner, None);
        let why = claimed.unwrap_err().to_string();
        assert!(why.contains("ironcache-raft-17001.log'"), "{why}");
        let members = "begin with 0000000000000001, 0000000000000002.";
        assert!(why.contains(members), "{why}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
