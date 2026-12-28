# TLS operator guide

How to run IronCache with TLS: certificate generation, enabling TLS on the public
client port, the intra-cluster (bus + replication) transport, what the TLS layer
does and does NOT cover, and the certificate-rotation story. This is the OPERATOR
guide; the design rationale lives in `docs/design/TLS.md`, and the trust boundaries
in `docs/THREAT_MODEL.md` + `SECURITY.md`.

Every claim below is verified against the code (file citations inline).

## What ships (the honest surface)

IronCache terminates TLS IN-PROCESS with rustls (pure Rust) and the `ring` crypto
provider. There is no OpenSSL, no C TLS library, no `cmake`, and no sidecar: the
single static binary is the whole deployment (`crates/ironcache-runtime/src/tls.rs`).
The version floor is TLS 1.2 with TLS 1.3 preferred; SSLv3 / TLS 1.0 / TLS 1.1 are
refused by rustls construction. Between the nodes of a cluster it is always TLS 1.3.

TLS is compiled into the shipped binary BY DEFAULT (the `tls` feature is default-on
in `ironcache-runtime`, `ironcache-clusterbus`, and `ironcache-raft-net`; the
`ironcache` binary takes `tokio-rustls` as a normal dependency). You do NOT pass a
`--features tls` flag for a normal build. TLS is OFF at runtime until you configure
it, and the plaintext hot path is byte-unchanged when it is off.

| Plane | Covered? | How | Peer authentication |
| --- | --- | --- | --- |
| Public client port | Yes (opt-in, `tls = on`) | rustls server-auth, TLS-only listener | server cert only; client identity via AUTH/ACL inside the session |
| Cluster bus (RAFTMSG consensus) | Yes (opt-in, `cluster_tls = on`) | rustls, both listener + dial | each end proves that it knows the shared `cluster_secret`, and the dialer verifies the cert of the listener |
| Replication stream | Yes (opt-in, same `cluster_tls`) | rustls, both listener + dial | same as the bus (shared handle) |

### What is NOT covered (read this before you deploy)

- **No client-certificate mTLS on the public client port.** The client listener is
  built with `with_no_client_auth()` (`crates/ironcache-runtime/src/tls.rs`,
  `build_acceptor`): it authenticates the SERVER to the client, not the client to the
  server. Client identity is established INSIDE the TLS session by AUTH / ACL
  (`requirepass`, `aclfile`), not by a client certificate. Full per-node client-cert
  mTLS is a documented follow-up (`docs/THREAT_MODEL.md`, "Explicitly out of scope").
- **The cluster bus + replication links are PLAINTEXT and UNAUTHENTICATED by
  default.** In a clustered mode, if you set neither `cluster_secret` nor
  `cluster_tls`, any party that can reach the bus port (`port + 10000`) or the
  replication stream can join consensus, forge RAFTMSG, or siphon the entire keyspace.
  The node emits a LOUD boot warning in that state
  (`crates/ironcache/src/cluster_bus.rs`, `warn_if_unauthenticated`). Either run the
  cluster on a trusted / isolated network, or set `cluster_secret` (and ideally
  `cluster_tls = on`) as below.
- **`ironcache cli` only asks a server whether it answers (`PING`), for health checks.**
  For a server with `tls = on` it needs `--tls-ca` (see "Connect a client" below). For
  all other commands use a Redis-compatible client with TLS, such as `redis-cli --tls`.
- **The CLIENT listener hot-reloads its cert on `SIGHUP` (#563); the cluster bus does
  not yet.** Replace the configured `tls_cert_path` / `tls_key_path` files and send the
  node `SIGHUP` to rotate the client-listener cert with no restart and no dropped
  connections. The intra-cluster (`cluster_tls`) cert still needs a restart to rotate.
  See "Certificate rotation" below.

## 1. Generate certificates

These are quickstart commands for a self-signed setup suitable for a private
deployment. For a public-facing client port, obtain a cert from your CA / ACME
provider instead; the file formats are the same (a PEM cert chain + a PEM private
key). IronCache accepts PKCS#8, RSA (PKCS#1), and SEC1 (EC) private keys.

### A self-signed cert for the client port (dev / internal)

```sh
openssl req -x509 -newkey rsa:4096 -sha256 -days 365 -nodes \
  -keyout server.key.pem -out server.cert.pem \
  -subj "/CN=my-ironcache" \
  -addext "subjectAltName=DNS:my-ironcache,IP:127.0.0.1" \
  -addext "basicConstraints=critical,CA:FALSE"
```

`server.cert.pem` is the cert chain (leaf first, then any intermediates);
`server.key.pem` is the matching private key. Clients must trust `server.cert.pem`
(or its issuing CA).

Do not leave out the last option. Without it, `openssl req -x509` marks the certificate as
that of an authority (`CA:TRUE`). `redis-cli` takes such a one from a server, but not every
TLS library does. rustls refuses it, for example, and so do the nodes of a cluster (below).

### A cluster CA + a shared cluster cert (for `cluster_tls`)

The cluster TLS peer name is a fixed logical name (`ironcache-cluster`,
`crates/ironcache-runtime/src/tls.rs`, `CLUSTER_TLS_SERVER_NAME`); peer IDENTITY is
carried by the shared secret and (optionally) CA verification, not by hostname
matching against a public PKI. The simplest secure setup is ONE self-signed cert used
as both the presented cert AND the CA that verifies it (it verifies against itself):

```sh
openssl req -x509 -newkey rsa:4096 -sha256 -days 365 -nodes \
  -keyout cluster.key.pem -out cluster.cert.pem \
  -subj "/CN=ironcache-cluster" \
  -addext "subjectAltName=DNS:ironcache-cluster" \
  -addext "basicConstraints=critical,CA:FALSE"
```

Distribute `cluster.cert.pem` + `cluster.key.pem` to every node and point BOTH
`cluster_tls_cert_path` and `cluster_ca_path` at `cluster.cert.pem`.

For a stricter posture, run a real CA, and issue a distinct cert per node. Then
`cluster_ca_path` is the cert of the CA. The cert of a node needs the name
`ironcache-cluster` (`subjectAltName`), must not be marked as that of an authority, and if it
has an `extendedKeyUsage`, `serverAuth` has to be one of them.

A node looks at its own cert when it starts, as the other nodes will. If they would refuse it
in any case, it does not start and says why. If it has expired, or is not valid yet, or no
authority in `cluster_ca_path` has signed it, the log has a warning. `ironcache check` says the
same, so you can try new files before a restart (`crates/ironcache/src/raft_boot.rs`,
`check_own_certificate`).

## 2. Enable TLS on the public client port

Set the posture plus the cert/key. TOML keys and the equivalent env vars:

| TOML | Env var | Meaning |
| --- | --- | --- |
| `tls = "on"` | `IRONCACHE_TLS=on` | make the client port TLS-only (default `off`) |
| `tls_cert_path = "..."` | `IRONCACHE_TLS_CERT_PATH` | PEM cert chain the listener presents |
| `tls_key_path = "..."` | `IRONCACHE_TLS_KEY_PATH` | PEM private key matching the cert |

When `tls = on` the client port is TLS-ONLY: a plaintext client fails the handshake
and is dropped (`crates/ironcache-config/src/lib.rs`, `TlsMode`;
`crates/ironcache/src/serve.rs`, `accept_tls`). The cert + key are validated readable
at boot; a missing or malformed PEM fails boot loudly rather than starting a listener
that rejects every handshake. The handshake is bounded (10s) as a slow-loris guard
(`HANDSHAKE_TIMEOUT`).

```sh
IRONCACHE_TLS=on \
IRONCACHE_TLS_CERT_PATH=/etc/ironcache/server.cert.pem \
IRONCACHE_TLS_KEY_PATH=/etc/ironcache/server.key.pem \
  ironcache server
```

### Connect a client

```sh
# redis-cli, trusting the server cert (or its CA):
redis-cli --tls --cacert server.cert.pem -h my-ironcache -p 6379 PING
```

AUTH still applies inside the TLS session:

```sh
redis-cli --tls --cacert server.cert.pem -h my-ironcache -p 6379 -a "$PASSWORD" PING
```

`ironcache upgrade` ([`docs/UPGRADE.md`](UPGRADE.md)) and `ironcache cli` need to know how to
recognize the server, too. `--tls-ca` is the file with its certificate, or with that of the
authority that has signed it. `--tls-name` is the name in the certificate, if that is not the host
to connect to. `ironcache cli` is what the health check of a container can use, because the image
has no other client. It ends with an error if the server does not answer:

```sh
ironcache cli -p 6379 --tls-ca /etc/ironcache/server.cert.pem --tls-name my-ironcache
```

Version 0.1.0 cannot do that yet.

The console has `node_tls = true`, `node_tls_ca` and `node_tls_name` for this. Without the last
one, each node needs a certificate for the host that stands for it in `seeds`. (The console of
version 0.1.0 only accepts a certificate for the name `ironcache-cluster`.)

## 3. Enable TLS on the cluster bus + replication

The intra-cluster links (the Raft RAFTMSG consensus bus and the replication stream)
share ONE security handle (`crates/ironcache/src/raft_boot.rs`,
`build_cluster_security`; `crates/ironcache-clusterbus/src/security.rs`). It is
SEPARATE from the public client-port TLS: a deployment can run a TLS client port and a
TLS cluster bus independently.

| TOML | Env var | Meaning |
| --- | --- | --- |
| `cluster_secret = "..."` | `IRONCACHE_CLUSTER_SECRET` | what every node of the cluster knows, and nobody else |
| `cluster_tls = "on"` | `IRONCACHE_CLUSTER_TLS` | encrypt bus + repl (default `off`) |
| `cluster_tls_cert_path = "..."` | `IRONCACHE_CLUSTER_TLS_CERT_PATH` | PEM cert the cluster listener presents |
| `cluster_tls_key_path = "..."` | `IRONCACHE_CLUSTER_TLS_KEY_PATH` | matching PEM private key |
| `cluster_ca_path = "..."` | `IRONCACHE_CLUSTER_CA_PATH` | CA the dial verifies the peer cert against |
| `cluster_tls_insecure_skip_verify = true` | `IRONCACHE_CLUSTER_TLS_INSECURE_SKIP_VERIFY` | NOT recommended: encrypt but skip peer-cert verification |

Two things authenticate a peer, and they are complementary:

1. **The shared `cluster_secret`.** Right after the TLS handshake, both ends of a connection
   prove to each other that they know it (`crates/ironcache-runtime/src/peer_auth.rs`). The
   secret itself is never sent. A proof is only good for this one connection, so nobody can
   use it again, or get in between two nodes that use TLS. A peer that cannot prove it is
   dropped, even if it completed a TLS handshake. The secret is held in memory in a
   `Zeroizing` buffer and scrubbed on drop (#145).
2. **`cluster_ca_path`** makes the dialer verify the peer's SERVER cert against the
   cluster CA (standard webpki verification). This defeats an active man-in-the-middle: an
   attacker's cert is not CA-signed, so the handshake fails. `cluster_ca_path` is REQUIRED
   when `cluster_tls = on`, unless you set the explicit
   `cluster_tls_insecure_skip_verify = true` opt-out (which encrypts but does NOT verify the
   cert, so that only the secret keeps strangers out, and logs a loud boot warning).

Make the secret long and random, for example with `openssl rand -hex 32`: whoever a node
connects to can try guesses on its proof.

Recommended cluster posture (per node, same cert/CA/secret on all nodes):

```sh
IRONCACHE_CLUSTER_SECRET=$(cat /etc/ironcache/cluster.secret) \
IRONCACHE_CLUSTER_TLS=on \
IRONCACHE_CLUSTER_TLS_CERT_PATH=/etc/ironcache/cluster.cert.pem \
IRONCACHE_CLUSTER_TLS_KEY_PATH=/etc/ironcache/cluster.key.pem \
IRONCACHE_CLUSTER_CA_PATH=/etc/ironcache/cluster.cert.pem \
  ironcache server
```

You MAY set only `cluster_secret` without `cluster_tls` to authenticate a plaintext
bus. That keeps out who does not know the secret, but somebody on the way between two nodes
can still read the data and change it, so TLS + secret is the recommended pairing. Setting
neither in a clustered mode triggers the unauthenticated-bus warning.

Releases before 2026.1224 sent the secret itself in this handshake. They and this version do
not talk to each other, so a cluster with a secret is upgraded as a whole, and gets a new
secret on that occasion ([`docs/UPGRADE.md`](UPGRADE.md), "From an older release: all nodes at
once").

## 4. Certificate rotation

### 4.1 Client listener: hot reload on `SIGHUP` (#563)

**The client-listener cert rotates with NO restart.** The rustls acceptor is held behind
an atomic `ArcSwap` (`crates/ironcache-runtime/src/tls.rs`, `ReloadableAcceptor`), and the
binary catches `SIGHUP` and re-reads the certificate when `tls = on`
(`crates/ironcache/src/serve.rs`, `reload_on_sighup`). To rotate:

1. Write the new cert + key to the SAME configured `tls_cert_path` / `tls_key_path`.
2. Send the node `SIGHUP` (for example `kill -HUP <pid>`, or `nginx`/`haproxy`-style from
   your process manager).

On `SIGHUP` the node re-reads those paths, rebuilds and validates the `ServerConfig`, and
atomically publishes it. Every handshake started AFTER the reload presents the new cert;
every in-flight connection keeps the cert it handshook with (rustls config is
per-handshake), so **no existing connection is dropped**. The outcome is logged (a success
line, or the failure reason).

**Fail-safe:** a bad, missing, or mismatched replacement is REJECTED. The reload logs the
error and KEEPS the previous good cert live, so a fat-fingered rotation never tears down
the listener or breaks existing TLS. Re-issue a valid pair and `SIGHUP` again.

`SIGHUP` can be sent repeatedly, so successive rotations each take effect. The reload reads
the SAME configured paths (it does not accept new paths at runtime); to change the paths
themselves, restart with the new config.

### 4.2 Cluster bus / replication: still restart-only

The intra-cluster (`cluster_tls`) acceptor + connector are still built ONCE at boot and
cloned onto every dial / accept (`crates/ironcache/src/raft_boot.rs`,
`build_cluster_security`); `SIGHUP` does NOT reload them (extending the same `ArcSwap`
mechanism to the bus + repl dials is a documented follow-up). So a node needs a restart to use
other files. Restart one node after the other, and go on only when `/readyz` of the last one
says that it is ready again.

A node accepts what an authority in its `cluster_ca_path` has signed. That file may have more
than one of them.

**If a CA has signed the certs of the nodes,** and signs the new ones too: write the new cert +
key of a node to the configured paths, and restart it. The others accept both.

**If all nodes have the same self-signed cert,** the new one is a new authority. A node that
only knows one of the two refuses the nodes with the other one, and they refuse it. So all
nodes have to know both, before the first one shows the new cert:

1. Write both certs into one file (`cat old.cert.pem new.cert.pem > cluster.ca.pem`). On each
   node, set `cluster_ca_path` to that file, and restart it.
2. When all of them are back: on each node, write the new cert + key to
   `cluster_tls_cert_path` and `cluster_tls_key_path`, and restart it.
3. When all of them have the new cert, `cluster_ca_path` can be the new cert alone. That is
   only needed if somebody else may have the old key.

A change of the CA goes the same way: first both authorities everywhere, then the certs, and
at the end only the new authority. With the Helm chart, the three steps are values of
`clusterTls`: first `ca`, then `cert` and `key`, then `ca` again. Its pods do not restart on
their own when only these values change (`kubectl rollout restart statefulset <name>`).

Rotate before the old cert expires. From then on, no node accepts a new connection to a node
with this cert. The nodes keep the connections that they have, so nobody may notice until the
next restart.

## 5. Version and cipher floor

- TLS 1.3 preferred, TLS 1.2 accepted; SSLv3 / TLS 1.0 / TLS 1.1 refused (rustls
  construction, `tls12` feature on). A node that dials another one insists on TLS 1.3.
- Cipher suites are rustls' vetted defaults (not operator-tuned).
- Crypto provider: `ring` (pinned at the workspace level for a reproducible
  musl / aarch64 static cross-build). rustls' handshake RNG is transport entropy and
  does not cross the ADR-0003 determinism boundary.

## References

- Design rationale: `docs/design/TLS.md` (issue #105).
- Trust boundaries + accepted risks: `docs/THREAT_MODEL.md`, `SECURITY.md`.
- Deployment: `DEPLOY.md` section 6 (auth and TLS).
- Code: `crates/ironcache-runtime/src/tls.rs` (the TLS layer),
  `crates/ironcache/src/serve.rs` (client-listener wiring),
  `crates/ironcache/src/raft_boot.rs` + `crates/ironcache-clusterbus/src/security.rs`
  (cluster bus + repl), `crates/ironcache/src/cluster_bus.rs` (the unauthenticated-bus
  warning), `crates/ironcache-config/src/lib.rs` (the config fields).
- Hot client-listener cert reload: #563 (`ReloadableAcceptor` + `SIGHUP`); extending the
  same swap to the cluster bus / repl dials is the remaining follow-up.
