// SPDX-License-Identifier: MIT OR Apache-2.0
//! Embedded transport TLS for the CLIENT listener (#105, docs/design/TLS.md).
//!
//! This is the pure-Rust TLS layer that wraps an accepted client connection: rustls
//! (via tokio-rustls) terminates TLS 1.2/1.3 IN-PROCESS, so the single static binary
//! stays the whole deployment with no OpenSSL, no C TLS library, and no sidecar
//! (ADR-0017, CLI_BINARY.md #81). The crypto provider is `ring` (pinned at the
//! workspace level, NOT the aws-lc-rs default that needs cmake), keeping the
//! musl/aarch64 cross-build reproducible.
//!
//! ## Where this plugs in (and what stays byte-unchanged)
//!
//! The [`crate::Runtime`] trait's `Stream` associated type is UNCHANGED (`TcpStream`):
//! the cluster-bus / replication node-to-node links (REPLICATION.md, HA-7) keep
//! talking raw `Runtime::Stream`, so this client-TLS layer does NOT touch them (their
//! TLS is a documented follow-up). Instead, the CLIENT serve loop reads/writes a
//! [`ClientStream`] -- an enum of either the plain [`tokio::net::TcpStream`] (the
//! DEFAULT, `tls = off`) or a [`tokio_rustls::server::TlsStream`]. The plain variant's
//! [`ClientStream::receive`] / [`ClientStream::send`] only pass everything on to the
//! `TcpStream`; the TLS variant pays the rustls record framing only when TLS is configured.
//!
//! ## Determinism boundary (ADR-0003)
//!
//! TLS is real transport I/O on the runtime/accept seam, NOT a clock/RNG-on-the-engine
//! concern. rustls' own handshake RNG (ring -> getrandom) is TRANSPORT entropy that
//! never reaches the DST-verified command core, so it does not cross the determinism
//! boundary. The grep invariant-lint deliberately excludes `ironcache-runtime` (the
//! I/O seam) for exactly this reason.

use crate::both_ways::{self, Meanwhile};
use crate::{IoBuf, RecvResult};
use arc_swap::ArcSwap;
use rustls_pki_types::pem::PemObject;
use std::io;
use std::os::fd::{AsFd, BorrowedFd};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor as RustlsAcceptor;
use tokio_rustls::TlsConnector as RustlsConnector;
use tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use tokio_rustls::rustls::client::{WebPkiServerVerifier, verify_server_name};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use tokio_rustls::rustls::server::ParsedCertificate;
use tokio_rustls::rustls::{
    self, AlertDescription, CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore,
    ServerConfig, SignatureScheme,
};
use tokio_rustls::server::TlsStream;

/// Errors building the TLS server configuration from the configured cert/key PEM.
///
/// Distinct from a per-connection handshake failure (which is a plain
/// [`std::io::Error`] surfaced by [`accept_tls`]): these are BOOT-time configuration
/// faults -- a missing/unreadable file, a PEM with no cert or no key, or a key rustls
/// rejects -- so the binary can fail boot with a clear message rather than starting a
/// listener that rejects every handshake.
#[derive(Debug)]
pub enum TlsConfigError {
    /// The cert or key file could not be read.
    Io {
        /// The path that failed to read.
        path: String,
        /// The underlying I/O error rendered.
        source: io::Error,
    },
    /// The PEM parsed but contained no usable item of the expected kind.
    Pem {
        /// The path whose PEM was empty/malformed.
        path: String,
        /// What was missing (e.g. "no certificates", "no private key").
        reason: String,
    },
    /// rustls rejected the assembled cert chain + key (bad key, mismatch, etc.).
    Rustls(rustls::Error),
    /// A server can't have this name.
    Name(String),
}

impl std::fmt::Display for TlsConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TlsConfigError::Io { path, source } => {
                write!(f, "reading TLS material from {path}: {source}")
            }
            TlsConfigError::Pem { path, reason } => {
                write!(f, "TLS PEM at {path}: {reason}")
            }
            TlsConfigError::Rustls(e) => write!(f, "rustls rejected the TLS config: {e}"),
            TlsConfigError::Name(name) => {
                write!(
                    f,
                    "{name:?} is neither the name of a host nor an IP address"
                )
            }
        }
    }
}

impl std::error::Error for TlsConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            TlsConfigError::Io { source, .. } => Some(source),
            TlsConfigError::Rustls(e) => Some(e),
            TlsConfigError::Pem { .. } | TlsConfigError::Name(_) => None,
        }
    }
}

/// Build a [`tokio_rustls::TlsAcceptor`] from the cert-chain and private-key PEM files
/// at `cert_path` / `key_path` (#105, docs/design/TLS.md "Cert/key config").
///
/// The result is server-auth ONLY (no client-certificate verification; mTLS is a
/// documented follow-up, docs/design/TLS.md "Optional mutual TLS"). rustls' default
/// [`ServerConfig`] excludes SSLv3/TLS1.0/TLS1.1 by construction, so the negotiated
/// floor is TLS 1.2 with TLS 1.3 preferred and the cipher suites are rustls' vetted
/// defaults (TLS.md version/cipher floor). The acceptor is cheap to clone (an `Arc`
/// inside), so the boot wiring builds it ONCE and clones it onto every shard.
///
/// # Errors
///
/// Returns [`TlsConfigError`] if a file cannot be read, the cert PEM has no
/// certificate, the key PEM has no private key, or rustls rejects the pair.
pub fn build_acceptor(cert_path: &str, key_path: &str) -> Result<RustlsAcceptor, TlsConfigError> {
    Ok(RustlsAcceptor::from(build_server_config(
        cert_path, key_path,
    )?))
}

/// Parse the cert-chain + private-key PEM at `cert_path` / `key_path` into a rustls
/// [`ServerConfig`] (the reload-friendly CORE that both [`build_acceptor`] and
/// [`ReloadableAcceptor`] share).
///
/// Factored out so the hot cert reload (#563) can re-run EXACTLY the boot-time validation -- the
/// same PEM load, the same rustls `with_single_cert` acceptance -- and only publish the result if
/// it succeeds. Returns an owned `Arc<ServerConfig>` so the caller can either wrap it in a
/// [`RustlsAcceptor`] once (boot) or atomically swap it behind a [`ReloadableAcceptor`] (reload).
///
/// # Errors
///
/// Returns [`TlsConfigError`] if a file cannot be read, the cert PEM has no certificate, the key
/// PEM has no private key, or rustls rejects the pair (a mismatched cert/key).
pub fn build_server_config(
    cert_path: &str,
    key_path: &str,
) -> Result<Arc<ServerConfig>, TlsConfigError> {
    let certs = load_certs(cert_path)?;
    let key = load_key(key_path)?;
    let config = ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(TlsConfigError::Rustls)?;
    Ok(Arc::new(config))
}

/// A hot-reloadable TLS acceptor for the CLIENT listener: the current rustls [`ServerConfig`] held
/// behind a lock-free [`ArcSwap`], so a certificate rotation can be applied WITHOUT a restart
/// (#563, docs/TLS.md "Certificate rotation").
///
/// The boot wiring builds ONE of these from the configured cert/key PEM and clones the cheap handle
/// (an `Arc` bump) onto every connection's serve closure, exactly as it used to clone the bare
/// [`RustlsAcceptor`]. Each accepted connection reads the CURRENT config via [`Self::acceptor`]
/// right before its handshake, so:
///
/// * a SIGHUP-triggered [`Self::reload_from_paths`] atomically PUBLISHES a freshly parsed config
///   (a single atomic pointer store) that every SUBSEQUENT handshake picks up, while
/// * every in-flight connection keeps the [`ServerConfig`] it already handshook with (rustls
///   config is per-handshake), so a reload NEVER drops or disturbs an existing connection.
///
/// The reload is FAIL-SAFE: [`Self::reload_from_paths`] re-runs the full boot-time validation and
/// only swaps on success; a bad/missing/mismatched replacement returns the error and leaves the
/// previous good config live (the caller logs and keeps serving).
///
/// `ArcSwap`'s read side is lock-free + wait-free, so the per-accept load never contends with a
/// shard's hot path; the store is a single atomic swap, so the rare reload never blocks an accept.
/// The handle is `Send + Sync + Clone`, safe to share across the shard threads (ADR-0002).
#[derive(Clone)]
pub struct ReloadableAcceptor {
    /// The published config. `Arc<ArcSwap<..>>` (not a bare `ArcSwap`) so [`Clone`] shares the SAME
    /// swap cell across every shard's serve closure: a reload on the shared cell is seen by all.
    config: Arc<ArcSwap<ServerConfig>>,
}

impl ReloadableAcceptor {
    /// Wrap an already-built [`ServerConfig`] (the config the boot acceptor was built from).
    #[must_use]
    pub fn new(config: Arc<ServerConfig>) -> Self {
        Self {
            config: Arc::new(ArcSwap::from(config)),
        }
    }

    /// Build from the cert/key PEM at `cert_path` / `key_path` (the BOOT path: identical validation
    /// to [`build_acceptor`], just held reloadably).
    ///
    /// # Errors
    ///
    /// Returns [`TlsConfigError`] on the same faults as [`build_server_config`].
    pub fn from_paths(cert_path: &str, key_path: &str) -> Result<Self, TlsConfigError> {
        Ok(Self::new(build_server_config(cert_path, key_path)?))
    }

    /// The acceptor for the NEXT handshake: loads the CURRENTLY published config and wraps it in a
    /// [`RustlsAcceptor`]. Called once per accepted connection, right before [`accept_tls`]. Cheap:
    /// a lock-free `ArcSwap` load plus an `Arc` bump into the acceptor.
    #[must_use]
    pub fn acceptor(&self) -> RustlsAcceptor {
        RustlsAcceptor::from(self.config.load_full())
    }

    /// Atomically PUBLISH a new config (the reload commit). A single atomic pointer store; every
    /// handshake started AFTER it returns uses `config`, every in-flight one is undisturbed.
    pub fn store(&self, config: Arc<ServerConfig>) {
        self.config.store(config);
    }

    /// Re-read the cert/key PEM at `cert_path` / `key_path` and, only if it parses + rustls accepts
    /// it, atomically swap it in (#563). On ANY error the CURRENT config is retained untouched (the
    /// listener is never torn down) and the error is returned for the caller to log -- the
    /// fail-safe the acceptance test asserts.
    ///
    /// # Errors
    ///
    /// Returns [`TlsConfigError`] if the new material cannot be read/parsed or rustls rejects it; in
    /// that case NO swap happens.
    pub fn reload_from_paths(&self, cert_path: &str, key_path: &str) -> Result<(), TlsConfigError> {
        // Build (and validate) BEFORE the swap: if this fails we return without having touched the
        // published config, so the previous good cert stays live.
        let config = build_server_config(cert_path, key_path)?;
        self.store(config);
        Ok(())
    }
}

/// Read and parse the PEM cert CHAIN at `path` into rustls' owned DER certificates, via
/// `rustls-pki-types`' own `PemObject` parser (the maintained successor to the archived
/// rustls-pemfile, RUSTSEC-2025-0134). A leaf-first chain with any intermediates is supported
/// (every `CERTIFICATE` block is taken in file order). Errors if the file is unreadable, the PEM
/// is malformed, or it holds no certificate.
fn load_certs(path: &str) -> Result<Vec<CertificateDer<'static>>, TlsConfigError> {
    let pem = std::fs::read(path).map_err(|e| TlsConfigError::Io {
        path: path.to_owned(),
        source: e,
    })?;
    // `pem_slice_iter` yields every CERTIFICATE block in file order; a malformed block surfaces as
    // a parse error (mapped to a Pem error) rather than being silently skipped.
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&pem)
        .collect::<Result<_, _>>()
        .map_err(|e| TlsConfigError::Pem {
            path: path.to_owned(),
            reason: format!("malformed certificate PEM: {e}"),
        })?;
    if certs.is_empty() {
        return Err(TlsConfigError::Pem {
            path: path.to_owned(),
            reason: "no certificates found (expected at least one PEM CERTIFICATE block)"
                .to_owned(),
        });
    }
    Ok(certs)
}

/// Read and parse the PEM PRIVATE KEY at `path`, accepting PKCS#8, RSA (PKCS#1), and SEC1 (EC)
/// encodings (`PrivateKeyDer::from_pem_slice` takes the FIRST key block of any of those forms).
/// Errors if the file is unreadable, the PEM is malformed, or it holds no private key.
fn load_key(path: &str) -> Result<PrivateKeyDer<'static>, TlsConfigError> {
    let pem = std::fs::read(path).map_err(|e| TlsConfigError::Io {
        path: path.to_owned(),
        source: e,
    })?;
    PrivateKeyDer::from_pem_slice(&pem).map_err(|e| TlsConfigError::Pem {
        path: path.to_owned(),
        reason: format!("no usable private key (expected a PKCS#8, RSA, or SEC1 PEM block): {e}"),
    })
}

/// The maximum time a client may take to complete the TLS handshake before the connection
/// is dropped. Bounds the slow-loris vector: half-open handshakes cannot accumulate and
/// exhaust the per-shard serve tasks. Ten seconds matches the common industry default
/// (e.g. the `tls-listener` crate) and is generous for a legitimate client.
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Perform the TLS server handshake on a freshly accepted [`TcpStream`], returning a
/// [`ClientStream::Tls`] the serve loop reads/writes transparently.
///
/// This is called RIGHT AFTER `accept` and BEFORE the RESP loop: a client that connects
/// in plaintext to a TLS port fails the handshake here (returning `Err`), so it is
/// REJECTED (the connection is dropped) rather than hung. The `TlsStream` is boxed
/// because it is much larger than the plain `TcpStream` variant, keeping the enum small
/// for the common plaintext case.
///
/// # Errors
///
/// Returns the [`std::io::Error`] from a failed handshake (a non-TLS client, an
/// untrusted client cert if mTLS were on, an unsupported protocol version, etc.), or a
/// [`std::io::ErrorKind::TimedOut`] error if the handshake does not complete within
/// [`HANDSHAKE_TIMEOUT`].
pub async fn accept_tls(acceptor: &RustlsAcceptor, tcp: TcpStream) -> io::Result<ClientStream> {
    // Bound the handshake: a client that completes the TCP connect but then dribbles or
    // never sends a valid ClientHello would otherwise pin this per-shard serve task
    // forever (tokio-rustls imposes no handshake timeout of its own), which is a classic
    // slow-loris DoS that is especially cheap against the thread-per-core runtime. After
    // the bound the connection is dropped, freeing the slot.
    let tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS handshake timed out"))??;
    Ok(ClientStream::Tls(Box::new(tls)))
}

/// How many bytes a TLS stream gets at once. It encrypts and sends no more than that in one step anyway. But with more, it would
/// go on to the next step by itself for as long as the socket has room, and nobody could look in between whether the rest may
/// still be sent ([`Meanwhile::may_go_on`]).
const PIECE: usize = 64 * 1024;

/// The stream the CLIENT serve loop reads/writes: either a plain TCP connection (the
/// DEFAULT, `tls = off`) or a rustls-terminated TLS connection (`tls = on`).
///
/// The serve loop is written against THIS type (its [`Self::receive`] / [`Self::send`])
/// instead of the raw [`crate::Runtime`] methods, so a single loop serves both
/// transports.
#[derive(Debug)]
pub enum ClientStream {
    /// A plaintext client connection (the default). Byte-identical to the pre-TLS path.
    Plain(TcpStream),
    /// A rustls-terminated TLS client connection. Boxed (a `TlsStream` is large) to keep
    /// the enum small for the common plaintext case.
    Tls(Box<TlsStream<TcpStream>>),
}

impl ClientStream {
    /// Wrap a plain accepted TCP stream WITHOUT TLS (the `tls = off` default path).
    #[must_use]
    pub fn plain(tcp: TcpStream) -> Self {
        ClientStream::Plain(tcp)
    }

    /// Wait for what the peer sends next, add it to `buf`, and return how many bytes that were. 0 means
    /// that the peer has closed the connection.
    ///
    /// This can be given up at any time: as long as it has not returned, nothing has been taken from the
    /// stream.
    ///
    /// # Errors
    ///
    /// Propagates the underlying read error.
    pub async fn receive(&mut self, buf: &mut Vec<u8>) -> io::Result<usize> {
        match self {
            ClientStream::Plain(s) => both_ways::receive(s, buf).await,
            ClientStream::Tls(s) => both_ways::receive(s, buf).await,
        }
    }

    /// Write all of `buf`, then hand the buffer back EMPTY, so the caller can fill it again
    /// without a new allocation. It must come back empty: whatever is still in the caller's
    /// buffer goes out with the next send, and the client would get the same reply twice.
    ///
    /// As long as the peer does not take it, what it sends itself goes to `meanwhile`.
    ///
    /// # Errors
    ///
    /// Propagates the underlying write error. It is also an error if the peer sends too much.
    pub async fn send(
        &mut self,
        mut buf: Vec<u8>,
        meanwhile: Meanwhile<'_>,
    ) -> io::Result<Vec<u8>> {
        match self {
            ClientStream::Plain(s) => {
                both_ways::write_all(s, &buf, usize::MAX, |_| false, meanwhile).await?;
            }
            ClientStream::Tls(s) => {
                // If the socket is full, rustls still has the end of what it has encrypted.
                let keeps_some = |s: &TlsStream<TcpStream>| s.get_ref().1.wants_write();
                both_ways::write_all(s.as_mut(), &buf, PIECE, keeps_some, meanwhile).await?;
            }
        }
        buf.clear();
        Ok(buf)
    }
}

/// The TCP connection, also below TLS.
impl AsFd for ClientStream {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            ClientStream::Plain(s) => s.as_fd(),
            ClientStream::Tls(s) => s.get_ref().0.as_fd(),
        }
    }
}

/// Write all of `bytes` to a TLS stream, and get them on their way.
///
/// A write is done once rustls has taken the bytes. If the socket is full at that moment, the end of
/// them stays in its buffer until something else is written, and the peer waits for it in vain.
async fn write_all_out<S>(stream: &mut S, bytes: &[u8]) -> io::Result<()>
where
    S: tokio::io::AsyncWrite + Unpin,
{
    stream.write_all(bytes).await?;
    stream.flush().await
}

// ===========================================================================
// Intra-cluster transport security (PROD-3): TLS for the node-to-node links (the Raft
// cluster-bus RAFTMSG control plane and the replication stream), which are plaintext and
// unauthenticated by default. Reuses the building blocks above (the `ring` provider
// pinning, the bounded handshake-timeout pattern, the PEM loaders) and adds the CLIENT
// side rustls handshake the dial path needs, so a single static binary (no C TLS library)
// secures both transports.
//
// Threat model addressed: an attacker on the network can FORGE consensus messages
// (fake AppendEntries / RequestVote to hijack the cluster) or SIPHON the entire
// keyspace off the replication stream. TLS encrypts + integrity-protects the link, and
// the nodes prove to each other that they know the shared cluster secret
// (`crate::peer_auth`), so a party lacking the secret is dropped even if it can reach
// the port and complete a TLS handshake. mTLS with a cluster CA (client-cert
// verification) is a documented stronger follow-up.
// ===========================================================================

/// Compare two byte slices in CONSTANT TIME (no data-dependent early-out), for a secret that somebody
/// has sent (the console's token). A naive `==` leaks a timing side-channel (it returns on the first
/// differing byte), letting a network attacker recover the secret prefix-by-prefix; this folds EVERY
/// byte pair into an XOR accumulator and only tests it at the end, examining all bytes regardless
/// of an early mismatch. A length difference short-circuits (the secret length is not
/// itself secret, and the loop needs equal lengths); the accumulator is read through
/// [`std::hint::black_box`] so the optimizer cannot prove the loop short-circuitable and
/// re-introduce a data-dependent exit. Hand-rolled (no `subtle` dep) to keep the I/O
/// seam dependency-light, mirroring `ironcache_server`'s `check_auth` compare.
#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut acc: u8 = 0;
    for (x, y) in a.iter().zip(b.iter()) {
        acc |= x ^ y;
    }
    std::hint::black_box(acc) == 0
}

/// The SERVER name the cluster TLS CLIENT presents in its handshake SNI / verifies the
/// peer cert against. Intra-cluster certs are operated as a single self-signed / cluster
/// cert (not per-host public-CA certs), so a fixed logical name is used on both sides;
/// peer IDENTITY is established by the shared secret and the cluster CA,
/// not by hostname matching against a public PKI. A stable constant keeps the client config
/// buildable once and cloned onto every dial.
pub const CLUSTER_TLS_SERVER_NAME: &str = "ironcache-cluster";

/// Build the rustls CLIENT configuration the intra-cluster DIAL path uses to wrap a freshly
/// connected `TcpStream` (the bus `send_to_peer` dial and the replica/importer dial).
///
/// When `ca_path` is `Some`, the peer (server) certificate is VERIFIED against the cluster CA root
/// loaded from that PEM: this is the standard rustls webpki verification (the DEFAULT secure posture
/// when cluster TLS is on), so a server presenting a cert NOT signed by the cluster CA fails the
/// handshake: a node does not even begin to talk to somebody without such a cert.
/// A single shared self-signed cert pointed at by BOTH the cert path and `ca_path` verifies against
/// itself -- the simple no-PKI-but-secure deployment.
///
/// When `ca_path` is `None` the configuration depends on `insecure_skip_verify`:
/// * `false` (the default): this is REJECTED -- callers must supply a CA when TLS is on, enforced by
///   `Config::validate`. This branch returns a [`TlsConfigError`] so a programmatic caller that
///   bypasses validation still cannot silently build an unverified dialer.
/// * `true` (the explicit, NOT-recommended opt-out): an accept-any-cert verifier is installed (the
///   link is still ENCRYPTED but the TLS layer does NOT authenticate the peer) and a LOUD boot-time
///   warning is emitted. Peer authentication then rests solely on the shared secret
///   ([`crate::peer_auth`]). Somebody in the middle does not learn it, and cannot get in between, but
///   gets something to try guesses on.
///
/// Both ends are nodes of ours, so this end insists on TLS 1.3.
///
/// The accept-any verifier is deliberately scoped to the cluster transport (never the public client
/// listener) and only ever reachable through the explicit insecure opt-out.
///
/// # Errors
///
/// Returns [`TlsConfigError`] if the CA file cannot be read, its PEM holds no certificate, rustls
/// rejects the assembled root store, or `ca_path` is `None` without the explicit
/// `insecure_skip_verify` opt-out.
pub fn build_cluster_client_config(
    ca_path: Option<&str>,
    insecure_skip_verify: bool,
) -> Result<RustlsConnector, TlsConfigError> {
    let builder = ClientConfig::builder_with_protocol_versions(&[&rustls::version::TLS13]);
    let config = match ca_path {
        Some(ca) => {
            // The DEFAULT secure path: verify the peer cert against the cluster CA (webpki). An
            // attacker without a CA-signed cert cannot complete the handshake.
            let roots = load_root_store(ca)?;
            builder.with_root_certificates(roots).with_no_client_auth()
        }
        None if insecure_skip_verify => {
            // The EXPLICIT insecure opt-out only: encrypted but the peer cert is NOT verified. Warn
            // loudly so an operator running this in production sees it.
            tracing::warn!(
                "cluster TLS peer cert verification DISABLED \
                 (cluster_tls_insecure_skip_verify); only the cluster_secret keeps strangers out, so it \
                 must be long and random"
            );
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert))
                .with_no_client_auth()
        }
        None => {
            // No CA and no explicit insecure opt-out: refuse to build an unverified dialer. This
            // mirrors (and backstops) Config::validate so the accept-any verifier is NEVER installed
            // silently.
            return Err(TlsConfigError::Pem {
                path: "<cluster_ca_path>".to_owned(),
                reason: "a cluster CA is required to verify peer certs when cluster TLS is on; \
                         set cluster_ca_path (a shared self-signed cert may be its own CA), or set \
                         cluster_tls_insecure_skip_verify=true to run encrypted-but-unverified \
                         (NOT recommended -- only the cluster_secret keeps strangers out then)"
                    .to_owned(),
            });
        }
    };
    Ok(RustlsConnector::from(Arc::new(config)))
}

/// Load a CA cert PEM at `path` into a rustls [`RootCertStore`] (every `CERTIFICATE` block is
/// added as a trust anchor), for verifying the intra-cluster peer cert against a cluster CA.
fn load_root_store(path: &str) -> Result<RootCertStore, TlsConfigError> {
    let certs = load_certs(path)?;
    let mut roots = RootCertStore::empty();
    for cert in certs {
        roots.add(cert).map_err(TlsConfigError::Rustls)?;
    }
    Ok(roots)
}

/// How the other nodes of a cluster judge the certificate of a node ([`judge_cluster_certificate`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Judgement {
    /// They accept it.
    Good,
    /// They refuse it now, for this reason. That can change with the time, or if they trust other authorities than this node.
    NotNow(String),
    /// They always refuse it, for this reason.
    Never(String),
}

/// Look at the certificate in `cert_path`, which this node shows the others, as one of them does that trusts the
/// authorities in `ca_path`.
///
/// A node with a certificate that is no good can reach the others, but none of them can reach it, and only their logs would
/// say why.
///
/// # Errors
///
/// One of the files can't be read, or there is no certificate in it.
pub fn judge_cluster_certificate(
    cert_path: &str,
    ca_path: &str,
) -> Result<Judgement, TlsConfigError> {
    let certs = load_certs(cert_path)?;
    let roots = Arc::new(load_root_store(ca_path)?);
    let verifier = WebPkiServerVerifier::builder(roots).build();
    let verifier = verifier.map_err(|e| TlsConfigError::Pem {
        path: ca_path.to_owned(),
        reason: e.to_string(),
    })?;
    // The other certificates in the file lead from this one to an authority.
    let (own, others) = (&certs[0], &certs[1..]);
    let name = ServerName::try_from(CLUSTER_TLS_SERVER_NAME).expect("it is a good name");
    let judgement = match verifier.verify_server_cert(own, others, &name, &[], UnixTime::now()) {
        Ok(_) => Judgement::Good,
        Err(rustls::Error::InvalidCertificate(why)) => match why {
            // It is the second one if there is an authority of the same name, but with another key.
            CertificateError::UnknownIssuer | CertificateError::BadSignature => {
                Judgement::NotNow(format!("no authority in '{ca_path}' has signed it"))
            }
            CertificateError::ExpiredContext { .. }
            | CertificateError::NotValidYetContext { .. } => Judgement::NotNow(why.to_string()),
            // This is the most likely mistake.
            why if is_that_of_an_authority(&why) => Judgement::Never(
                "it is marked as that of an authority (CA:TRUE). `openssl req -x509` does that unless it is told \
                 -addext \"basicConstraints=critical,CA:FALSE\""
                    .to_owned(),
            ),
            why => Judgement::Never(why.to_string()),
        },
        Err(why) => Judgement::Never(why.to_string()),
    };
    Ok(judgement)
}

/// Whether a server's certificate is refused because it is marked as that of an authority. The library has no name of its
/// own for that.
fn is_that_of_an_authority(why: &CertificateError) -> bool {
    matches!(why, CertificateError::Other(why) if why.to_string() == "CaUsedAsEndEntity")
}

/// How a client of a server, such as `ironcache upgrade`, connects with TLS and makes sure that it is the right server.
/// Unlike the nodes among themselves ([`build_cluster_client_config`]), it looks for the name of the server in the
/// certificate, and also accepts TLS 1.2.
#[derive(Clone)]
pub struct ClientTls {
    connector: RustlsConnector,
    name: ServerName<'static>,
}

impl ClientTls {
    /// Talk only to a server that has a certificate for `name` (that of a host, or an IP address) which one of the
    /// authorities in the file `ca_path` has signed, or which is in this file itself.
    ///
    /// # Errors
    ///
    /// The file can't be read or has no certificate that can be used, or this is no name.
    pub fn new(ca_path: &str, name: &str) -> Result<Self, TlsConfigError> {
        let certs = load_certs(ca_path)?;
        let mut roots = RootCertStore::empty();
        // The file with all authorities that a system trusts may have some that the library can't read.
        roots.add_parsable_certificates(certs.iter().cloned());
        let library = WebPkiServerVerifier::builder(Arc::new(roots)).build();
        let library = library.map_err(|e| TlsConfigError::Pem {
            path: ca_path.to_owned(),
            reason: e.to_string(),
        })?;
        Self::with_verifier(Arc::new(KnownServer { library, certs }), name)
    }

    /// Talk to every server. Nobody can listen, but whoever gets in between can read everything, also the password.
    ///
    /// # Errors
    ///
    /// This is no name.
    pub fn with_anybody(name: &str) -> Result<Self, TlsConfigError> {
        Self::with_verifier(Arc::new(AcceptAnyServerCert), name)
    }

    fn with_verifier(
        verifier: Arc<dyn ServerCertVerifier>,
        name: &str,
    ) -> Result<Self, TlsConfigError> {
        let name = ServerName::try_from(name.to_owned())
            .map_err(|_| TlsConfigError::Name(name.to_owned()))?;
        let config = ClientConfig::builder().dangerous();
        let config = config.with_custom_certificate_verifier(verifier);
        let connector = RustlsConnector::from(Arc::new(config.with_no_client_auth()));
        Ok(Self { connector, name })
    }

    /// Begin to talk TLS over this new connection.
    ///
    /// # Errors
    ///
    /// It is the wrong server, or it does not speak TLS, or it does not answer within [`HANDSHAKE_TIMEOUT`].
    pub async fn connect(&self, tcp: TcpStream) -> io::Result<SecureStream> {
        shake_hands(&self.connector, self.name.clone(), tcp)
            .await
            .map_err(|e| {
                let said = e.get_ref().and_then(|e| e.downcast_ref());
                match said {
                    Some(rustls::Error::InvalidMessage(_)) => {
                        io::Error::new(e.kind(), "the server does not speak TLS")
                    }
                    _ => e,
                }
            })
    }
}

/// How to connect with the server at `address`. With a file of authorities (`ca`), it is with TLS, and the server needs a
/// certificate that one of them has signed, for `name` or else for the host in the address. If it `takes_any`, it is with
/// TLS, too, but every certificate is good enough. Otherwise it is without TLS.
///
/// # Errors
/// The file is no good, or this is no name.
pub fn tls_for(
    address: &str,
    ca: Option<&Path>,
    name: Option<&str>,
    takes_any: bool,
) -> Result<Option<ClientTls>, TlsConfigError> {
    let host = address.rsplit_once(':').map_or(address, |(host, _)| host);
    let name = name.unwrap_or(host.trim_matches(['[', ']']));
    match ca {
        Some(ca) => ClientTls::new(&ca.to_string_lossy(), name).map(Some),
        None if takes_any => ClientTls::with_anybody(name).map(Some),
        None => Ok(None),
    }
}

/// Judges as the library does, except that a certificate from the file of the user is good whoever has signed it, because
/// it is the very one that the client was told to trust. It may also be marked as that of an authority: `openssl req -x509`
/// does that unless it is told not to, and most clients accept it.
#[derive(Debug)]
struct KnownServer {
    library: Arc<WebPkiServerVerifier>,
    /// What is in the file.
    certs: Vec<CertificateDer<'static>>,
}

impl ServerCertVerifier for KnownServer {
    fn verify_server_cert(
        &self,
        own: &CertificateDer<'_>,
        others: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let library = &self.library;
        match library.verify_server_cert(own, others, name, ocsp_response, now) {
            Err(rustls::Error::InvalidCertificate(why))
                if self.certs.contains(own)
                    && (is_that_of_an_authority(&why)
                        || why == CertificateError::UnknownIssuer) =>
            {
                // The library has looked at the time before, and would have looked at the name later.
                verify_server_name(&ParsedCertificate::try_from(own)?, name)?;
                Ok(ServerCertVerified::assertion())
            }
            judgement => judgement,
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.library.verify_tls12_signature(message, cert, signed)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signed: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.library.verify_tls13_signature(message, cert, signed)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.library.supported_verify_schemes()
    }
}

/// A rustls server-certificate verifier that ACCEPTS any presented certificate, used ONLY for the
/// intra-cluster dial when no cluster CA is configured ([`build_cluster_client_config`] with
/// `ca_path = None`), and for a client that was told to ([`ClientTls::with_anybody`]). The link is
/// still encrypted; between nodes, the shared-secret handshake authenticates the peer. It is never
/// used by a CA-configured cluster.
#[derive(Debug)]
struct AcceptAnyServerCert;

impl ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        // Advertise the ring provider's full default scheme set so a tls12 or tls13 server cert is
        // accepted regardless of its signature algorithm (we accept the cert anyway).
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Perform the rustls CLIENT handshake on a freshly DIALED [`TcpStream`] (the intra-cluster dial:
/// the bus `send_to_peer` and the replica/importer dial), returning a [`SecureStream::ClientTls`]
/// the caller reads/writes transparently. Bounded by [`HANDSHAKE_TIMEOUT`] (the same slow-loris
/// bound the accept path uses) through tokio's timer: a server that completes the TCP connect but
/// then stalls the TLS handshake cannot pin the dialing task forever.
///
/// # Errors
///
/// Returns the [`std::io::Error`] from a failed handshake (an untrusted peer cert when a cluster
/// CA is configured, a plaintext / non-TLS server, an unsupported version), or a
/// [`std::io::ErrorKind::TimedOut`] if the handshake does not complete within [`HANDSHAKE_TIMEOUT`].
pub async fn connect_tls(connector: &RustlsConnector, tcp: TcpStream) -> io::Result<SecureStream> {
    let server_name = ServerName::try_from(CLUSTER_TLS_SERVER_NAME)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    shake_hands(connector, server_name, tcp).await
}

/// The handshake as the client of a server that should have this name, for at most [`HANDSHAKE_TIMEOUT`].
async fn shake_hands(
    connector: &RustlsConnector,
    name: ServerName<'static>,
    tcp: TcpStream,
) -> io::Result<SecureStream> {
    let tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, connector.connect(name, tcp))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS client handshake timed out"))??;
    Ok(SecureStream::ClientTls(Box::new(tls)))
}

/// Perform the rustls SERVER handshake on a freshly ACCEPTED [`TcpStream`] for the intra-cluster
/// LISTENER (the bus `RAFTMSG` listener and the replication source listener), returning a
/// [`SecureStream::ServerTls`]. Reuses [`accept_tls`]'s bounded-handshake machinery via the same
/// [`HANDSHAKE_TIMEOUT`]; a plaintext dialer to a TLS cluster port fails the handshake here and is
/// dropped (not hung).
///
/// # Errors
///
/// Returns the handshake [`std::io::Error`] or a [`std::io::ErrorKind::TimedOut`] on the bound.
pub async fn accept_cluster_tls(
    acceptor: &RustlsAcceptor,
    tcp: TcpStream,
) -> io::Result<SecureStream> {
    let tls = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "TLS server handshake timed out"))?
        .map_err(say_who_refuses)?;
    Ok(SecureStream::ServerTls(Box::new(tls)))
}

/// "Received fatal alert: `CertificateUnknown`" does not say whose certificate is no good, nor who thinks so.
fn say_who_refuses(e: io::Error) -> io::Error {
    use AlertDescription as Alert;
    let said = e.get_ref().and_then(|e| e.downcast_ref());
    let Some(rustls::Error::AlertReceived(alert)) = said else {
        return e;
    };
    match alert {
        Alert::BadCertificate
        | Alert::UnsupportedCertificate
        | Alert::CertificateRevoked
        | Alert::CertificateExpired
        | Alert::CertificateUnknown
        | Alert::UnknownCA
        // Somebody else has signed it.
        | Alert::DecryptError => {
            let text = format!("the other node refuses the certificate of this one ({alert:?})");
            io::Error::new(e.kind(), text)
        }
        _ => e,
    }
}

/// A node-to-node intra-cluster stream: either a plain TCP connection (the DEFAULT, cluster
/// transport security OFF -- byte-identical to before this layer) or a rustls-terminated TLS
/// connection (the CLIENT side from [`connect_tls`] on the dial, the SERVER side from
/// [`accept_cluster_tls`] on the listener).
///
/// The bus + repl transports read/write THROUGH this type (its [`Self::recv`] / [`Self::send`])
/// so a single code path serves both plaintext and TLS. The plaintext variant is a thin
/// passthrough to the same `TcpStream` read/write the tokio backend uses (owned-buffer model), so
/// the default-off path is byte-identical. The TLS variants are boxed (a `TlsStream` is large) to
/// keep the enum small for the common plaintext case.
#[derive(Debug)]
pub enum SecureStream {
    /// A plaintext node-to-node connection (the default, byte-identical to the pre-PROD-3 path).
    Plain(TcpStream),
    /// A rustls-terminated TLS connection from the CLIENT (dial) side.
    ClientTls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    /// A rustls-terminated TLS connection from the SERVER (listener) side.
    ServerTls(Box<TlsStream<TcpStream>>),
}

impl SecureStream {
    /// Wrap a plain stream WITHOUT TLS (the cluster-transport-security-OFF default path).
    #[must_use]
    pub fn plain(tcp: TcpStream) -> Self {
        SecureStream::Plain(tcp)
    }

    /// Read into the owned `buf` (owned-buffer model), appending to its existing contents, and
    /// return the buffer plus the byte count (0 = peer closed). The plaintext arm is the SAME read
    /// the tokio backend runs (byte-identical); the TLS arms read decrypted application bytes out
    /// of the rustls record layer.
    ///
    /// # Errors
    ///
    /// Propagates the underlying read error.
    pub async fn recv(&mut self, mut buf: Vec<u8>) -> io::Result<RecvResult<Vec<u8>>> {
        let start = IoBuf::len(&buf);
        let want = 16 * 1024;
        buf.resize(start + want, 0);
        let n = match self {
            SecureStream::Plain(s) => s.read(&mut buf[start..]).await?,
            SecureStream::ClientTls(s) => s.read(&mut buf[start..]).await?,
            SecureStream::ServerTls(s) => s.read(&mut buf[start..]).await?,
        };
        buf.truncate(start + n);
        Ok(RecvResult { buf, n })
    }

    /// Write all of `buf`, then RETURN the buffer (owned-buffer model). The plaintext arm is the
    /// SAME write the tokio backend runs; the TLS arms encrypt into rustls records.
    ///
    /// # Errors
    ///
    /// Propagates the underlying write error.
    pub async fn send(&mut self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        match self {
            SecureStream::Plain(s) => s.write_all(buf.as_ref()).await?,
            SecureStream::ClientTls(s) => write_all_out(s, &buf).await?,
            SecureStream::ServerTls(s) => write_all_out(s, &buf).await?,
        }
        Ok(buf)
    }

    /// Fill `bytes` with what comes next.
    pub(crate) async fn read_exact(&mut self, bytes: &mut [u8]) -> io::Result<()> {
        match self {
            SecureStream::Plain(s) => s.read_exact(bytes).await?,
            SecureStream::ClientTls(s) => s.read_exact(bytes).await?,
            SecureStream::ServerTls(s) => s.read_exact(bytes).await?,
        };
        Ok(())
    }

    /// 32 bytes that belong to this TLS connection and to no other one, and that only its two ends know
    /// (`tls-exporter` in RFC 9266). Without TLS they are all zero.
    pub(crate) fn channel_binding(&self) -> io::Result<[u8; 32]> {
        const LABEL: &[u8] = b"EXPORTER-Channel-Binding";
        let bytes = [0; 32];
        let exported = match self {
            SecureStream::Plain(_) => return Ok(bytes),
            SecureStream::ClientTls(s) => {
                let (_, session) = s.get_ref();
                session.export_keying_material(bytes, LABEL, Some(b""))
            }
            SecureStream::ServerTls(s) => {
                let (_, session) = s.get_ref();
                session.export_keying_material(bytes, LABEL, Some(b""))
            }
        };
        exported.map_err(io::Error::other)
    }

    fn inner(self: Pin<&mut Self>) -> Pin<&mut dyn Both> {
        match self.get_mut() {
            SecureStream::Plain(s) => Pin::new(s),
            SecureStream::ClientTls(s) => Pin::new(s),
            SecureStream::ServerTls(s) => Pin::new(s),
        }
    }
}

/// What all kinds of a [`SecureStream`] can do.
trait Both: AsyncRead + AsyncWrite + Unpin {}

impl<T: AsyncRead + AsyncWrite + Unpin> Both for T {}

/// With these two a connection can be split, to read and to write at the same time (`tokio::io::split`).
impl AsyncRead for SecureStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.inner().poll_read(cx, buf)
    }
}

/// With TLS the end of what has been written may stay here until there is a flush ([`write_all_out`]).
impl AsyncWrite for SecureStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.inner().poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.inner().poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.inner().poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::both_ways::nothing_comes;
    use crate::peer_auth::tests::{plain, tcp, tls};
    use std::cell::Cell;

    // A throwaway self-signed test cert + key generated ONCE with openssl and pasted here, so the
    // unit test is fully deterministic (no rcgen, no wall-clock/entropy in the test) and offline.
    // CN=ironcache-test, valid 100 years. It is used ONLY to exercise build_acceptor's PEM-load
    // and rustls-acceptance path; the wire-level round-trip lives in the ironcache crate's
    // tests/tls.rs against the real server.
    const TEST_CERT: &str = include_str!("../tests/tls/cert.pem");
    const TEST_KEY: &str = include_str!("../tests/tls/key.pem");

    /// Write `contents` to a uniquely-named temp file and return the path. Uses the process id +
    /// a per-call counter for the name (NO rand: deterministic-enough for a test fixture, and the
    /// determinism lint excludes this crate anyway). The file lives under the OS temp dir.
    fn temp_pem(tag: &str, contents: &str) -> std::path::PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "ironcache-tls-test-{tag}-{}-{n}.pem",
            std::process::id()
        ));
        std::fs::write(&path, contents).expect("write temp pem");
        path
    }

    #[test]
    fn build_acceptor_loads_valid_cert_and_key() {
        let cert = temp_pem("cert", TEST_CERT);
        let key = temp_pem("key", TEST_KEY);
        // `TlsAcceptor` is not `Debug`; map the Ok arm to () so a failure prints the error only.
        let built = build_acceptor(&cert.to_string_lossy(), &key.to_string_lossy()).map(|_| ());
        assert!(built.is_ok(), "valid cert+key should build: {built:?}");
        let _ = std::fs::remove_file(&cert);
        let _ = std::fs::remove_file(&key);
    }

    #[test]
    fn build_acceptor_missing_file_is_io_error() {
        // `TlsAcceptor` is not `Debug`, so map the Ok arm to () before asserting on the error.
        let key = temp_pem("key", TEST_KEY);
        let err = build_acceptor("/nonexistent/cert.pem", &key.to_string_lossy())
            .map(|_| ())
            .expect_err("a missing cert file must error");
        assert!(matches!(err, TlsConfigError::Io { .. }), "got {err:?}");
        let _ = std::fs::remove_file(&key);
    }

    #[test]
    fn build_acceptor_empty_cert_pem_is_pem_error() {
        // A PEM with a key but NO certificate block -> the "no certificates" PEM error.
        let cert = temp_pem("emptycert", "not a pem at all\n");
        let key = temp_pem("key", TEST_KEY);
        let err = build_acceptor(&cert.to_string_lossy(), &key.to_string_lossy())
            .map(|_| ())
            .expect_err("a cert PEM with no CERTIFICATE block must error");
        assert!(matches!(err, TlsConfigError::Pem { .. }), "got {err:?}");
        let _ = std::fs::remove_file(&cert);
        let _ = std::fs::remove_file(&key);
    }

    #[test]
    fn build_acceptor_no_key_is_pem_error() {
        // A key PEM with no private-key block -> the "no private key" PEM error.
        let cert = temp_pem("cert", TEST_CERT);
        let key = temp_pem("nokey", "garbage\n");
        let err = build_acceptor(&cert.to_string_lossy(), &key.to_string_lossy())
            .map(|_| ())
            .expect_err("a key PEM with no private key must error");
        assert!(matches!(err, TlsConfigError::Pem { .. }), "got {err:?}");
        let _ = std::fs::remove_file(&cert);
        let _ = std::fs::remove_file(&key);
    }

    #[test]
    fn reloadable_acceptor_swaps_config_and_keeps_old_on_bad_reload() {
        // #563 hot cert reload: a ReloadableAcceptor built from a valid cert/key exposes a
        // published ServerConfig; reload_from_paths with NEW valid material atomically PUBLISHES a
        // different config (Arc pointer changes), while a reload with BAD/missing material is
        // REJECTED and leaves the previous good config in place (fail-safe).
        let cert = temp_pem("cert", TEST_CERT);
        let key = temp_pem("key", TEST_KEY);
        let ra = ReloadableAcceptor::from_paths(&cert.to_string_lossy(), &key.to_string_lossy())
            .expect("valid cert+key builds a reloadable acceptor");
        // The initially published config.
        let first = ra.config.load_full();

        // Reload from the SAME (still valid) material: it parses + rustls accepts it, so a NEW
        // Arc<ServerConfig> is published (a fresh parse, so a distinct allocation).
        ra.reload_from_paths(&cert.to_string_lossy(), &key.to_string_lossy())
            .expect("a valid reload succeeds");
        let second = ra.config.load_full();
        assert!(
            !Arc::ptr_eq(&first, &second),
            "a successful reload must publish a NEW config Arc"
        );

        // Reload from a MISSING cert path: rejected, and the previously published config is kept.
        let err = ra
            .reload_from_paths("/nonexistent/cert.pem", &key.to_string_lossy())
            .map_err(|e| matches!(e, TlsConfigError::Io { .. }))
            .expect_err("a missing cert must reject the reload");
        assert!(err, "a missing cert reload must be an Io error");
        let after_bad = ra.config.load_full();
        assert!(
            Arc::ptr_eq(&second, &after_bad),
            "a rejected reload must KEEP the previous good config (fail-safe)"
        );

        // Reload from a MALFORMED cert PEM: also rejected, config still unchanged.
        let junk = temp_pem("junkcert", "not a pem at all\n");
        assert!(
            ra.reload_from_paths(&junk.to_string_lossy(), &key.to_string_lossy())
                .is_err(),
            "a malformed cert must reject the reload"
        );
        assert!(
            Arc::ptr_eq(&second, &ra.config.load_full()),
            "a malformed reload must KEEP the previous good config"
        );

        // The acceptor handle always builds against the CURRENT (still valid) config: no panic,
        // proving the listener is never torn down by a bad reload.
        let _acceptor = ra.acceptor();

        let _ = std::fs::remove_file(&cert);
        let _ = std::fs::remove_file(&key);
        let _ = std::fs::remove_file(&junk);
    }

    #[test]
    fn plain_client_stream_round_trips_like_a_tcp_stream() {
        // The Plain variant must behave exactly like a bare TcpStream (the byte-unchanged default
        // path): connect, send PING, read it back on the server side, reply, read the reply.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (ready, server_waits) = tokio::sync::oneshot::channel();
            let server = tokio::task::spawn_local(async move {
                let (tcp, peer) = listener.accept().await.unwrap();
                let mut s = ClientStream::plain(tcp);
                assert_eq!(crate::addresses(&s), (peer.to_string(), addr.to_string()));
                // What is there already stays, and nothing gets lost if we stop waiting.
                let mut buf = b"rest of ".to_vec();
                let waited = tokio::time::timeout(Duration::from_millis(1), s.receive(&mut buf));
                assert!(waited.await.is_err());
                ready.send(()).unwrap();
                assert_eq!(s.receive(&mut buf).await.unwrap(), 6);
                assert_eq!(buf, b"rest of PING\r\n");
                let sent = s.send(b"+PONG\r\n".to_vec(), nothing_comes!()).await;
                let returned = sent.unwrap();
                // The allocation comes back for the next reply, the sent bytes do not.
                assert!(returned.is_empty() && returned.capacity() >= 7);
            });
            let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
            server_waits.await.unwrap();
            client.write_all(b"PING\r\n").await.unwrap();
            let mut reply = [0u8; 7];
            client.read_exact(&mut reply).await.unwrap();
            assert_eq!(&reply, b"+PONG\r\n");
            server.await.unwrap();
        });
    }

    /// Whatever happens after its last byte is gone does not matter for a reply any more.
    #[tokio::test(flavor = "current_thread")]
    async fn a_client_that_has_its_reply_is_not_given_up() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dial = TcpStream::connect(listener.local_addr().unwrap());
        let (_client, accepted) = tokio::join!(dial, listener.accept());
        let mut server = ClientStream::plain(accepted.unwrap().0);
        let is_gone = Cell::new(false);
        let meanwhile = Meanwhile {
            input: &mut Vec::new(),
            limit: 0,
            taken: &|| is_gone.set(true),
            arrived: &|_| {},
            may_go_on: &|| !is_gone.get(),
        };
        let sending = server.send(b"+OK\r\n".to_vec(), meanwhile);
        let sent = tokio::time::timeout(Duration::from_secs(5), sending).await;
        sent.expect("it has been held back").unwrap();
    }

    /// Read `len` bytes from `stream`, a little at a time and with a pause after each.
    async fn read_slowly(mut stream: impl AsyncReadExt + Unpin, len: usize) {
        let mut chunk = vec![0u8; 16 * 1024];
        let mut left = len;
        while left > 0 {
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "closed with {left} bytes missing");
            left -= n;
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// The receiver is slow, so the socket is full when the sender has handed over the last bytes. They
    /// must arrive all the same, without anything else being sent after them. And a client may have a lot to
    /// send itself before it reads anything.
    #[test]
    fn a_large_message_over_tls_arrives_in_full() {
        const LEN: usize = 1 << 20;
        let cert = temp_pem("cert", TEST_CERT);
        let key = temp_pem("key", TEST_KEY);
        let acceptor = build_acceptor(&cert.to_string_lossy(), &key.to_string_lossy()).unwrap();
        let _ = std::fs::remove_file(&cert);
        let _ = std::fs::remove_file(&key);
        let connector = build_cluster_client_config(None, true).unwrap();
        // Small socket buffers, so that they are full for as long as the message lasts.
        let socket = || {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.set_send_buffer_size(16 * 1024).unwrap();
            socket.set_recv_buffer_size(16 * 1024).unwrap();
            socket
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = socket();
            listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
            let listener = listener.listen(8).unwrap();
            let addr = listener.local_addr().unwrap();
            let dial = || async {
                let tcp = socket().connect(addr).await.unwrap();
                match connect_tls(&connector, tcp).await.unwrap() {
                    SecureStream::ClientTls(stream) => stream,
                    other => panic!("dialed {other:?}"),
                }
            };
            let accept = || async { listener.accept().await.unwrap().0 };
            let patience = std::time::Duration::from_secs(20);

            // To a client.
            let (mut client, server) = tokio::join!(dial(), async {
                accept_tls(&acceptor, accept().await).await
            });
            let mut server = server.unwrap();
            let client_addr = client.get_ref().0.local_addr().unwrap();
            let both_ends = (client_addr.to_string(), addr.to_string());
            assert_eq!(crate::addresses(&server), both_ends);
            let mut input = Vec::new();
            let [steps, arrived] = [(); 2].map(|()| Cell::new(0));
            let meanwhile = Meanwhile {
                input: &mut input,
                limit: usize::MAX,
                taken: &|| steps.set(steps.get() + 1),
                arrived: &|bytes| arrived.set(arrived.get() + bytes),
                may_go_on: &|| true,
            };
            let both = async {
                tokio::join!(server.send(vec![7; LEN], meanwhile), async {
                    client.write_all(&vec![8; LEN]).await.unwrap();
                    client.flush().await.unwrap();
                    read_slowly(client, LEN).await;
                })
            };
            let (sent, ()) = tokio::time::timeout(patience, both)
                .await
                .expect("the end of the message never came");
            assert!(sent.unwrap().is_empty(), "sent bytes must not come back");
            // There is not room for all of it at once.
            assert!(steps.get() > 1);
            assert_eq!(input.len(), arrived.get());
            assert!(input == vec![8; LEN], "{} of {LEN} bytes", input.len());

            // Between two nodes, in both directions.
            let (client, server) = tokio::join!(dial(), async {
                accept_cluster_tls(&acceptor, accept().await).await
            });
            let mut server = server.unwrap();
            let both = async { tokio::join!(server.send(vec![7; LEN]), read_slowly(client, LEN)) };
            let (sent, ()) = tokio::time::timeout(patience, both)
                .await
                .expect("the end of the message never came");
            sent.unwrap();

            let (client, server) = tokio::join!(dial(), async {
                accept_cluster_tls(&acceptor, accept().await).await
            });
            let SecureStream::ServerTls(server) = server.unwrap() else {
                panic!("accepted without TLS");
            };
            let mut client = SecureStream::ClientTls(client);
            let both = async { tokio::join!(client.send(vec![7; LEN]), read_slowly(server, LEN)) };
            let (sent, ()) = tokio::time::timeout(patience, both)
                .await
                .expect("the end of the message never came");
            sent.unwrap();
        });
    }

    /// A client and a server that are connected with TLS. Their sockets have room for so many bytes, more or less.
    async fn connected(room: u32) -> (tokio_rustls::client::TlsStream<TcpStream>, ClientStream) {
        let cert = temp_pem("cert", TEST_CERT);
        let key = temp_pem("key", TEST_KEY);
        let acceptor = build_acceptor(&cert.to_string_lossy(), &key.to_string_lossy()).unwrap();
        let _ = std::fs::remove_file(&cert);
        let _ = std::fs::remove_file(&key);
        let connector = build_cluster_client_config(None, true).unwrap();
        let socket = || {
            let socket = tokio::net::TcpSocket::new_v4().unwrap();
            socket.set_send_buffer_size(room).unwrap();
            socket.set_recv_buffer_size(room).unwrap();
            socket
        };
        let listener = socket();
        listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = listener.listen(1).unwrap();
        let dial = async {
            let addr = listener.local_addr().unwrap();
            let tcp = socket().connect(addr).await.unwrap();
            connect_tls(&connector, tcp).await.unwrap()
        };
        let accept = async {
            let (tcp, _) = listener.accept().await.unwrap();
            accept_tls(&acceptor, tcp).await.unwrap()
        };
        let (SecureStream::ClientTls(client), server) = tokio::join!(dial, accept) else {
            panic!("dialed without TLS");
        };
        (*client, server)
    }

    /// The socket has room for the whole message, so rustls alone would send it in one go.
    #[tokio::test(flavor = "current_thread")]
    async fn with_tls_nothing_more_is_sent_either_as_soon_as_it_may_not_go_on() {
        const PIECES: usize = 4;
        for writes in 0..=PIECES {
            let (mut client, mut server) = connected(512 * 1024).await;
            let left = Cell::new(writes);
            let meanwhile = Meanwhile {
                input: &mut Vec::new(),
                limit: 0,
                taken: &|| {},
                arrived: &|_| {},
                may_go_on: &|| left.replace(left.get().saturating_sub(1)) > 0,
            };
            let is_over = {
                let sending = server.send(vec![7; PIECES * PIECE], meanwhile);
                let mut sending = std::pin::pin!(sending);
                let once = core::future::poll_fn(|cx| Poll::Ready(sending.as_mut().poll(cx)));
                once.await.is_ready()
            };
            drop(server);
            let mut received = Vec::new();
            // The connection ends without a goodbye.
            let end = client.read_to_end(&mut received).await.unwrap_err();
            assert_eq!(end.kind(), io::ErrorKind::UnexpectedEof);
            // After the last piece nothing is left that could be held back.
            assert_eq!(
                (received.len(), is_over),
                (writes * PIECE, writes == PIECES)
            );
        }
    }

    /// The socket is full, so rustls has taken all of the message, and still has the end of it.
    #[tokio::test(flavor = "current_thread")]
    async fn with_tls_what_is_left_in_the_buffer_is_not_sent_if_it_may_not_go_on() {
        let (mut client, mut server) = connected(16 * 1024).await;
        let may_go_on = Cell::new(true);
        let meanwhile = Meanwhile {
            input: &mut Vec::new(),
            limit: 0,
            taken: &|| may_go_on.set(false),
            arrived: &|_| {},
            may_go_on: &|| may_go_on.get(),
        };
        let mut received = Vec::new();
        let silence = std::time::Duration::from_millis(200);
        let reading = async {
            while let Ok(read) = tokio::time::timeout(silence, client.read_buf(&mut received)).await
            {
                assert_ne!(read.unwrap(), 0);
            }
        };
        tokio::select! {
            sent = server.send(vec![7; PIECE], meanwhile) => panic!("all of it is gone: {sent:?}"),
            () = reading => {}
        }
        assert!(received.len() < PIECE, "{}", received.len());
    }

    // --- Intra-cluster transport security (PROD-3) ---

    /// Each end has a lot to send, and reads at the same time.
    #[test]
    fn both_halves_of_a_connection_between_nodes_can_be_in_use_at_once() {
        const LEN: usize = 1 << 20;
        /// What the other end has sent.
        async fn use_both(stream: SecureStream, byte: u8) -> Vec<u8> {
            let (mut read, mut write) = tokio::io::split(stream);
            let mut bytes = vec![0; LEN];
            let send = async {
                write.write_all(&vec![byte; LEN]).await.unwrap();
                write.flush().await.unwrap();
            };
            let (received, ()) = tokio::join!(read.read_exact(&mut bytes), send);
            received.unwrap();
            write.shutdown().await.unwrap();
            assert_eq!(read.read(&mut [0; 8]).await.unwrap(), 0, "that was all");
            bytes
        }
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            for (one, other) in [plain().await, tls().await] {
                let both = async { tokio::join!(use_both(one, 1), use_both(other, 2)) };
                let (from_other, from_one) = tokio::time::timeout(Duration::from_secs(20), both)
                    .await
                    .expect("one of them has never got everything");
                assert!(from_other == vec![2; LEN] && from_one == vec![1; LEN]);
            }
        });
    }

    /// A certificate with its key. `node` and `next` are their own authorities, and so are those that have something that
    /// makes them useless.
    fn of_a_node(name: &str) -> String {
        let folder = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/tls/cluster");
        format!("{folder}/{name}.pem")
    }

    /// A node that trusts `authorities` connects to one that has the certificate `own`. What each of them says to that.
    async fn connect(own: &str, authorities: &str) -> [io::Result<SecureStream>; 2] {
        let acceptor = build_acceptor(own, own).unwrap();
        let connector = build_cluster_client_config(Some(authorities), false).unwrap();
        let (dialer, listener) = tcp().await;
        let (dialer, listener) = tokio::join!(
            connect_tls(&connector, dialer),
            accept_cluster_tls(&acceptor, listener)
        );
        [dialer, listener]
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_certificate_is_judged_as_the_other_nodes_do_it() {
        use Judgement::{Never, NotNow};
        let both = ["node", "next"].map(|name| std::fs::read_to_string(of_a_node(name)).unwrap());
        let both = temp_pem("both", &both.concat());
        let both = both.to_string_lossy().into_owned();
        let own = |name| (name, of_a_node(name));
        for ((name, authorities), refused) in [
            (own("node"), None),
            (("node", both.clone()), None),
            // This one is to take the place of the other.
            (("next", both.clone()), None),
            // It has not been signed by `root` itself, but by one in between, which is in its file.
            (("signed", of_a_node("root")), None),
            (
                ("next", of_a_node("node")),
                Some(NotNow("has signed it".to_owned())),
            ),
            (
                ("node", of_a_node("../cert")),
                Some(NotNow("has signed it".to_owned())),
            ),
            (own("expired"), Some(NotNow("expired".to_owned()))),
            (own("later"), Some(NotNow("not valid yet".to_owned()))),
            (own("authority"), Some(Never("CA:TRUE".to_owned()))),
            (own("another-name"), Some(Never("my-ironcache".to_owned()))),
            (own("for-clients"), Some(Never("server".to_owned()))),
        ] {
            let certificate = of_a_node(name);
            let judgement = judge_cluster_certificate(&certificate, &authorities).unwrap();
            let [dialer, listener] = connect(&certificate, &authorities).await;
            let is_right = match (&judgement, &refused) {
                (Judgement::Good, None) => dialer.is_ok() && listener.is_ok(),
                (NotNow(why), Some(NotNow(part))) | (Never(why), Some(Never(part))) => {
                    why.contains(part) && dialer.is_err()
                }
                _ => false,
            };
            assert!(is_right, "{name}: {judgement:?}, {dialer:?}");
            if refused.is_some() {
                let said = listener.unwrap_err().to_string();
                let expected = "the other node refuses the certificate of this one";
                assert!(said.starts_with(expected), "{name}: {said}");
            }
        }
        std::fs::remove_file(both).unwrap();
    }

    /// A client that means the server `name` connects to one with this configuration. What it says to that.
    async fn meet(server: ServerConfig, client: &ClientTls) -> Result<(), String> {
        let acceptor = RustlsAcceptor::from(Arc::new(server));
        let (one, other) = tcp().await;
        let (client, _) = tokio::join!(client.connect(one), accept_cluster_tls(&acceptor, other));
        client.map(|_stream| ()).map_err(|e| e.to_string())
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_client_talks_only_to_the_server_that_it_means() {
        use rustls::version::{TLS12, TLS13};
        let node = "ironcache-cluster";
        for (own, trusted, name, refused) in [
            ("node", "node", node, None),
            // This one is marked as an authority, but it is the very one that the client trusts.
            ("authority", "authority", node, None),
            // It has not been signed by `root` itself, but by one in between, which is in its file.
            ("signed", "root", node, None),
            ("../both", "../cert", "localhost", None),
            ("../both", "../cert", "127.0.0.1", None),
            ("node", "node", "127.0.0.1", Some("not valid for name")),
            (
                "authority",
                "authority",
                "a.example",
                Some("not valid for name"),
            ),
            ("authority", "node", node, Some("CaUsedAsEndEntity")),
            ("next", "node", node, Some("BadSignature")),
            ("node", "../cert", node, Some("UnknownIssuer")),
            ("expired", "expired", node, Some("expired")),
            (
                "expired-authority",
                "expired-authority",
                node,
                Some("expired"),
            ),
            ("later", "later", node, Some("not valid yet")),
        ] {
            let (own, trusted) = (of_a_node(own), of_a_node(trusted));
            let (certs, key) = (own.replace("both", "cert"), own.replace("both", "key"));
            for version in [&TLS12, &TLS13] {
                let server = ServerConfig::builder_with_protocol_versions(&[version])
                    .with_no_client_auth()
                    .with_single_cert(load_certs(&certs).unwrap(), load_key(&key).unwrap())
                    .unwrap();
                let client = ClientTls::new(&trusted, name).unwrap();
                let met = meet(server.clone(), &client).await;
                let is_right = match (&met, refused) {
                    (Ok(()), None) => true,
                    (Err(why), Some(expected)) => why.contains(expected),
                    _ => false,
                };
                assert!(is_right, "{own} for {name}: {met:?}");
                // Without a check it is any server.
                let client = ClientTls::with_anybody("somebody").unwrap();
                assert_eq!(meet(server, &client).await, Ok(()));
            }
        }
    }

    #[test]
    fn a_server_with_tls_has_the_name_of_its_host_or_another_one() {
        let tls = |address: &str, ca: Option<&str>, name, takes_any| {
            let tls = tls_for(address, ca.map(Path::new), name, takes_any);
            tls.map(|tls| tls.is_some()).map_err(|e| e.to_string())
        };
        assert_eq!(tls("a.example:1", None, None, false), Ok(false));
        assert_eq!(tls("a.example:1", None, None, true), Ok(true));
        assert_eq!(tls("[::1]:1", None, None, true), Ok(true));
        let wrong = "\"no name\" is neither the name of a host nor an IP address";
        assert_eq!(tls("no name:1", None, None, true), Err(wrong.to_owned()));
        assert_eq!(tls("no name:1", None, Some("::1"), true), Ok(true));
        // With a file, the certificate is always checked.
        let missing = tls("a.example:1", Some("/no/such/file"), None, true).unwrap_err();
        assert!(missing.contains("/no/such/file"), "{missing}");
    }

    /// Whoever has signed it, and whether that one is in the file as well.
    #[tokio::test(flavor = "current_thread")]
    async fn a_client_knows_the_certificate_that_is_in_its_file() {
        let own = of_a_node("signed");
        let certs = std::fs::read_to_string(&own).unwrap();
        let end = "-----END CERTIFICATE-----";
        let (first, _) = certs.split_once(end).unwrap();
        let only_this = temp_pem("only-this", &format!("{first}{end}\n"));
        let server = build_server_config(&own, &own).unwrap();
        for (name, expected) in [
            ("ironcache-cluster", None),
            ("a.example", Some("not valid for name")),
        ] {
            let client = ClientTls::new(&only_this.to_string_lossy(), name).unwrap();
            let refused = meet((*server).clone(), &client).await.err();
            let is_right = match (&refused, expected) {
                (Some(why), Some(expected)) => why.contains(expected),
                (refused, expected) => refused.is_none() && expected.is_none(),
            };
            assert!(is_right, "{name}: {refused:?}");
        }
        std::fs::remove_file(only_this).unwrap();
    }

    /// Everybody can have the certificate of a server, because it shows it to everybody. Only the server has the key.
    #[tokio::test(flavor = "current_thread")]
    async fn a_certificate_without_its_key_is_worth_nothing() {
        use rustls::crypto::ring::sign::any_supported_type;
        use rustls::sign::{CertifiedKey, SingleCertAndKey};
        use rustls::version::{TLS12, TLS13};
        for name in ["node", "authority"] {
            let own = of_a_node(name);
            let another_key = load_key(&of_a_node("next")).unwrap();
            let another_key = any_supported_type(&another_key).unwrap();
            for version in [&TLS12, &TLS13] {
                let certs = load_certs(&own).unwrap();
                let pair = CertifiedKey::new(certs, Arc::clone(&another_key));
                let server = ServerConfig::builder_with_protocol_versions(&[version])
                    .with_no_client_auth()
                    .with_cert_resolver(Arc::new(SingleCertAndKey::from(pair)));
                let client = ClientTls::new(&own, "ironcache-cluster").unwrap();
                let why = meet(server, &client).await.unwrap_err();
                assert!(why.contains("BadSignature"), "{name}: {why}");
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_client_says_why_it_cannot_talk_tls() {
        // A server without TLS answers the first message with an error.
        let (one, mut other) = tcp().await;
        let client = ClientTls::new(&of_a_node("node"), "a.example").unwrap();
        other.write_all(b"-ERR unknown command\r\n").await.unwrap();
        let why = client.connect(one).await.unwrap_err();
        assert_eq!(why.to_string(), "the server does not speak TLS");

        let error = |ca: &str, name: &str| {
            let made = ClientTls::new(&of_a_node(ca), name);
            made.map(|_client| ()).unwrap_err().to_string()
        };
        let expected = "\"no name\" is neither the name of a host nor an IP address";
        assert_eq!(error("node", "no name"), expected);
        let nothing = error("../key", "a.example");
        assert!(nothing.contains("no certificates"), "{nothing}");
        let missing = error("no-such-file", "a.example");
        assert!(missing.contains("no-such-file.pem"), "{missing}");
    }

    #[test]
    fn constant_time_eq_matches_naive_equality() {
        // The constant-time secret compare must agree with `==` on the boolean RESULT (only the
        // TIMING differs). Exercise equal, differing-byte, and differing-length pairs.
        assert!(constant_time_eq(b"secret", b"secret"));
        assert!(!constant_time_eq(b"secret", b"secreT"));
        assert!(!constant_time_eq(b"secret", b"secre"));
        assert!(!constant_time_eq(b"", b"x"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn build_cluster_client_config_requires_ca_unless_insecure() {
        // SECURITY (PROD-3 MITM fix): the DEFAULT (no CA, verification ON) is REJECTED so an
        // unverified dialer is never built silently. With a CA pointing at the test cert -> the
        // webpki-VERIFYING path builds (the RootCertStore is non-empty, accept-any is NOT used). Only
        // the EXPLICIT insecure opt-out builds an accept-any connector.
        let no_ca_default = build_cluster_client_config(None, false).map(|_| ());
        assert!(
            no_ca_default.is_err(),
            "no-CA without the insecure flag MUST be rejected: {no_ca_default:?}"
        );

        // The verifying path: a CA is configured, so a (non-empty) RootCertStore is built and the
        // standard webpki verifier is installed. Asserting the connector builds with a CA (and the
        // accept-any-only no-CA-default path errors above) proves the verifying config is the one
        // built when a CA is set.
        let ca = temp_pem("ca", TEST_CERT);
        let with_ca = build_cluster_client_config(Some(&ca.to_string_lossy()), false).map(|_| ());
        assert!(
            with_ca.is_ok(),
            "a CA-configured (verifying) connector should build: {with_ca:?}"
        );
        // The CA PEM must hold a real cert: the RootCertStore is non-empty (load_root_store added
        // the trust anchor), which is what makes the webpki verification meaningful.
        let roots = load_root_store(&ca.to_string_lossy()).expect("CA loads");
        assert!(
            !roots.is_empty(),
            "a configured CA must yield a non-empty RootCertStore (the verifying trust anchor)"
        );
        let _ = std::fs::remove_file(&ca);

        // The EXPLICIT insecure opt-out builds an accept-any connector (encrypted, NOT verified).
        let no_ca_insecure = build_cluster_client_config(None, true).map(|_| ());
        assert!(
            no_ca_insecure.is_ok(),
            "the explicit insecure opt-out should build an accept-any connector: {no_ca_insecure:?}"
        );
    }

    #[test]
    fn max_cluster_frame_len_is_the_documented_cap() {
        // The frame bound is 512 MiB (Redis proto-max-bulk-len), enforced by the bus + repl parsers.
        assert_eq!(crate::MAX_CLUSTER_FRAME_LEN, 512 * 1024 * 1024);
    }
}
