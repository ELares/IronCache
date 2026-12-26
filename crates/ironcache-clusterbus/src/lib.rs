// SPDX-License-Identifier: MIT OR Apache-2.0
//! Inter-node transport (HA-1, the first slice of the full-HA clustering build).
//!
//! The shipped sharded cluster (slices 1-3) routes clients across nodes but the
//! server itself has no way to talk to a peer: the [`ironcache_runtime::Runtime`]
//! seam was inbound-only (accept/recv/send). The control plane (CONTROL_PLANE.md
//! #73), replication (REPLICATION.md #77), and online migration (MIGRATION.md #75)
//! all need a node to act as a client to its peers. This crate is that substrate:
//! an outbound RESP connection ([`PeerConn`]) built ENTIRELY on the
//! [`ironcache_runtime::Runtime`] seam (via the new [`Runtime::connect`]), so it
//! runs over the production tokio backend today and over a deterministic-simulation
//! `Runtime` (TESTING.md) for replayable multi-node tests later.
//!
//! Scope is deliberately minimal: a connection, a one-command request/reply, and a
//! small RESP reply decoder covering the reply kinds the control plane probes use
//! (simple string, error, integer, bulk string). It is NOT a full client codec; the
//! richer cluster-bus framing and timeouts arrive with the consumers that need them.
//!
//! [`Runtime::connect`]: ironcache_runtime::Runtime::connect

use ironcache_runtime::Runtime;
use std::net::SocketAddr;
use std::time::Duration;

pub mod security;
pub use security::{BusStream, ClusterSecurity};

/// Upper bound on a single peer-address resolution (H1): a SYNCHRONOUS `getaddrinfo` can block for
/// SECONDS on a slow / unreachable resolver, and the dial path runs on the SINGLE-THREADED raft
/// control-plane / shard executors (`new_current_thread` + `LocalSet`). [`PeerEndpoint::resolve`]
/// runs the lookup on tokio's blocking pool (so it never stalls the executor) AND bounds it by this
/// timeout (so a WEDGED resolver cannot pin the task forever): a DNS outage on a peer reconnect
/// surfaces as a clear [`ResolveError`] (loud log + lazy retry on the next heartbeat), never a
/// frozen run loop. Five seconds is well above a healthy lookup yet bounded enough that liveness
/// recovers promptly. Read through the [`Runtime`] timer seam (the sanctioned time source), not
/// `std::time` / `tokio::time` directly.
const RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);

/// How long another node may take to accept a connection. One whose machine is gone never says that it does
/// not, and the system would go on trying for minutes. In this time it tries twice, which is enough for a
/// packet that got lost, and whoever wants the connection tries again anyway.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);

/// The port of the cluster bus of a node whose clients use `port`: 10,000 more, as in Redis. For the highest ports
/// there is no such port, and it is 10,000 less.
#[must_use]
pub fn bus_port(port: u16) -> u16 {
    const OFFSET: u16 = 10_000;
    port.checked_add(OFFSET).unwrap_or_else(|| port - OFFSET)
}

/// A peer's ADVERTISED dial address held as `host` + `port`, NOT a pre-resolved
/// [`SocketAddr`] (k8s StatefulSet support).
///
/// A Kubernetes StatefulSet addresses its pods by STABLE per-pod DNS names (e.g.
/// `ironcache-0.ironcache.default.svc.cluster.local`), and a restarted pod keeps that
/// hostname but gets a NEW pod IP. Storing a resolved `SocketAddr` would freeze the
/// FIRST IP and dial a dead address forever after a restart; storing the host + port and
/// calling [`resolve`](PeerEndpoint::resolve) FRESH on every connect attempt picks up the
/// new IP on reconnect. An IP-literal host resolves to itself, so an IP-addressed cluster
/// is byte-identical (the resolver returns the same `SocketAddr` `parse` would have).
///
/// The host string is whatever the topology advertised: a DNS name OR an IP literal. The
/// resolution is REAL I/O (a name lookup), so it lives here in the dial/bus adapter, never
/// in the pure deterministic engine (ADR-0027): the engine only ever sees an already-dialed
/// connection, never a hostname.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerEndpoint {
    /// The advertised host: a DNS hostname OR an IP literal (resolved fresh per dial).
    pub host: String,
    /// The advertised TCP port.
    pub port: u16,
}

impl PeerEndpoint {
    /// Build an endpoint from an advertised `host` (DNS name or IP literal) and `port`.
    #[must_use]
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }

    /// All addresses that the host has now, the IPv4 ones first. That is the kind at which a node listens by default, and
    /// the system may name `::1` first for `localhost`. For an IP address nobody is asked.
    ///
    /// The lookup runs on tokio's blocking pool, and gets [`RESOLVE_TIMEOUT`], so nothing else has to wait for it.
    ///
    /// # Errors
    ///
    /// If the system does not know any address, or does not say so in time. Whoever wants to reach the node should log
    /// that: without this node there may be no majority.
    pub async fn resolve<R: Runtime>(&self, rt: &R) -> Result<Vec<SocketAddr>, ResolveError> {
        let failed = |cause: String| ResolveError {
            host: self.host.clone(),
            port: self.port,
            cause,
        };
        let found = tokio::select! {
            found = tokio::net::lookup_host((self.host.as_str(), self.port)) => {
                found.map_err(|why| failed(why.to_string()))?
            }
            () = rt.timer(RESOLVE_TIMEOUT) => {
                let why = format!("the resolver did not answer within {RESOLVE_TIMEOUT:?}");
                return Err(failed(why));
            }
        };
        let mut addresses: Vec<_> = found.collect();
        if addresses.is_empty() {
            return Err(failed("the resolver returned no addresses".to_owned()));
        }
        addresses.sort_by_key(|address| !address.is_ipv4());
        Ok(addresses)
    }

    /// Connect to the node. If the host has several addresses, they are tried one after the other: a name often has one of
    /// each kind, and the node listens at only one of them.
    ///
    /// # Errors
    ///
    /// [`BusError::Resolve`], or [`BusError::Unreachable`] if the node is at none of the addresses.
    pub async fn connect<R: Runtime>(&self, rt: &R) -> Result<R::Stream, BusError<R::Error>> {
        let addresses = self.resolve(rt).await.map_err(BusError::Resolve)?;
        connect_to_one_of(rt, addresses).await
    }
}

impl std::fmt::Display for PeerEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let PeerEndpoint { host, port } = self;
        // An IPv6 address has colons of its own.
        if host.contains(':') {
            write!(f, "[{host}]:{port}")
        } else {
            write!(f, "{host}:{port}")
        }
    }
}

/// Connect to the first of these addresses at which somebody answers.
async fn connect_to_one_of<R: Runtime>(
    rt: &R,
    addresses: Vec<SocketAddr>,
) -> Result<R::Stream, BusError<R::Error>> {
    let mut failed = Vec::new();
    for address in addresses {
        match open(rt, address).await {
            Ok(stream) => return Ok(stream),
            Err(why) => failed.push((address, why)),
        }
    }
    Err(BusError::Unreachable(failed))
}

/// Connect to this address, if the other side accepts that in time.
async fn open<R: Runtime>(rt: &R, address: SocketAddr) -> Result<R::Stream, BusError<R::Error>> {
    tokio::select! {
        stream = rt.connect(address) => stream.map_err(BusError::Io),
        () = rt.timer(CONNECT_TIMEOUT) => {
            Err(BusError::NotInTime("accepted the connection", CONNECT_TIMEOUT))
        }
    }
}

/// A peer-address RESOLUTION failure: the advertised `host:port` could not be turned into a
/// dial-able [`SocketAddr`] (k8s StatefulSet support).
///
/// Carries the exact `host` + `port` and the underlying cause so the boot path / the dial path can
/// surface a CLEAR, actionable diagnostic instead of the old SILENT `continue` that quietly omitted
/// a voter (which breaks quorum with no error). Never swallow this: log it loudly or hard-fail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveError {
    /// The host that failed to resolve (a DNS name or a malformed literal).
    pub host: String,
    /// The port that was being resolved alongside the host.
    pub port: u16,
    /// The underlying resolver cause (the OS error text, or "no addresses").
    pub cause: String,
}

impl std::fmt::Display for ResolveError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "failed to resolve peer address {}:{} ({})",
            self.host, self.port, self.cause
        )
    }
}

impl std::error::Error for ResolveError {}

/// A RESP reply the bus understands. Enough for control-plane probes; the full
/// RESP3 surface is the client codec's job, not the bus's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    /// `+OK\r\n` style simple string (the text after `+`).
    Simple(String),
    /// `-ERR ...\r\n` style error (the text after `-`).
    Error(String),
    /// `:123\r\n` style integer.
    Integer(i64),
    /// `$len\r\n<bytes>\r\n` bulk string; `None` is the null bulk `$-1\r\n`.
    Bulk(Option<Vec<u8>>),
}

/// A bus failure, generic over the runtime's own I/O error type.
#[derive(Debug)]
pub enum BusError<E> {
    /// Underlying runtime I/O error (connect/recv/send).
    Io(E),
    /// The peer closed the connection before a full reply arrived.
    Eof,
    /// The bytes on the wire were not a reply kind the bus decodes.
    Protocol(&'static str),
    /// The peer answered with a RESP error reply (`-...`).
    Remote(String),
    /// The peer's advertised `host:port` could not be RESOLVED to a dial-able address (k8s
    /// StatefulSet support): a DNS name with no record, or a not-yet-up pod. Surfaced loudly by
    /// the dial path (logged + reconnect) instead of the old silent peer drop.
    Resolve(ResolveError),
    /// The intra-cluster SECURITY handshake failed (PROD-3): a TLS handshake error (an untrusted
    /// peer cert, a plaintext peer to a TLS port, a handshake timeout) OR the shared-secret peer
    /// authentication mismatch / malformed-frame. The connection MUST be dropped (and re-dialed):
    /// a peer that cannot complete the secure handshake is not a trusted cluster member. The string
    /// is the rendered cause for the dial-path log.
    Secure(String),
    /// The peer has not done this in this time: "accepted the connection", for example.
    NotInTime(&'static str, Duration),
    /// The peer is at none of the addresses that its host has. What went wrong with each of them.
    Unreachable(Vec<(SocketAddr, BusError<E>)>),
}

impl<E: std::fmt::Display> std::fmt::Display for BusError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BusError::Io(e) => write!(f, "{e}"),
            BusError::Eof => f.write_str("the other node has closed the connection"),
            BusError::Protocol(why) => write!(f, "the answer makes no sense: {why}"),
            BusError::Remote(why) => write!(f, "the other node says: {why}"),
            BusError::Resolve(e) => write!(f, "{e}"),
            BusError::Secure(why) => f.write_str(why),
            BusError::NotInTime(what, time) => {
                write!(f, "the other node has not {what} in {time:?}")
            }
            BusError::Unreachable(failed) => {
                // Whoever logs this names the node anyway. With one address there is nothing to add.
                if let [(_, why)] = &failed[..] {
                    return write!(f, "{why}");
                }
                for (number, (address, why)) in failed.iter().enumerate() {
                    let before = if number == 0 { "" } else { "; " };
                    write!(f, "{before}{address}: {why}")?;
                }
                Ok(())
            }
        }
    }
}

impl<E> BusError<E> {
    /// Fold a [`security::WriteError`] from a [`BusStream`] send / recv into a [`BusError`]: the
    /// plaintext runtime-seam error stays [`BusError::Io`], a secure (TLS) I/O error becomes
    /// [`BusError::Secure`] (rendered) so both transports report through one error type.
    fn from_write(e: security::WriteError<E>) -> Self {
        match e {
            security::WriteError::Runtime(io) => BusError::Io(io),
            #[cfg(feature = "tls")]
            security::WriteError::Secure(io) => BusError::Secure(io.to_string()),
        }
    }
}

/// An outbound RESP connection to a peer node, built on the [`Runtime`] seam.
///
/// Generic over the runtime so it runs over the production tokio backend and over
/// a simulated runtime for deterministic multi-node tests. The buffer bound
/// (`From`/`Into<Vec<u8>>`) is satisfied trivially by the tokio backend's `Vec<u8>`
/// buffer and lets a future simulated buffer participate too.
pub struct PeerConn<R: Runtime> {
    stream: BusStream<R>,
    /// Bytes received but not yet consumed by a parsed reply.
    pending: Vec<u8>,
}

impl<R> PeerConn<R>
where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
{
    /// Open a PLAINTEXT connection to `addr` over the runtime seam (the default, byte-unchanged).
    pub async fn connect(rt: &R, addr: SocketAddr) -> Result<Self, BusError<R::Error>> {
        let stream = open(rt, addr).await?;
        Ok(Self {
            stream: BusStream::Runtime(stream),
            pending: Vec::new(),
        })
    }

    /// Open a connection to a peer by its advertised [`PeerEndpoint`], applying the optional cluster
    /// transport SECURITY (PROD-3): when `security` is `Some`, the dialed `TcpStream` is TLS-wrapped
    /// (if a connector is configured) and the shared-secret peer-authentication handshake runs
    /// BEFORE any RAFTMSG byte; when `None`, the connection is plaintext over the runtime seam.
    ///
    /// The host is looked up anew every time: a pod that was started again has the same name, but another address.
    ///
    /// The secure path requires the runtime's `Stream` to be a tokio `TcpStream` (the production
    /// `TokioRuntime`), expressed by the `Into<tokio::net::TcpStream>` bound, because rustls wraps a
    /// concrete TCP stream; the deterministic-simulation runtimes never carry security (they drive
    /// the pure engine, not this transport), so they only ever take the `None` plaintext path.
    pub async fn connect_endpoint_secure(
        rt: &R,
        endpoint: &PeerEndpoint,
        security: Option<&ClusterSecurity>,
    ) -> Result<Self, BusError<R::Error>>
    where
        R::Stream: Into<tokio::net::TcpStream>,
    {
        let raw = endpoint.connect(rt).await?;
        let stream = match security {
            None => BusStream::Runtime(raw),
            Some(sec) => {
                let secure = sec
                    .dial(raw.into())
                    .await
                    .map_err(|e| BusError::Secure(e.to_string()))?;
                BusStream::Secure(secure)
            }
        };
        Ok(Self {
            stream,
            pending: Vec::new(),
        })
    }

    /// Send one command (an array of bulk-string args) and read exactly one reply.
    ///
    /// The request is RESP-encoded and written through the seam's owned-buffer
    /// `send`; the reply is read by appending `recv` chunks until one full reply
    /// decodes from the pending buffer. Routed through [`BusStream`] so the plaintext
    /// (runtime-seam) and the secure (TLS/secret) variants share one request loop.
    pub async fn request(&mut self, rt: &R, args: &[&[u8]]) -> Result<Reply, BusError<R::Error>> {
        self.send(rt, encode_command(args)).await?;
        self.reply(rt).await
    }

    /// Send commands that [`encode_command`] has written, as many as there are. The other node answers each of
    /// them: one [`Self::reply`] after the other, in the same order.
    pub async fn send(&mut self, rt: &R, commands: Vec<u8>) -> Result<(), BusError<R::Error>> {
        self.stream
            .send(rt, commands)
            .await
            .map_err(BusError::from_write)
    }

    /// The next reply. Whoever gives up waiting for it has to give up the connection, too: a part of the reply
    /// may be lost.
    pub async fn reply(&mut self, rt: &R) -> Result<Reply, BusError<R::Error>> {
        loop {
            if let Some((reply, consumed)) =
                parse_reply(&self.pending).map_err(BusError::Protocol)?
            {
                self.pending.drain(..consumed);
                return Ok(reply);
            }
            // Need more bytes: hand the pending buffer to recv (it appends) and take
            // it back grown. For the tokio backend the From/Into is identity (no copy).
            let taken = core::mem::take(&mut self.pending);
            let res = self
                .stream
                .recv(rt, taken)
                .await
                .map_err(BusError::from_write)?;
            if res.n == 0 {
                return Err(BusError::Eof);
            }
            self.pending = res.buf;
        }
    }
}

/// Connect to a peer and return its cluster node id (via `CLUSTER MYID`).
///
/// The first real consumer of the inter-node transport: it proves a node can reach
/// a peer's RESP port end to end. The control plane (HA-3+) builds its handshake on
/// this same path.
pub async fn peer_node_id<R>(rt: &R, addr: SocketAddr) -> Result<String, BusError<R::Error>>
where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
{
    let mut conn = PeerConn::connect(rt, addr).await?;
    match conn.request(rt, &[b"CLUSTER", b"MYID"]).await? {
        Reply::Bulk(Some(bytes)) => {
            String::from_utf8(bytes).map_err(|_| BusError::Protocol("node id is not utf-8"))
        }
        Reply::Simple(s) => Ok(s),
        Reply::Error(e) => Err(BusError::Remote(e)),
        _ => Err(BusError::Protocol("unexpected CLUSTER MYID reply kind")),
    }
}

/// Connect to a peer and `PING` it, returning `true` on `+PONG`.
pub async fn peer_ping<R>(rt: &R, addr: SocketAddr) -> Result<bool, BusError<R::Error>>
where
    R: Runtime,
    R::Buf: From<Vec<u8>> + Into<Vec<u8>>,
{
    let mut conn = PeerConn::connect(rt, addr).await?;
    match conn.request(rt, &[b"PING"]).await? {
        Reply::Simple(s) => Ok(s.eq_ignore_ascii_case("PONG")),
        Reply::Error(e) => Err(BusError::Remote(e)),
        _ => Err(BusError::Protocol("unexpected PING reply kind")),
    }
}

/// RESP-encode a command as an array of bulk strings (`*N\r\n$len\r\narg\r\n...`).
#[must_use]
pub fn encode_command(args: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(16);
    out.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for a in args {
        out.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
        out.extend_from_slice(a);
        out.extend_from_slice(b"\r\n");
    }
    out
}

/// Try to decode one reply from `buf`.
///
/// Returns `Ok(Some((reply, consumed)))` when a full reply is present (with the
/// number of bytes it occupied), `Ok(None)` when more bytes are needed, and `Err`
/// for a malformed or unsupported reply.
fn parse_reply(buf: &[u8]) -> Result<Option<(Reply, usize)>, &'static str> {
    let Some(&kind) = buf.first() else {
        return Ok(None);
    };
    let Some(line_end) = find_crlf(buf) else {
        return Ok(None);
    };
    let line = &buf[1..line_end];
    let after = line_end + 2;
    match kind {
        b'+' => Ok(Some((
            Reply::Simple(String::from_utf8_lossy(line).into_owned()),
            after,
        ))),
        b'-' => Ok(Some((
            Reply::Error(String::from_utf8_lossy(line).into_owned()),
            after,
        ))),
        b':' => {
            let n = parse_i64(line).ok_or("malformed integer reply")?;
            Ok(Some((Reply::Integer(n), after)))
        }
        b'$' => {
            let len = parse_i64(line).ok_or("malformed bulk length")?;
            if len < 0 {
                return Ok(Some((Reply::Bulk(None), after)));
            }
            let len = usize::try_from(len).map_err(|_| "bulk length out of range")?;
            let need = after + len + 2;
            if buf.len() < need {
                return Ok(None);
            }
            if &buf[after + len..need] != b"\r\n" {
                return Err("bulk body not CRLF-terminated");
            }
            Ok(Some((
                Reply::Bulk(Some(buf[after..after + len].to_vec())),
                need,
            )))
        }
        _ => Err("unsupported reply kind"),
    }
}

/// Index of the first `\r\n` in `buf`, if present.
fn find_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(2).position(|w| w == b"\r\n")
}

/// Parse an ASCII signed integer line, rejecting anything non-numeric.
fn parse_i64(line: &[u8]) -> Option<i64> {
    core::str::from_utf8(line).ok()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ironcache_runtime::TokioRuntime;

    #[test]
    fn encode_is_resp_array_of_bulk_strings() {
        assert_eq!(
            encode_command(&[b"CLUSTER", b"MYID"]),
            b"*2\r\n$7\r\nCLUSTER\r\n$4\r\nMYID\r\n"
        );
        assert_eq!(encode_command(&[b"PING"]), b"*1\r\n$4\r\nPING\r\n");
    }

    #[test]
    fn parse_simple_string() {
        assert_eq!(
            parse_reply(b"+PONG\r\n").unwrap(),
            Some((Reply::Simple("PONG".to_owned()), 7))
        );
    }

    #[test]
    fn parse_error() {
        assert_eq!(
            parse_reply(b"-ERR nope\r\n").unwrap(),
            Some((Reply::Error("ERR nope".to_owned()), 11))
        );
    }

    #[test]
    fn parse_integer() {
        assert_eq!(
            parse_reply(b":42\r\n").unwrap(),
            Some((Reply::Integer(42), 5))
        );
    }

    #[test]
    fn parse_bulk_string_and_null() {
        let id = b"$40\r\n1111111111111111111111111111111111111111\r\n";
        let (reply, consumed) = parse_reply(id).unwrap().unwrap();
        assert_eq!(consumed, id.len());
        assert_eq!(
            reply,
            Reply::Bulk(Some(b"1111111111111111111111111111111111111111".to_vec()))
        );
        assert_eq!(
            parse_reply(b"$-1\r\n").unwrap(),
            Some((Reply::Bulk(None), 5))
        );
    }

    #[test]
    fn partial_replies_need_more_bytes() {
        assert_eq!(parse_reply(b"").unwrap(), None);
        assert_eq!(parse_reply(b"+PO").unwrap(), None);
        // Bulk header present but body not yet fully arrived.
        assert_eq!(parse_reply(b"$4\r\nPO").unwrap(), None);
    }

    #[test]
    fn unsupported_kind_is_rejected() {
        assert!(parse_reply(b"*2\r\n").is_err());
    }

    /// An IP address is what it is, and `localhost` this machine. In both cases the IPv4 addresses come first.
    #[tokio::test(flavor = "current_thread")]
    async fn a_host_can_be_an_address_or_a_name() {
        let rt = TokioRuntime::new();
        for host in ["127.0.0.1", "::1"] {
            let addresses = PeerEndpoint::new(host, 7001).resolve(&rt).await.unwrap();
            assert_eq!(addresses, [SocketAddr::new(host.parse().unwrap(), 7001)]);
        }
        let addresses = PeerEndpoint::new("localhost", 7001).resolve(&rt).await;
        let addresses = addresses.expect("this machine does not know localhost");
        assert!(
            addresses
                .iter()
                .all(|address| address.ip().is_loopback() && address.port() == 7001),
            "{addresses:?}"
        );
        assert!(
            addresses.is_sorted_by_key(|address| !address.is_ipv4()),
            "{addresses:?}"
        );
    }

    /// The name of a node often has an IPv4 and an IPv6 address, while the node listens at only one of them.
    #[tokio::test(flavor = "current_thread")]
    async fn a_node_may_be_at_any_address_of_its_name() {
        let rt = TokioRuntime::new();
        let node = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = node.local_addr().map(|address| (node, address)).unwrap();
        // Nobody listens at port 1.
        let nobody: Vec<SocketAddr> = ["127.0.0.1:1", "[::1]:1"]
            .map(|a| a.parse().unwrap())
            .into();
        let addresses = [&nobody[..], &[node.1]].concat();
        let stream = connect_to_one_of(&rt, addresses).await.unwrap();
        assert_eq!(stream.peer_addr().unwrap(), node.1);

        // If it is nowhere, the log says what was tried.
        let why = connect_to_one_of(&rt, nobody.clone()).await.unwrap_err();
        let why = why.to_string();
        assert!(
            why.starts_with("127.0.0.1:1: ") && why.contains("; [::1]:1: "),
            "{why}"
        );
        // The log names the node itself. So a single address says nothing new.
        let why = connect_to_one_of(&rt, nobody[..1].to_vec())
            .await
            .unwrap_err();
        assert!(!why.to_string().contains("127.0.0.1"), "{why}");
    }

    /// An UNRESOLVABLE host yields a CLEAR `Err` (not a silent `None` / dropped peer). The error
    /// names the offending host:port so the boot / dial path can surface an actionable diagnostic.
    #[tokio::test(flavor = "current_thread")]
    async fn resolve_unresolvable_host_is_a_clear_error() {
        let rt = TokioRuntime::new();
        // `.invalid` is reserved by RFC 6761 to never resolve, so this is hermetic (no real lookup
        // can succeed) and deterministic across environments.
        let ep = PeerEndpoint::new("nonexistent.invalid", 7001);
        let err = ep
            .resolve(&rt)
            .await
            .expect_err("an unresolvable host must be a clear error, not a silent drop");
        let msg = err.to_string();
        assert!(msg.contains("nonexistent.invalid"), "got {msg:?}");
        assert!(msg.contains("7001"), "got {msg:?}");
        assert!(msg.contains("failed to resolve"), "got {msg:?}");
    }
}
