// SPDX-License-Identifier: MIT OR Apache-2.0
//! The IronCache runtime seam (RUNTIME.md, RUNTIME_ABSTRACTION.md) over the
//! shared-nothing thread-per-core model (ADR-0002) and the determinism Env seam
//! (ADR-0003).
//!
//! ## Two layers
//!
//! 1. The [`Runtime`] trait: the minimal `accept` / `connect` / `recv` / `send` /
//!    `timer` / `spawn_on_shard` surface the command core compiles against, with associated
//!    `Listener` / `Stream` / `Buf` types fixed per backend. The core is generic
//!    over this trait so it monomorphizes with no `dyn` on the hot path
//!    (RUNTIME_ABSTRACTION.md). PR-1 ships exactly one backend (tokio+epoll/kqueue);
//!    monoio/glommio are future Cargo features behind the same trait.
//!
//! 2. The [`bootstrap`] layer: spins up one OS thread per shard, each with its own
//!    current-thread tokio runtime, plus a single acceptor thread that binds the
//!    one listening socket and round-robins accepted connections to the shards in
//!    userspace (portable load-balancing; kernel `SO_REUSEPORT` does not balance on
//!    macOS/BSD). A connection lives its whole life on the shard that adopts it,
//!    with no shared hot-path state. The multi-thread work-stealing scheduler is
//!    deliberately NOT used: work-stealing forces `Send + Sync` and re-introduces
//!    cross-core atomics, the opposite of shared-nothing (ADR-0002, RUNTIME.md).
//!
//! ## Freeze point
//!
//! The [`Runtime`] trait signature is a freeze point. Downstream crates write
//! their accept/serve loops against it; changing the method set or the owned-buffer
//! model is a breaking change to every backend.

#![cfg_attr(not(feature = "tokio"), allow(dead_code))]

use core::future::Future;
use core::time::Duration;
use std::net::SocketAddr;

/// An owned, growable byte buffer handed across the I/O seam.
///
/// All runtime I/O is owned-buffer, never a borrowed `&mut [u8]`
/// (RUNTIME_ABSTRACTION.md "owned-buffer model"): io_uring's completion model
/// requires the buffer to outlive the kernel call, so owned buffers are the only
/// model every backend (including the future io_uring ones) can satisfy. The
/// tokio backend pays one copy into this buffer on the readiness path; that copy
/// is on the portable fallback only.
pub trait IoBuf: AsRef<[u8]> + AsMut<[u8]> {
    /// The number of initialized/usable bytes.
    fn len(&self) -> usize;
    /// Whether the buffer currently holds no usable bytes.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl IoBuf for Vec<u8> {
    fn len(&self) -> usize {
        Vec::len(self)
    }
}

/// The maximum byte length any single framed argument (a RESP bulk-string body) on an
/// intra-cluster link (the Raft cluster-bus `RAFTMSG` control plane OR the replication stream)
/// may claim, bounding a memory-DoS from a FORGED huge length (PROD-3, HIGH severity).
///
/// The bus / repl frame parsers read a per-argument length off the wire and would otherwise accept
/// any value up to `usize::MAX`, letting a malicious peer drive an unbounded buffer growth /
/// allocation with a single `$999999999999\r\n` header (the serve loop keeps reading to satisfy the
/// claimed body length). The parsers enforce this cap against the claimed length BEFORE any
/// allocation, so an over-cap frame is rejected (the connection is dropped) rather than OOMing the
/// node.
///
/// 512 MiB matches Redis's `proto-max-bulk-len` default: comfortably above any legitimate
/// intra-cluster frame -- a Raft `AppendEntries` batch (a handful of small log entries) or a single
/// replication entry (one key's encoded value) -- while bounding the forged-length vector to a
/// single sane allocation ceiling. It lives here (NOT behind the `tls` feature) because the bound
/// is a parser-correctness fix that applies to BOTH the TLS and the (default) plaintext path: a
/// plaintext cluster is hardened against the DoS too.
pub const MAX_CLUSTER_FRAME_LEN: usize = 512 * 1024 * 1024;

/// The result of one `recv`: the (possibly grown) buffer and the count of bytes
/// read into it. A read count of `0` signals a clean peer close (EOF).
pub struct RecvResult<B> {
    /// The buffer ownership returned to the caller (owned-buffer model).
    pub buf: B,
    /// Bytes read; `0` means the peer closed.
    pub n: usize,
}

/// The minimal runtime surface the command core compiles against
/// (RUNTIME_ABSTRACTION.md). Deliberately small: the thread-per-core backends
/// produce `!Send` futures, so a fat ecosystem trait cannot be satisfied by all
/// three backends, while this set can. There is no global `spawn`; work pins to
/// its core through [`Runtime::spawn_on_shard`] (shared-nothing, ADR-0002).
pub trait Runtime {
    /// The bound listening socket type.
    type Listener;
    /// The connected stream type.
    type Stream;
    /// The owned buffer type used by `recv`/`send`.
    type Buf: IoBuf;
    /// The error type for I/O operations.
    type Error;

    /// Accept the next inbound connection on `listener`, returning the stream and
    /// the peer address.
    fn accept(
        &self,
        listener: &Self::Listener,
    ) -> impl Future<Output = Result<(Self::Stream, SocketAddr), Self::Error>>;

    /// Open an OUTBOUND connection to `addr`, returning a connected stream of the
    /// same `Stream` type [`Runtime::accept`] yields, so `recv` / `send` operate on
    /// it uniformly.
    ///
    /// This is the node-to-node counterpart of `accept`: the cluster control plane,
    /// replication, and migration links (CONTROL_PLANE.md / REPLICATION.md /
    /// MIGRATION.md) each need a node to act as a client to its peers, which the
    /// inbound-only `accept` cannot provide. Like `accept`, it is real I/O on a
    /// production backend; a deterministic-simulation `Runtime` (TESTING.md) drives
    /// it through a virtual network for replayable multi-node tests.
    fn connect(&self, addr: SocketAddr) -> impl Future<Output = Result<Self::Stream, Self::Error>>;

    /// Read from `stream` into the owned `buf`, appending to its existing
    /// contents, and return the buffer plus the byte count (0 = peer closed).
    ///
    /// This has to be waited for to the end. Given up, it takes `buf` along, and on some
    /// backends also what the peer sends next.
    fn recv(
        &self,
        stream: &mut Self::Stream,
        buf: Self::Buf,
    ) -> impl Future<Output = Result<RecvResult<Self::Buf>, Self::Error>>;

    /// Write all of the bytes in the owned `buf` to `stream`, then RETURN the
    /// buffer so the caller (or a buffer pool) can reclaim it.
    ///
    /// `send` is owned-buffer and symmetric with `recv`, never a borrowed
    /// `&[u8]` (RUNTIME_ABSTRACTION.md "all I/O is owned-buffer, never borrowed").
    /// A future io_uring fixed-buffer backend needs the write buffer to outlive
    /// the kernel completion, which a borrow cannot honor; returning the owned
    /// buffer is the only model every backend can satisfy.
    fn send(
        &self,
        stream: &mut Self::Stream,
        buf: Self::Buf,
    ) -> impl Future<Output = Result<Self::Buf, Self::Error>>;

    /// Complete after `dur` elapses. The seam's canonical timer; backends arm
    /// their native timer under it (RUNTIME_ABSTRACTION.md "timer abstraction").
    fn timer(&self, dur: Duration) -> impl Future<Output = ()>;

    /// Spawn `task` on the current shard's executor. There is no cross-core
    /// `spawn`: a task pins to the core that spawned it (ADR-0002). The future may
    /// be `!Send` (thread-per-core property), so this does not require `Send`.
    fn spawn_on_shard<F>(&self, task: F)
    where
        F: Future<Output = ()> + 'static;
}

#[cfg(feature = "tokio")]
pub mod tokio_rt;
#[cfg(feature = "tokio")]
pub use tokio_rt::TokioRuntime;
// `tcp-keepalive` (Area B/C): apply SO_KEEPALIVE at accept on the stream of any backend via socket2
// (no fd dance / `unsafe`, which the `ironcache` crate forbids). The serve loop calls this on the raw
// accepted stream before the TLS wrap, reading the live overlay so a `CONFIG SET tcp-keepalive`
// applies to newly-accepted connections. `addresses` is for `CLIENT LIST`.
#[cfg(feature = "tokio")]
pub use tokio_rt::{addresses, set_keepalive};

// The OPTIONAL Linux io_uring backend (PROD-10 / #28, docs/design/IOURING_DATAPATH.md): a
// SECOND `Runtime` impl behind the default-OFF `io_uring` feature, gated to Linux so the
// feature is inert on macOS/Windows/BSD (the tokio backend always serves those). The default
// build (no `io_uring` feature) never compiles this module, never pulls tokio-uring/io-uring,
// and is byte-unchanged; tokio remains the default + the non-Linux/TLS fallback. See the
// module docs for the shared-nothing fit and the v1 scope.
#[cfg(all(target_os = "linux", feature = "io_uring"))]
pub mod io_uring_rt;
#[cfg(all(target_os = "linux", feature = "io_uring"))]
pub use io_uring_rt::{IoUringRuntime, run_shards_uring};
// Its connections. The `ironcache` serve loop names the type (`ironcache_runtime::UringTcpStream`)
// WITHOUT a direct dependency on `tokio-uring`: the low-level binding stays an implementation detail
// of this runtime crate.
#[cfg(all(target_os = "linux", feature = "io_uring"))]
mod uring_stream;
#[cfg(all(target_os = "linux", feature = "io_uring"))]
pub use uring_stream::UringTcpStream;

// The RAW io_uring backend (#682): a `Runtime` impl built DIRECTLY on the `io-uring` crate, so it
// cross-builds for static-musl (tokio-uring fails musl on libc statx types) and can reach
// provided-buffer rings + multishot (#513). ADDITIVE + default-OFF + Linux-gated; it coexists with
// `io_uring` (introduces NO alias), so both features may be on at once.
// The raw ring runs inside a tokio current-thread runtime, driven by `AsyncFd` on the ring fd; ALL
// `unsafe` (SQE push, buffer pointers, fd lifecycle) is confined to this module. See its module doc.
#[cfg(all(target_os = "linux", feature = "io_uring_raw"))]
pub mod io_uring_raw_rt;
#[cfg(all(target_os = "linux", feature = "io_uring_raw"))]
pub use io_uring_raw_rt::{
    RawIoUringRuntime, RawUringTcpListener, RawUringTcpStream, raw_uring_start,
    run_shards_raw_uring,
};
// What both io_uring backends promise the serve loop, checked for both.
#[cfg(all(
    test,
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
mod uring_tests;

// The embedded rustls CLIENT-listener TLS layer (#105, docs/design/TLS.md): the
// `ClientStream` enum the serve loop reads/writes (plain TcpStream OR a rustls
// TlsStream) plus the cert/key acceptor builder. Behind the `tls` feature (default
// ON); with `tls` off the crate has no rustls dep and exposes only the plaintext
// path (byte-unchanged). It is part of the I/O seam, NOT the Runtime trait: the
// trait's `Stream` type is unchanged, so the cluster-bus / repl links are untouched.
#[cfg(feature = "tls")]
pub mod tls;
#[cfg(feature = "tls")]
pub use tls::{
    ClientStream, HANDSHAKE_TIMEOUT, RECEIVE_ROOM, ReloadableAcceptor, TlsConfigError, accept_tls,
    build_acceptor, build_server_config,
};
// Intra-cluster transport security (PROD-3): the node-to-node secure stream + the client-side
// handshake + the shared-secret peer auth + the forged-length frame bound, reused by the Raft
// cluster-bus and the replication transports. Behind the same `tls` feature (default ON).
#[cfg(feature = "tls")]
pub use tls::{
    CLUSTER_TLS_SERVER_NAME, MAX_SECRET_LEN, SecretError, SecureStream, accept_cluster_tls,
    authenticate_peer, authenticate_peer_bounded, build_cluster_client_config, connect_tls,
    constant_time_eq, read_peer_secret, send_secret,
};

pub mod bootstrap;
pub use bootstrap::{ShardConfig, ShardId, ShardSet, available_shards};

// The dedicated-persist-thread CPU affinity primitives (#589): pin the off-core `ic-persist` thread
// to a reserved core so its encode+fsync stops stealing a pinned datapath serving core. A Linux
// scheduling primitive (`sched_setaffinity`); a graceful no-op on non-Linux. It lives in this runtime
// seam (not the `#![forbid(unsafe_code)]` binary) because the syscall is a small contained `unsafe`.
pub mod affinity;
pub use affinity::{AFFINITY_SUPPORTED, current_thread_cpus, pin_thread_to_cpus};

// The systemd socket-activation (sd_listen_fds) protocol parser (#389 Phase 2a). A PURE
// string->typed-result gate deciding whether to adopt an inherited listening fd vs self-bind; the
// raw-fd adoption itself is a thin Linux-only layer downstream. Cfg-free so it builds + unit-tests
// on every host (the dangerous parsing bugs are validated here, not on a live systemd box).
pub mod listen_fds;

// The per-shard fixed-buffer group pool bookkeeping (#284 io_uring datapath). A PURE
// free/outstanding ledger over buffer ids + the slab-offset arithmetic + the read back-pressure
// rule; it owns no memory and makes no syscall (the io_uring_register_buffers of the slab is the
// thin Linux layer built on this). Cfg-free + no `unsafe`, so the aliasing / double-free / off-by-one
// bookkeeping is validated on every host (cargo test + a HashSet oracle; miri-trivial).
pub mod buffer_pool;

// The io_uring startup CAPABILITY PROBE + datapath selection (#284 IOURING_DATAPATH.md "chosen by
// startup probe"). The pure `select_datapath` decision + its types are cfg-free (truth-table tested
// on every host); the real `probe_uring_caps` (creates a ring + register_probe) is Linux+feature
// gated, validated on a real kernel. It is the cross-kernel compatibility gate the fast datapaths
// select through, so one Linux artifact runs multishot on 6.x and falls back on older kernels.
pub mod uring_probe;

// The OneShotFixed io_uring datapath substrate (#284): recv over a per-shard REGISTERED fixed-buffer
// slab (tokio-uring FixedBufPool + read_fixed), the mid tier `select_datapath` picks when the kernel
// lacks multishot. Whole-module Linux + io_uring gated (it uses tokio-uring's ring types), so it
// compiles + is functionally tested only on the io_uring path (a real ring).
#[cfg(all(target_os = "linux", feature = "io_uring"))]
pub mod fixed_datapath;

/// Batched recv/send for the serve loop of the `ironcache` crate, provided PER BACKEND so that the ONE
/// loop serves both io_uring backends without losing what each does best:
///
/// * [`IoUringRuntime`] stages through its per-shard REGISTERED fixed-buffer slab (the OneShotFixed
///   fast path, #284) when the kernel selected it, else the owned recv/send.
/// * [`RawIoUringRuntime`] receives with one multishot operation per connection when the kernel has it
///   (#513), else with the owned recv, and sends large values straight out of the store (#515).
///
/// The choice is a static per-type dispatch, no `dyn`.
///
/// The connection of a stream is closed at once when the stream is dropped, whatever the kernel is still
/// doing for it.
#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
pub trait BatchedRecvSend:
    Runtime<Buf = Vec<u8>, Error = std::io::Error, Stream: std::os::fd::AsFd>
{
    /// Read the next batch, APPENDING into `read_buf`; returns bytes read (`0` = clean peer close).
    ///
    /// This can be given up at any time, and nothing gets lost: what the kernel receives in the meantime
    /// is there for the next call.
    fn recv_batch(
        &self,
        stream: &mut Self::Stream,
        read_buf: &mut Vec<u8>,
    ) -> impl Future<Output = std::io::Result<usize>>;

    /// Write the reply `data` in full, RETURNING the owned buffer for the serve loop to reuse.
    ///
    /// If this or one of the other sends is given up, nobody knows how much the peer has got. All that can
    /// be done with the stream then is to drop it.
    fn send_batch(
        &self,
        stream: &mut Self::Stream,
        data: Vec<u8>,
    ) -> impl Future<Output = std::io::Result<Vec<u8>>>;

    /// SCATTER-GATHER write (#515 P1): write the ordered list of owned buffers `bufs` in full as ONE
    /// logical reply, RETURNING them for reuse. This is the primitive the zero-copy GET flush builds
    /// on (#515): a later slice interleaves inline stored-value segments between framing segments so a
    /// present value is written store->socket with no intermediate copy. The io_uring backend
    /// overrides this with a real vectored `writev` (one iovec per buffer, no concatenation); the
    /// DEFAULT here is a behavior-preserving fallback that concatenates into one buffer and calls
    /// [`Self::send_batch`], so a backend without a vectored op (or a caller before the writev path is
    /// wired) stays correct + byte-identical. Empty `bufs` (or all-empty) is a no-op returning them.
    fn send_vectored(
        &self,
        stream: &mut Self::Stream,
        bufs: Vec<Vec<u8>>,
    ) -> impl Future<Output = std::io::Result<Vec<Vec<u8>>>> {
        async move {
            let total: usize = bufs.iter().map(Vec::len).sum();
            if total == 0 {
                return Ok(bufs);
            }
            // Fallback: one contiguous buffer, byte-identical to a vectored write of the same bytes.
            let mut flat = Vec::with_capacity(total);
            for b in &bufs {
                flat.extend_from_slice(b);
            }
            self.send_batch(stream, flat).await?;
            Ok(bufs)
        }
    }

    /// ZERO-COPY SPLICE write (#515): send the logical concatenation
    /// `out[0..at1] + val1 + out[at1..at2] + val2 + ... + out[at_n..]` as ONE `writev`, where each
    /// `val` is a caller-PINNED region ([`ZcInsert`]) spliced into `out` at its `at` offset -- so a
    /// stored value is written store->socket with NO copy into `out`. The framing (`$len\r\n`, `\r\n`,
    /// and every non-zero-copy reply) lives in `out`; only the value bytes are by-pointer.
    /// RETURNS `out` for reuse. Empty `inserts` is exactly a `send_batch(out)` (byte-identical).
    ///
    /// # The pin lifetime (why this is sound + a safe fn)
    ///
    /// Each `ZcInsert`'s `(ptr, len)` must stay valid + immutable until this send's CQE. The `pins`
    /// are OPAQUE owned handles (each a store `ZcPin` = a clone of the value's slot `Arc`) that KEEP
    /// those regions alive: this op OWNS `out` + the iovec array + `pins` for the whole write (and, if
    /// the returned future is dropped in flight, they move into the op's cancel-safe owned slot until
    /// the CQE). So a concurrent mutation of a pinned key COWs the LIVE slot (the store's #576
    /// `Arc::make_mut`) while the pin's frozen `Arc` here keeps the ORIGINAL bytes -- the kernel never
    /// reads freed memory, WITHOUT any fence. Each `ZcInsert.ptr` must point into a region a `pins`
    /// entry keeps alive; `inserts` must be sorted by `at` ascending with each `at <= out.len()`.
    ///
    /// This is a safe fn: memory safety follows from the op owning `pins` for the whole send (an
    /// unenforceable-by-types but structurally-guaranteed correspondence between each `ptr` and a held
    /// pin, which [`store::pin_value_frozen`] establishes by returning both together). It is a safe fn
    /// rather than `unsafe` because its only caller is the `#![forbid(unsafe_code)]` `ironcache` serve
    /// loop, which cannot write an `unsafe` block.
    ///
    /// The io_uring backend overrides this with a real vectored `writev`; the DEFAULT materializes the
    /// splice into one contiguous buffer + [`Self::send_batch`] (correct + byte-identical, but copies
    /// the values -- the fallback for a backend without a vectored op). `pins` are held until the copy
    /// + send complete.
    fn send_zc(
        &self,
        stream: &mut Self::Stream,
        out: Vec<u8>,
        inserts: Vec<ZcInsert>,
        pins: Vec<Box<dyn core::any::Any>>,
    ) -> impl Future<Output = std::io::Result<Vec<u8>>> {
        async move {
            if inserts.is_empty() {
                drop(pins); // no pinned regions referenced.
                return self.send_batch(stream, out).await;
            }
            // Fallback: materialize the spliced sequence into one buffer (copies the pinned values),
            // byte-identical to the vectored write of the same logical bytes.
            let total: usize = out.len() + inserts.iter().map(|i| i.len).sum::<usize>();
            let mut flat = Vec::with_capacity(total);
            let mut out_pos = 0usize;
            for ins in &inserts {
                flat.extend_from_slice(&out[out_pos..ins.at]);
                out_pos = ins.at;
                // SAFETY: per this method's contract, `ins.ptr..ins.ptr+ins.len` is a valid,
                // initialized region the caller keeps alive for the whole call.
                flat.extend_from_slice(unsafe { std::slice::from_raw_parts(ins.ptr, ins.len) });
            }
            flat.extend_from_slice(&out[out_pos..]);
            self.send_batch(stream, flat).await?;
            Ok(out)
        }
    }
}

/// One zero-copy value SPLICE for [`BatchedRecvSend::send_zc`] (#515): the pinned region `(ptr, len)`
/// to insert into the reply `out` buffer AT offset `at` (i.e. after `out[..at]`, before `out[at..]`).
/// The `at` offsets across a call's inserts are ascending and `<= out.len()`. The pointed-at bytes are
/// caller-pinned store memory (an inline value blob); see `send_zc`'s safety contract.
#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
#[derive(Clone, Copy, Debug)]
pub struct ZcInsert {
    /// The offset in the reply `out` buffer to splice the pinned region at.
    pub at: usize,
    /// The pinned region's start pointer (caller-owned store memory, valid until the send's CQE).
    pub ptr: *const u8,
    /// The pinned region's length in bytes.
    pub len: usize,
}

#[cfg(all(test, feature = "tokio"))]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn timer_completes() {
        let rt = TokioRuntime::new();
        // A small timer should resolve promptly without panicking.
        rt.timer(Duration::from_millis(1)).await;
    }

    #[test]
    fn accept_recv_send_roundtrip() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // A current-thread runtime with a LocalSet, mirroring how a shard runs.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async move {
            let runtime = TokioRuntime::new();
            let listener = tokio_rt::bind_reuseport("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::task::spawn_local(async move {
                let (mut stream, _peer) = runtime.accept(&listener).await.unwrap();
                let buf: Vec<u8> = Vec::with_capacity(64);
                let res = runtime.recv(&mut stream, buf).await.unwrap();
                assert_eq!(&res.buf[..res.n], b"PING\r\n");
                let reply = b"+PONG\r\n".to_vec();
                // send returns the buffer (owned-buffer model); reclaim it.
                let returned = runtime.send(&mut stream, reply).await.unwrap();
                assert_eq!(returned, b"+PONG\r\n");
            });

            let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
            client.write_all(b"PING\r\n").await.unwrap();
            let mut reply = [0u8; 7];
            client.read_exact(&mut reply).await.unwrap();
            assert_eq!(&reply, b"+PONG\r\n");
            server.await.unwrap();
        });
    }

    #[test]
    fn connect_send_recv_roundtrip() {
        // The outbound connect() seam: a client built ENTIRELY on Runtime methods
        // (connect + send + recv) talks to a Runtime accept loop, with no raw tokio
        // on the client side. This is the node-to-node path the cluster control
        // plane builds on.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        local.block_on(&rt, async move {
            let runtime = TokioRuntime::new();
            let listener = tokio_rt::bind_reuseport("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::task::spawn_local(async move {
                let (mut stream, _peer) = runtime.accept(&listener).await.unwrap();
                let buf: Vec<u8> = Vec::with_capacity(64);
                let res = runtime.recv(&mut stream, buf).await.unwrap();
                assert_eq!(&res.buf[..res.n], b"PING\r\n");
                let _ = runtime
                    .send(&mut stream, b"+PONG\r\n".to_vec())
                    .await
                    .unwrap();
            });

            let client = TokioRuntime::new();
            let mut peer = client.connect(addr).await.unwrap();
            let _ = client.send(&mut peer, b"PING\r\n".to_vec()).await.unwrap();
            let res = client
                .recv(&mut peer, Vec::with_capacity(16))
                .await
                .unwrap();
            assert_eq!(&res.buf[..res.n], b"+PONG\r\n");
            server.await.unwrap();
        });
    }
}
