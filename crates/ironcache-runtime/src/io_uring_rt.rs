// SPDX-License-Identifier: MIT OR Apache-2.0
//! The OPTIONAL Linux io_uring backend for [`crate::Runtime`] (PROD-10 / #28,
//! docs/design/IOURING_DATAPATH.md).
//!
//! This is an ADDITIVE, DEFAULT-OFF, Linux-only production backend behind the SAME
//! [`crate::Runtime`] trait the portable tokio backend ([`crate::TokioRuntime`])
//! implements. It is gated `#[cfg(all(target_os = "linux", feature = "io_uring"))]`,
//! so:
//!
//! * the DEFAULT build (no `io_uring` feature) never compiles this module, never
//!   pulls `tokio-uring`/`io-uring`, and is byte-identical to before (the static-musl
//!   default artifact is unaffected);
//! * a non-Linux target (macOS/Windows/BSD) never compiles it even WITH the feature on
//!   (the tokio backend always serves those hosts);
//! * only a Linux build with `--features io_uring` AND a boot-time `runtime = io_uring`
//!   selection drives this path; everything else falls back to the tokio backend.
//!
//! ## Why it fits the seam cleanly (ADR-0002 shared-nothing thread-per-core)
//!
//! `tokio-uring` is itself a CURRENT-THREAD runtime: [`tokio_uring::start`] builds one
//! `tokio::runtime::Builder::new_current_thread()` + a `LocalSet` and drives one io_uring
//! per thread. That is exactly IronCache's per-shard topology: one OS thread per shard,
//! one ring per shard, no buffer or completion crossing a core (RUNTIME.md, ADR-0002).
//! So this backend is a NEW `Runtime` impl, not a rewrite of the engine/serve logic: the
//! engine compiles against the unchanged trait, and the per-shard io_uring boot
//! ([`run_shards_uring`]) shares everything but the event loop with the tokio one.
//!
//! ## Owned-buffer model (RUNTIME_ABSTRACTION.md)
//!
//! io_uring's completion model REQUIRES the buffer to outlive the kernel call: a submitted
//! read/write hands the kernel a raw pointer + length and the buffer must not move or free
//! until the CQE arrives. The `Runtime` seam was shaped for exactly this -- `recv`/`send`
//! take and RETURN the owned [`Self::Buf`], never a borrowed slice -- so `send` maps directly
//! onto `tokio_uring::net::TcpStream::write_all` (which takes an owned buffer and returns
//! `(io::Result<_>, buf)`). What is received is copied once, out of the buffer of a read that
//! the connection keeps ([`UringTcpStream`]).
//!
//! ## Scope
//!
//! The serve loop goes through the shard's registered buffers ([`crate::fixed_datapath`]).
//! Multishot receives are only in the raw backend, `tokio-uring` has none. TLS over io_uring is
//! NOT composed (rustls' tokio `AsyncRead`/`AsyncWrite` adapters do not drive io_uring
//! submissions); a `runtime = io_uring` boot with TLS enabled FALLS BACK to the tokio backend
//! (documented in the boot selection), so TLS is never broken.

#![allow(clippy::module_name_repetitions)]

use crate::bootstrap::{ShardConfig, ShardId, ShardLife, ShardSet, start_shards};
use crate::uring_stream::UringTcpStream;
use crate::{RecvResult, Runtime};
use core::future::Future;
use core::time::Duration;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tokio_uring::net::{TcpListener, TcpStream};

/// The io_uring runtime backend. Zero-sized, exactly like [`crate::TokioRuntime`]: it
/// carries no shared state (it must not, per shared-nothing ADR-0002); the per-shard ring
/// lives in the `tokio_uring` runtime on the shard's thread, reached through the
/// thread-local runtime context, not through this handle.
#[derive(Debug, Clone, Copy, Default)]
pub struct IoUringRuntime;

impl IoUringRuntime {
    /// Construct the backend handle.
    #[must_use]
    pub fn new() -> Self {
        IoUringRuntime
    }
}

impl Runtime for IoUringRuntime {
    type Listener = TcpListener;
    type Stream = UringTcpStream;
    type Buf = Vec<u8>;
    type Error = io::Error;

    async fn accept(
        &self,
        listener: &Self::Listener,
    ) -> Result<(Self::Stream, SocketAddr), Self::Error> {
        let (socket, peer) = listener.accept().await?;
        // Disable Nagle to match the tokio backend: request/reply caches want low latency
        // over coalescing. A connection still works without it, so errors are ignored.
        let _ = socket.set_nodelay(true);
        Ok((UringTcpStream::new(socket), peer))
    }

    async fn connect(&self, addr: SocketAddr) -> Result<Self::Stream, Self::Error> {
        let socket = TcpStream::connect(addr).await?;
        let _ = socket.set_nodelay(true);
        Ok(UringTcpStream::new(socket))
    }

    async fn recv(
        &self,
        stream: &mut Self::Stream,
        mut buf: Self::Buf,
    ) -> Result<RecvResult<Self::Buf>, Self::Error> {
        // Without the shard's registered buffers. The serve loop uses those by way of
        // `BatchedRecvSend::recv_batch`.
        let n = stream.receive(None, &mut buf).await?;
        Ok(RecvResult { buf, n })
    }

    async fn send(
        &self,
        stream: &mut Self::Stream,
        buf: Self::Buf,
    ) -> Result<Self::Buf, Self::Error> {
        // Owned-buffer write, symmetric with `recv` and with `TokioRuntime::send`: write
        // ALL of the buffer's bytes (io_uring `write_all` resubmits on a short write), then
        // hand the owned buffer back so the caller (or a pool) can reclaim the allocation.
        let (res, buf) = stream.socket().write_all(buf).await;
        res?;
        Ok(buf)
    }

    async fn timer(&self, dur: Duration) -> () {
        // `tokio_uring::start` runs on a tokio current-thread runtime with the time driver
        // enabled (`enable_all`), so the canonical tokio timer drives the seam's timer here
        // too -- no separate io_uring timeout op is needed for the timer abstraction.
        tokio::time::sleep(dur).await;
    }

    fn spawn_on_shard<F>(&self, task: F)
    where
        F: Future<Output = ()> + 'static,
    {
        // `tokio_uring::spawn` pins the task to THIS thread's `LocalSet` (the shard's ring
        // runs there), never migrating across cores (ADR-0002). It does not require `Send`,
        // matching the thread-per-core `!Send`-futures property.
        tokio_uring::spawn(task);
    }
}

/// Run the shard set on the io_uring backend (Linux, `runtime = io_uring`, PLAINTEXT). It is
/// [`crate::bootstrap::run_shards`], but the event loop of each shard is a `tokio_uring` runtime, so each
/// has a ring of its own, and each connection is adopted onto it with [`UringTcpStream::from_std`].
///
/// # Errors
///
/// As those of [`crate::bootstrap::run_shards`]. A shard whose ring can't be set up panics; the boot
/// looks first whether the kernel has io_uring at all ([`crate::uring_probe`]).
pub fn run_shards_uring<S, Fut, I, D, DFut>(
    cfg: &ShardConfig,
    serve: S,
    inboxes: Vec<I>,
    drain: D,
) -> io::Result<ShardSet>
where
    S: Fn(IoUringRuntime, UringTcpStream, ShardId, Arc<AtomicBool>) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + 'static,
    I: Send + 'static,
    D: Fn(usize, I, Arc<AtomicBool>) -> DFut + Clone + Send + 'static,
    DFut: Future<Output = ()> + 'static,
{
    start_shards(
        cfg,
        |total| Ok(vec![tokio_uring::start::<ShardLife>; total]),
        move |connection, shard, shutdown| {
            let stream = UringTcpStream::from_std(connection);
            Ok(serve(IoUringRuntime::new(), stream, shard, shutdown))
        },
        inboxes,
        drain,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The io_uring backend satisfies the same `accept` / `recv` / `send` round-trip the
    /// tokio backend's test exercises, proving the owned-buffer append semantics map
    /// correctly onto `tokio_uring`'s start-of-buffer read + `set_init` (the subtle part:
    /// `recv` must APPEND, which we get via `buf.slice(start..)`). Runs entirely inside a
    /// `tokio_uring::start` shard-style runtime. Linux + feature-gated, so it runs only in CI
    /// on the io_uring path.
    #[test]
    fn accept_recv_send_roundtrip_uring() {
        tokio_uring::start(async {
            let runtime = IoUringRuntime::new();
            let std_listener =
                crate::tokio_rt::bind_reuseport_std("127.0.0.1:0".parse().unwrap()).unwrap();
            let addr = std_listener.local_addr().unwrap();
            let listener = TcpListener::from_std(std_listener);

            let server = tokio_uring::spawn(async move {
                let (mut stream, _peer) = runtime.accept(&listener).await.unwrap();
                // Pre-seed the buffer with one byte to prove `recv` APPENDS rather than
                // overwriting from index 0.
                let mut buf: Vec<u8> = Vec::with_capacity(64);
                buf.push(b'X');
                let res = runtime.recv(&mut stream, buf).await.unwrap();
                assert_eq!(res.n, 6);
                assert_eq!(&res.buf, b"XPING\r\n");
                let returned = runtime
                    .send(&mut stream, b"+PONG\r\n".to_vec())
                    .await
                    .unwrap();
                assert_eq!(returned, b"+PONG\r\n");
            });

            // Client side over the io_uring connect/send/recv seam.
            let client = IoUringRuntime::new();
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
