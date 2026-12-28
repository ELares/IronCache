// SPDX-License-Identifier: MIT OR Apache-2.0
//! Thread-per-core bootstrap (RUNTIME.md "topology", ADR-0002).
//!
//! [`run_shards`] spawns one OS thread per shard, each with its own current-thread
//! tokio runtime and `LocalSet` (the shard executor). A single dedicated ACCEPTOR
//! thread owns the one listening socket and round-robins each accepted connection
//! to a shard over a per-shard channel; the receiving shard adopts the connection
//! onto ITS reactor and serves it entirely on that shard, so per-connection state
//! is core-local with no shared hot-path structure.
//!
//! ## Why a userspace acceptor instead of per-shard `SO_REUSEPORT`
//!
//! Earlier each shard bound its own `SO_REUSEPORT` listener and ran its own accept
//! loop, relying on the KERNEL to load-balance accepts across the listeners. That
//! balances on Linux but NOT on macOS/BSD, where accepts concentrate on a single
//! listener, so N shards behaved like one shard for I/O (all connections funneled
//! to one core). Distributing accepts in USERSPACE (one acceptor, round-robin to
//! per-shard channels) is portable: it balances identically on every platform and
//! makes throughput scale with shard count. The acceptor only does `accept()` +
//! hand-off; the connection still lives its whole life on the shard that adopts it
//! (which shard accepts a connection does not affect correctness, only I/O spread,
//! because keyspace ops route by key through the coordinator).
//!
//! The per-connection serve logic is supplied by the caller as an async closure
//! over the shard's [`crate::Runtime`], keeping this layer free of any protocol or
//! command knowledge.
//!
//! The starts for io_uring only differ in the event loop that a shard gets, and in how a connection gets onto
//! it. Everything else is in `start_shards`, for all of them.

use core::time::Duration;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

#[cfg(unix)]
use crate::folder_lock::FolderLock;

/// A shard identity: which shard (`index`) of how many (`total`). Used for
/// per-shard counters (OBSERVABILITY.md) and for the `k = HASH(KEY) % N` routing
/// rule once a store exists (ADR-0002); PR-1 has no store, so it is identity only.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardId {
    /// This shard's index in `[0, total)`.
    pub index: usize,
    /// The total number of shards `N`.
    pub total: usize,
}

/// Whether a server takes new connections. While it doesn't, they wait in the queue of its listening socket,
/// and nobody is refused.
///
/// A live upgrade needs this: for a while two processes have the same listening socket, and whoever connects
/// should only meet the one that serves.
#[derive(Debug, Clone)]
pub struct AcceptGate(Arc<AtomicBool>);

impl AcceptGate {
    /// A gate that is open or closed for now.
    #[must_use]
    pub fn new(is_open: bool) -> Self {
        AcceptGate(Arc::new(AtomicBool::new(is_open)))
    }

    /// Take new connections, also those that have been waiting.
    pub fn open(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    /// Let new connections wait. One that comes at this very moment may still be taken.
    pub fn close(&self) {
        self.0.store(false, Ordering::SeqCst);
    }

    /// Whether new connections are taken.
    #[must_use]
    pub fn is_open(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// How many shards to run and where to bind. The shard count defaults to the
/// available parallelism (CONFIG.md) but is overridable.
#[derive(Debug, Clone)]
pub struct ShardConfig {
    /// Number of shards (one OS thread / current-thread runtime each).
    pub shards: usize,
    /// The single address the acceptor thread binds and accepts on; connections
    /// are then round-robined to the shards in userspace.
    pub bind: SocketAddr,
    /// SHARD-OWNER ENDPOINTS (#517): when `true`, bind ONE listener PER shard at
    /// `bind.port() + i` (shard `i`), each homing its accepted connections on THAT shard, instead of
    /// one listener round-robining across shards. A cluster-aware client then routes each key to the
    /// port of the shard that owns it (`CLUSTER SLOTS`), so the connection lands on the key's owner
    /// and the internal cross-shard hop is skipped. `false` (the default) keeps the single-acceptor
    /// round-robin. Uses DISTINCT PORTS (not `SO_REUSEPORT`), so it is portable and needs no kernel
    /// accept-balancing.
    pub shard_owner_ports: bool,
    /// How long a stopping shard waits for its drain task once its connections are done, before it
    /// leaves without it: [`DRAIN_GRACE`], or longer if the drain task has something to finish first.
    pub drain_task_grace: Duration,
    /// Closed, it keeps the server from taking new connections. The caller has a clone of it.
    pub accept_gate: AcceptGate,
}

/// A handle to a running set of shards, used to signal graceful shutdown and join.
#[derive(Debug)]
pub struct ShardSet {
    shutdown: Arc<AtomicBool>,
    handles: Vec<std::thread::JoinHandle<()>>,
    /// The listening sockets for clients. The acceptors have them open for as long as they run.
    listeners: Vec<Weak<TcpListener>>,
    #[cfg(unix)]
    data_dir: Option<FolderLock>,
}

/// The grace window a shard waits for its in-flight connection tasks to finish
/// after it stops accepting, before it returns regardless (SHUTDOWN.md bounded
/// drain). Kept here so the bound is one constant; the binary may make it a knob.
pub const DRAIN_GRACE: Duration = Duration::from_secs(5);

impl ShardSet {
    /// Signal all shards to stop accepting and drain, then wait for their threads.
    ///
    /// Each shard performs a BOUNDED drain (see [`DRAIN_GRACE`]): it stops
    /// accepting, then awaits its live connection tasks until they finish or the
    /// grace window elapses, and only then its accept loop returns. This call
    /// joins every shard thread and surfaces the FIRST join error (a shard thread
    /// that panicked) rather than silently discarding it.
    ///
    /// # Errors
    ///
    /// Returns the first thread-join error if any shard thread panicked.
    pub fn shutdown_and_join(self) -> std::thread::Result<()> {
        self.shutdown.store(true, Ordering::SeqCst);
        let mut first_err: std::thread::Result<()> = Ok(());
        for h in self.handles {
            if let Err(e) = h.join() {
                // Keep joining the rest, but remember the first panic to surface.
                if first_err.is_ok() {
                    first_err = Err(e);
                }
            }
        }
        first_err
    }

    /// The shared shutdown flag, so a signal handler can flip it without holding
    /// the [`ShardSet`]. Reads are relaxed-acceptable: shutdown is level-triggered.
    #[must_use]
    pub fn shutdown_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.shutdown)
    }

    /// Another handle of the listening socket for clients. In a live upgrade the new process gets it. A
    /// connection that waits there to be taken is not lost when this process ends.
    ///
    /// # Errors
    ///
    /// There is more than one such socket (shard-owners mode, #517), or it is closed because the server stops.
    pub fn listener(&self) -> io::Result<TcpListener> {
        let [listener] = &self.listeners[..] else {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "each shard has a listening socket of its own",
            ));
        };
        let listener = listener.upgrade();
        let is_closed = || io::Error::other("the server does not take connections any more");
        listener.ok_or_else(is_closed)?.try_clone()
    }

    /// Keep the folder with the data of these shards locked until all of them have ended.
    #[cfg(unix)]
    pub fn keep_locked(&mut self, data_dir: FolderLock) {
        self.data_dir = Some(data_dir);
    }

    /// The folder that [`Self::keep_locked`] was called with.
    #[cfg(unix)]
    #[must_use]
    pub fn data_dir(&self) -> Option<&FolderLock> {
        self.data_dir.as_ref()
    }
}

/// The default shard count: the host's available parallelism (CONFIG.md). Never
/// zero (a degenerate host reports at least one).
#[must_use]
pub fn available_shards() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

#[cfg(feature = "tokio")]
mod start {
    use super::{AcceptGate, DRAIN_GRACE, ShardConfig, ShardId, ShardSet};
    use crate::TokioRuntime;
    use crate::tokio_rt::listener_for;
    use core::future::Future;
    use core::pin::Pin;
    use core::time::Duration;
    use std::cell::Cell;
    use std::io;
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread::JoinHandle;
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

    /// All that a shard does from its start to its end. It runs on the event loop of the shard, inside of a
    /// `LocalSet`.
    pub(crate) type ShardLife = Pin<Box<dyn Future<Output = ()>>>;

    /// How often an acceptor looks whether there is something new: a connection, the gate, or the end.
    const POLL: Duration = Duration::from_millis(1);

    /// Run the shard set. ONE listener is bound up front and a single dedicated
    /// ACCEPTOR thread round-robins accepted connections to the shards over a
    /// per-shard channel (userspace load-balancing, portable across platforms; see
    /// the module docs for why this replaces per-shard `SO_REUSEPORT`). For each
    /// shard this spawns an OS thread that:
    ///   1. runs its own current-thread tokio runtime (NOT multi-thread; ADR-0002),
    ///   2. awaits ITS connection channel for inbound `std::net::TcpStream`s handed
    ///      over by the acceptor, adopting each onto THIS shard's reactor with
    ///      `tokio::net::TcpStream::from_std` (the connection now lives on this core),
    ///   3. spawns `serve` per connection on the shard-local `LocalSet`,
    ///   4. stops taking new connections and drains in-flight tasks when the
    ///      shutdown flag is set.
    ///
    /// `serve` is cloned per shard and invoked per connection with the shard's
    /// [`TokioRuntime`], the accepted [`tokio::net::TcpStream`], the [`ShardId`],
    /// AND the shared shutdown flag (#543): a per-connection serve loop that PARKS
    /// (e.g. a pub/sub subscriber blocked on its push channel) can then race the
    /// same flag the acceptor and drain loop watch, so a graceful stop closes it
    /// PROMPTLY instead of blocking the shard-thread join until the drain grace.
    /// It returns a `'static` future (the connection task).
    ///
    /// `inboxes` hands each shard ITS OWN cross-shard inbound item by index (the
    /// coordinator's per-shard MPSC receiver, COORDINATOR.md #107): shard `index`
    /// takes `inboxes[index]` and the `drain` closure turns it into a background
    /// drain-loop future spawned on the shard's LocalSet ALONGSIDE the accept loop, so
    /// a shard processes both newly-accepted connections AND cross-shard work routed to
    /// the keys it owns. The seam is GENERIC over the item type `I` and the drain
    /// closure so this runtime layer stays free of the coordinator's concrete types
    /// (no `ShardWork`/`Receiver` naming leaks here); the binary supplies both. A
    /// length mismatch (`inboxes.len() != total`) is a wiring bug and panics.
    ///
    /// `drain` gets the index of its shard, the same as in the [`ShardId`] that `serve` gets, and the
    /// shutdown flag: a drain task can save its shard (#139) before the shard's thread ends.
    ///
    /// Returns a [`ShardSet`] for shutdown/join.
    ///
    /// # Errors
    ///
    /// If a port cannot be bound, or if there is not enough of something to start all shards, file
    /// descriptors or threads for example. The caller is expected to end the process then: the shards
    /// that had started by that time are not stopped.
    pub fn run_shards<S, Fut, I, D, DFut>(
        cfg: &ShardConfig,
        serve: S,
        inboxes: Vec<I>,
        drain: D,
    ) -> io::Result<ShardSet>
    where
        S: Fn(TokioRuntime, tokio::net::TcpStream, ShardId, Arc<AtomicBool>) -> Fut
            + Clone
            + Send
            + 'static,
        Fut: Future<Output = ()> + 'static,
        I: Send + 'static,
        D: Fn(usize, I, Arc<AtomicBool>) -> DFut + Clone + Send + 'static,
        DFut: Future<Output = ()> + 'static,
    {
        start_shards(
            cfg,
            tokio_event_loops,
            move |connection, shard, shutdown| {
                // From here on the shard's reactor watches it, and that needs a socket that doesn't block.
                connection.set_nonblocking(true)?;
                let stream = tokio::net::TcpStream::from_std(connection)?;
                Ok(serve(TokioRuntime::new(), stream, shard, shutdown))
            },
            inboxes,
            drain,
        )
    }

    /// The event loops of `total` shards: a current-thread runtime for each.
    fn tokio_event_loops(total: usize) -> io::Result<Vec<impl FnOnce(ShardLife) + Send + 'static>> {
        let event_loop = |index: usize| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build();
            let event_loop = runtime.map(|runtime| {
                move |life: ShardLife| tokio::task::LocalSet::new().block_on(&runtime, life)
            });
            event_loop.map_err(|e| {
                let why = format!("cannot start the event loop of shard {index} of {total}: {e}");
                io::Error::new(e.kind(), why)
            })
        };
        (0..total).map(event_loop).collect()
    }

    /// What [`run_shards`] does, for any kind of event loop.
    ///
    /// `event_loops` makes one for each shard, which then runs in the shard's thread. `serve` is called there
    /// for each connection: it takes the connection in, and returns what serves it.
    pub(crate) fn start_shards<L, S, Fut, I, D, DFut>(
        cfg: &ShardConfig,
        event_loops: impl FnOnce(usize) -> io::Result<Vec<L>>,
        serve: S,
        inboxes: Vec<I>,
        drain: D,
    ) -> io::Result<ShardSet>
    where
        L: FnOnce(ShardLife) + Send + 'static,
        S: Fn(TcpStream, ShardId, Arc<AtomicBool>) -> io::Result<Fut> + Clone + Send + 'static,
        Fut: Future<Output = ()> + 'static,
        I: Send + 'static,
        D: Fn(usize, I, Arc<AtomicBool>) -> DFut + Clone + Send + 'static,
        DFut: Future<Output = ()> + 'static,
    {
        let total = cfg.shards.max(1);
        assert_eq!(inboxes.len(), total, "each shard needs an inbox of its own");

        // What can fail comes first, before any thread is there, so that it is an error of this call: the
        // listening sockets, and the event loop of each shard. If one of those were missing, its keys could
        // not be used and the node would never become ready, but it would look alive to an orchestrator.
        let listeners: Vec<Arc<TcpListener>> = if cfg.shard_owner_ports {
            let listeners = bind_shard_owner_listeners(cfg.bind, total)?;
            listeners.into_iter().map(Arc::new).collect()
        } else {
            vec![Arc::new(listener_for(cfg.bind)?)]
        };
        let event_loops = event_loops(total)?;
        let weak_listeners = listeners.iter().map(Arc::downgrade).collect();

        // A channel for the connections of each shard. It has no limit, so that a shard which is busy for a
        // moment does not keep the acceptor from the others.
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..total).map(|_| unbounded_channel::<TcpStream>()).unzip();
        let shutdown = Arc::new(AtomicBool::new(false));
        let mut handles = start_acceptors(cfg, listeners, &senders, &shutdown)?;

        let of_shards = inboxes.into_iter().zip(receivers).zip(event_loops);
        for (index, ((inbox, accepted), event_loop)) in of_shards.enumerate() {
            let shard = ShardId { index, total };
            let (serve, drain, cfg) = (serve.clone(), drain.clone(), cfg.clone());
            let shutdown = Arc::clone(&shutdown);
            let life = move || -> ShardLife {
                Box::pin(async move {
                    // The drain task comes first: a shard may own keys and never get a connection. The two
                    // take turns on this thread, they never run side by side.
                    let drain_task = drain(index, inbox, Arc::clone(&shutdown));
                    let drain_task = tokio::task::spawn_local(drain_task);
                    serve_loop(accepted, &serve, shard, &shutdown).await;
                    // It sees the shutdown flag, too, and ends when it has finished what it has to do, the
                    // final save for example. That would be lost if this didn't wait. But no task may keep
                    // the server from stopping.
                    let grace = cfg.drain_task_grace;
                    if tokio::time::timeout(grace, drain_task).await.is_err() {
                        tracing::warn!(
                            "shard {index}: drain task did not finish within the grace window; \
                             proceeding with shutdown"
                        );
                    }
                })
            };
            let thread = std::thread::Builder::new().name(format!("ironcache-shard-{index}"));
            handles.push(thread.spawn(move || run_shard(index, event_loop, life))?);
        }

        Ok(ShardSet {
            shutdown,
            handles,
            listeners: weak_listeners,
            #[cfg(unix)]
            data_dir: None,
        })
    }

    /// Run a shard in its thread. If it panics, that is logged, and whoever joins the thread gets the panic.
    fn run_shard(
        index: usize,
        event_loop: impl FnOnce(ShardLife),
        life: impl FnOnce() -> ShardLife,
    ) {
        let run = std::panic::AssertUnwindSafe(|| event_loop(life()));
        if let Err(panic) = std::panic::catch_unwind(run) {
            tracing::error!("shard {index}: it panicked; its thread ends");
            std::panic::resume_unwind(panic);
        }
    }

    /// SHARD-OWNER binding (#517): bind ONE listener per shard at `bind.port() + i`, in shard order.
    ///
    /// Binds ALL N up front so a mid-list port conflict/overflow fails boot BEFORE any acceptor
    /// thread is spawned -- no orphaned acceptors left running on the ports that did bind. Rejects
    /// systemd socket activation (`LISTEN_FDS`, #389): activation hands ONE inherited fd for ONE
    /// port, but this mode needs N DISTINCT self-bound ports; adopting the one fd N times (as
    /// `listener_for` would, since it ignores its `addr` under activation) would alias it (a
    /// multi-close-unsound double free on shutdown) AND leave ports `base+1..` unbound. The two are
    /// fundamentally incompatible, so reject the combo loudly (mirroring the io_uring guard in
    /// `Config::validate`). A malformed activation env -> `Err` -> treated as inactive, and
    /// `listener_for` then self-binds, which is correct here.
    fn bind_shard_owner_listeners(bind: SocketAddr, total: usize) -> io::Result<Vec<TcpListener>> {
        if crate::listen_fds::from_env()
            .map(|fds| !fds.is_empty())
            .unwrap_or(false)
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "shard-owners mode is incompatible with systemd socket activation (LISTEN_FDS): it \
                 needs N distinct self-bound ports, but activation supplies one inherited socket for \
                 one port",
            ));
        }
        let mut listeners = Vec::with_capacity(total);
        for index in 0..total {
            let offset = u16::try_from(index).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "shard index exceeds u16")
            })?;
            let port = bind.port().checked_add(offset).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "shard-owner port {} + shard {index} overflows u16 (lower the base port or \
                         the shard count)",
                        bind.port()
                    ),
                )
            })?;
            listeners.push(listener_for(SocketAddr::new(bind.ip(), port))?);
        }
        Ok(listeners)
    }

    /// Start the threads that accept connections, one for each listening socket. A shard-owner's one hands all
    /// of its connections to that shard, so a client that dials the port of a key's owner lands there. Else
    /// there is one for all shards, which get the connections in turn.
    ///
    /// They are plain threads without an event loop. Only they have the `shards` for long: a shard sees by
    /// its channel being closed that there is no acceptor any more.
    fn start_acceptors(
        cfg: &ShardConfig,
        listeners: Vec<Arc<TcpListener>>,
        shards: &[UnboundedSender<TcpStream>],
        shutdown: &Arc<AtomicBool>,
    ) -> io::Result<Vec<JoinHandle<()>>> {
        let mut handles = Vec::with_capacity(listeners.len());
        let shards = shards.chunks(shards.len() / listeners.len());
        for (index, (listener, shards)) in listeners.into_iter().zip(shards).enumerate() {
            let (shards, gate) = (shards.to_vec(), cfg.accept_gate.clone());
            let shutdown = Arc::clone(shutdown);
            let thread = std::thread::Builder::new().name(format!("ironcache-acceptor-{index}"));
            handles.push(thread.spawn(move || accept_loop(&listener, &shards, &gate, &shutdown))?);
        }
        Ok(handles)
    }

    /// Accept connections until the server stops, and hand them to the `shards` in turn.
    ///
    /// It never waits in `accept`, because it has to see the end and the gate as well. A nap of 1 ms is far
    /// from a busy loop, and only makes the first connection after a quiet moment wait.
    fn accept_loop(
        listener: &TcpListener,
        shards: &[UnboundedSender<TcpStream>],
        gate: &AcceptGate,
        shutdown: &AtomicBool,
    ) {
        if let Err(e) = listener.set_nonblocking(true) {
            tracing::warn!("acceptor: set_nonblocking failed: {e}; shutdown may be delayed");
        }
        // A plain counter and no chance: an even spread needs no more.
        let mut turns = (0..shards.len()).cycle();
        while !shutdown.load(Ordering::Relaxed) {
            if !gate.is_open() {
                std::thread::sleep(POLL);
                continue;
            }
            match listener.accept() {
                Ok((connection, _peer)) => {
                    // Whoever asks and waits for the answer wants no delay by Nagle's algorithm.
                    let _ = connection.set_nodelay(true);
                    let shard = turns.next().unwrap_or(0);
                    // A shard that has died can't have it. That is no reason to die as well.
                    if let Err(e) = shards[shard].send(connection) {
                        tracing::warn!("acceptor: shard {shard} channel closed: {e}");
                    }
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::sleep(POLL),
                // Too many open files for example: that may be over soon.
                Err(e) => {
                    tracing::warn!("acceptor: accept error: {e}");
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }

    /// How many connections a shard has. Only its own thread counts, so this needs no atomics (ADR-0002).
    type LiveTasks = Rc<Cell<usize>>;

    /// Counts a connection for as long as its task is there, whichever way that ends.
    struct LiveGuard(LiveTasks);

    impl LiveGuard {
        fn new(live: &LiveTasks) -> Self {
            live.set(live.get() + 1);
            LiveGuard(Rc::clone(live))
        }
    }

    impl Drop for LiveGuard {
        fn drop(&mut self) {
            self.0.set(self.0.get().saturating_sub(1));
        }
    }

    /// Serve the connections that the acceptor hands to this shard, until the server stops. Each lives its
    /// whole life on this thread (ADR-0002).
    async fn serve_loop<S, Fut>(
        mut accepted: UnboundedReceiver<TcpStream>,
        serve: &S,
        shard: ShardId,
        shutdown: &Arc<AtomicBool>,
    ) where
        S: Fn(TcpStream, ShardId, Arc<AtomicBool>) -> io::Result<Fut>,
        Fut: Future<Output = ()> + 'static,
    {
        let live = LiveTasks::default();
        while !shutdown.load(Ordering::Relaxed) {
            // It also has to see the end when nobody connects.
            let connection = tokio::select! {
                connection = accepted.recv() => connection,
                () = tokio::time::sleep(Duration::from_millis(100)) => continue,
            };
            // The acceptor is gone: the server stops.
            let Some(connection) = connection else { break };
            match serve(connection, shard, Arc::clone(shutdown)) {
                Ok(serving) => {
                    let guard = LiveGuard::new(&live);
                    tokio::task::spawn_local(async move {
                        let _guard = guard;
                        serving.await;
                    });
                }
                Err(e) => tracing::warn!(
                    "shard {}: cannot take in a connection, so it is closed: {e}",
                    shard.index
                ),
            }
        }
        drain_live_tasks(&live, shard).await;
    }

    /// Give the connections that are still there time to finish (SHUTDOWN.md): until all of them are gone,
    /// but no longer than [`DRAIN_GRACE`], because a slow client must not keep the server from stopping.
    async fn drain_live_tasks(live: &LiveTasks, shard: ShardId) {
        let all_gone = async {
            while live.get() > 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        let in_time = tokio::time::timeout(DRAIN_GRACE, all_gone).await;
        if in_time.is_err() {
            tracing::warn!(
                "shard {}: drain grace elapsed with {} connection task(s) still live; proceeding with \
                 shutdown",
                shard.index,
                live.get()
            );
        }
    }
}

#[cfg(feature = "tokio")]
pub use start::run_shards;
#[cfg(all(
    target_os = "linux",
    any(feature = "io_uring", feature = "io_uring_raw")
))]
pub(crate) use start::{ShardLife, start_shards};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn available_shards_is_at_least_one() {
        assert!(available_shards() >= 1);
    }

    #[test]
    fn shard_id_fields() {
        let s = ShardId { index: 2, total: 4 };
        assert_eq!(s.index, 2);
        assert_eq!(s.total, 4);
    }

    /// A server that greets everybody who connects.
    #[cfg(all(unix, feature = "tokio"))]
    macro_rules! greeting_server {
        ($run_shards:path) => {
            |cfg| {
                $run_shards(
                    cfg,
                    |rt, stream, _, _| greet(rt, stream),
                    vec![(), ()],
                    |_, (), _| async {},
                )
            }
        };
    }

    #[cfg(all(unix, feature = "tokio"))]
    async fn greet<R: crate::Runtime<Buf = Vec<u8>>>(rt: R, mut stream: R::Stream) {
        let _ = rt.send(&mut stream, b"hello".to_vec()).await;
    }

    #[cfg(all(unix, feature = "tokio"))]
    #[test]
    fn connections_wait_while_the_gate_is_closed() {
        check_the_gate(greeting_server!(run_shards));
    }

    #[cfg(all(target_os = "linux", feature = "io_uring"))]
    #[test]
    fn connections_wait_while_the_gate_is_closed_with_io_uring() {
        check_the_gate(greeting_server!(crate::run_shards_uring));
    }

    #[cfg(all(target_os = "linux", feature = "io_uring_raw"))]
    #[test]
    fn connections_wait_while_the_gate_is_closed_with_raw_io_uring() {
        check_the_gate(greeting_server!(crate::run_shards_raw_uring));
    }

    #[cfg(all(unix, feature = "tokio"))]
    fn check_the_gate(start: impl FnOnce(&ShardConfig) -> std::io::Result<ShardSet>) {
        use std::io::Read as _;
        use std::net::TcpStream;

        let gate = AcceptGate::new(false);
        let set = start(&ShardConfig {
            shards: 2,
            bind: "127.0.0.1:0".parse().unwrap(),
            shard_owner_ports: false,
            drain_task_grace: DRAIN_GRACE,
            accept_gate: gate.clone(),
        })
        .unwrap();
        let address = set.listener().unwrap().local_addr().unwrap();

        let is_greeted_within = |mut client: &TcpStream, limit: Duration| {
            client.set_read_timeout(Some(limit)).unwrap();
            client.read_exact(&mut [0; 5]).is_ok()
        };
        for _ in 0..2 {
            // Nobody is refused.
            let clients = [(); 4].map(|()| TcpStream::connect(address).unwrap());
            assert!(!is_greeted_within(&clients[0], Duration::from_millis(100)));
            gate.open();
            for client in &clients {
                assert!(is_greeted_within(client, Duration::from_secs(20)));
            }
            gate.close();
            // The acceptor may have been past the gate already.
            std::thread::sleep(Duration::from_millis(100));
        }
        set.shutdown_and_join().unwrap();
    }
}
