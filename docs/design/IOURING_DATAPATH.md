# Design: io_uring net fast path with registered buffers and multishot ops

Issue: #28. Decisions: ADR-0002 (shared-nothing thread-per-core), ADR-0003
(determinism / Env seam). Related: #25 (core runtime, RUNTIME.md), #27 (runtime
abstraction seam), #26 (runtime bake-off), #67 (persistence write path).

## Goal and scope

IronCache's hot path is network I/O: accept, read a request, write a reply,
repeated across millions of ops per second per node. This spec designs the Linux
io_uring fast path so the steady state pays zero per-request heap allocation and
one `io_uring_enter` amortized across a batch. Scope: the per-shard ring
topology, the registered fixed-buffer slab and buffer groups, multishot accept
and recv with a one-shot fallback chosen by a startup probe, and how the path
degrades on older kernels. The cross-platform seam (the epoll/kqueue fallback
backend) lives in #27; this spec is the Linux datapath behind that seam. The
low-level binding is the `io-uring` crate [io-uring-crate-version].

## Design

### Ring topology

- One io_uring per shard, pinned to the same core as the shard's reactor
  (ADR-0002). A per-shard ring avoids cross-core completion routing, cache-line
  bouncing, and any locking on submission or completion; locks are unnecessary
  by construction [glommio-locks-never-necessary] [seastar-shared-nothing]. This
  matches Dragonfly's helio over io_uring with an epoll fallback
  [dragonfly-iouring-helio]. No buffer or completion ever crosses a shard.

### Registered fixed-buffer slab and buffer groups

- At shard init the shard allocates one contiguous slab, registers it with the
  ring once, and splits it into a kernel buffer group indexed by buffer-group id.
  Registration removes per-request pin/unpin and malloc. On recv completion the
  kernel returns the buffer id it filled; the shard parses the request in place
  and returns the buffer to the group on reply completion. No buffer leaves the
  shard, so there is no synchronization on the buffer pool. The pool is the
  per-shard owned-buffer pool the runtime seam exposes (#27).

### Multishot ops with one-shot fallback, chosen by startup probe

- Accept uses multishot accept where the kernel supports it: one SQE posts a CQE
  per new connection [io-uring-multishot-accept-kernel] (kernel ~5.19+), cutting
  SQE churn on the listener. Connection reads use multishot recv with the
  ring-provided buffer group [io-uring-multishot-recv-kernel] (kernel 6.0+),
  which removes per-read submission and per-read buffer handoff.
- A startup feature probe selects the path per ring rather than a compile-time
  cfg, so one Linux artifact runs across kernel versions: where multishot or
  provided buffers are absent, the ring falls back to re-armed one-shot accept
  and one-shot `Read`/`Recv` over owned fixed buffers [io-uring-read-opcode-kernel]
  (kernel 5.6+). Below 5.6 the io_uring path is not used at all; the #27
  epoll/kqueue backend serves that host [monoio-min-kernel-fallback].

### Pipelining and the shared persistence write path

- Multishot recv batches naturally: one completion can carry several pipelined
  commands, which the parser drains before the buffer returns to the group, and a
  batch of replies coalesces into one submission (#25). Persistence (#67) reuses
  this substrate rather than forking it: the snapshot/tiering writer gets its own
  registered write buffers from the same per-shard slab and submits fixed-buffer
  writes on the same per-shard ring, so durability shares the fast path.

### Resolved open decisions

- Buffer-group sizing under memory pressure: the per-shard slab is a fixed budget
  set at startup and counted against the shard's maxmemory share, not grown on
  demand; when the group is drained the shard applies read back-pressure (defers
  re-arming recv) instead of allocating, so a burst cannot blow the memory bound.
- SQPOLL vs explicit enter: default to explicit `io_uring_enter` with batched
  submission, because SQPOLL burns a kernel poller core at idle; SQPOLL is an
  opt-in for dedicated-core deployments where that idle cost is acceptable.
- Completion-queue overflow when a shard stalls: rely on the kernel CQ overflow
  list (no completions are lost), drain it on the next enter, and pair it with
  the read back-pressure above so a stalled shard sheds new reads rather than
  overrunning its CQ; a sustained-overflow counter feeds observability.
- Minimum kernel for the fast path: the multishot tier where the probe finds it,
  one-shot io_uring on 5.6+ otherwise, and the #27 epoll/kqueue backend below
  that. The fast path is always an optimization behind the #27 stable interface.

## Open questions

- The exact per-shard slab budget as a fraction of the shard memory share, and
  how it interacts with eviction (#48) under sustained read pressure.
- Whether reply-side writes should also use registered fixed buffers in the
  one-shot fallback tier, or only in the multishot tier.

## Acceptance and test hooks

- The steady-state read path performs zero heap allocations per request.
- The startup probe selects multishot accept/recv [io-uring-multishot-accept-kernel]
  [io-uring-multishot-recv-kernel] when present and falls back to one-shot ops
  [io-uring-read-opcode-kernel] otherwise, verified on two kernel versions.
- One ring per shard, pinned to the shard core, with no cross-core completion
  routing and no buffer crossing a shard.
- The read and persistence (#67) write paths share the same registered slab.
- A benchmark shows reduced syscalls/op versus the epoll baseline (#26 host
  sensitivity, runtime-bakeoff.md).

## Implementation status

There are two backends, both for Linux only. Each needs a Cargo feature of its name, which is off by
default, and has to be chosen at boot: `runtime = "io_uring"` or `"io_uring_raw"` in the configuration
(also `IRONCACHE_RUNTIME` and `--runtime`). The default is `tokio`.

| | `io_uring` (#28, #284) | `io_uring_raw` (#682) |
|---|---|---|
| Built on | `tokio-uring` | the `io-uring` crate, with a driver of its own |
| In the released Linux binaries and images | no, it does not build with musl | yes |
| Receives | one read at a time, into 64 registered buffers of 16 KiB per shard | multishot, into 256 provided buffers of 16 KiB per shard (#513) |
| If the kernel cannot do that | one read at a time, into other memory | the same |
| Large values that a `GET` finds (#515) | are put into the reply when it is sent | are sent right out of the store |

- If the binary or the kernel does not have what was chosen, or with TLS, the server uses tokio and logs
  why. So the choice does not keep a node from starting. Only the mode `shard-owners` is refused with it,
  because the io_uring servers listen on a single port.
- Each shard has a ring of its own. One thread accepts the connections and hands them to the shards in
  turn, as with tokio.
- [COALESCING_REBENCH.md](../bench/COALESCING_REBENCH.md) compares all three. io_uring is ahead of tokio
  with very deep pipelines (+37% at depth 32) and behind it otherwise (about 8% without pipelining).

Not built: multishot accept, TLS over io_uring, parsing a request where the kernel has put it (it is
copied into the connection's buffer once), and the shared write path for persistence.

### One loop serves every connection

`serve_connection` is the same for all of them. They only differ in how they receive and send
(`Connection` in `crates/ironcache/src/connection.rs`): there is one kind for tokio, with and without TLS,
and one for both io_uring backends. So messages, blocking commands, `CLIENT PAUSE`, `CLIENT KILL`, the
limits of a connection and the stop of the server work in the same way, and the tests for them run with
each backend (`also_with_io_uring!`).

While a connection waits for its client, something else can come first: a message, an element for a
blocking command, or the end of a pause. The loop then gives up receiving, and begins again later. But an
io_uring operation goes on when nobody waits for it any more. So the loop relies on two things
(`BatchedRecvSend`):

- **To give up receiving loses nothing.** Otherwise what the client sends next would end up in a buffer
  that nobody looks at. A read that is on its way belongs to the stream, and to receive again means to wait
  for the same one. With multishot, what has arrived stays with the connection.
- **A stream that is dropped is closed at once.** An operation that is on its way keeps its socket open,
  until the client sends something or leaves. That is why a stream calls `shutdown(2)` first, which ends
  them all; what has been sent before still arrives. The raw backend also gives the kernel what is in its
  queue before that. The operations in there only have the number of the socket, and the next connection
  can get the same one.

A connection receives while it sends (PROTOCOL.md "A client that sends more than it reads"). The kernel is
asked for both at once (`receive_while`). Usually there is nothing to receive until the replies have
arrived, and the loop then goes on waiting for the same read.

What does not fit into the socket waits in the kernel until the client has read something. That can take long,
and a replica may have the place of this node by then. The client must not get the rest of a reply about a write
in that case (REPLICATION.md). With tokio the connection looks right before each write. Here nobody would look
until the kernel has written the next part. So the connections are woken when the node loses its place, or its
contact with the majority (`replication/contact.rs`), and give up.

To let the others on the shard go on, a connection waits for an operation that does nothing (`give_way`,
`IORING_OP_NOP`). With `yield_now` alone they would not get far: the kernel only gets to see what they ask it
for when nobody on the shard has anything left to do.

A CI job (`io-uring` in `.github/workflows/rust.yml`) builds the first backend and tests it by itself. The
job `test (ubuntu-latest)` tests both, also with whole servers.

### The shared receive buffers of the raw backend

The kernel takes a whole buffer for each arrival, even for a single byte, and there are 256 of them for all
connections of a shard. So they are only kept until the completion is looked at: what has arrived is copied
to the connection, and the kernel gets the buffer back. A client that sends more than the server takes can't
use them up in this way, and nobody else has to wait.

- If nobody takes what has arrived for a connection, the kernel is told to stop at 64 KiB
  (`RECEIVED_LIMIT`). The rest waits in the socket until the connection receives again.
- If very many clients send at the same moment, the buffers can still run out for an instant. A connection
  that gets none reads once into a buffer of its own, and goes on with multishot after that.

## References

- ADR-0002, ADR-0003; issues #25, #27, #26, #67; docs/design/RUNTIME.md,
  docs/design/RUNTIME_ABSTRACTION.md, docs/experiments/runtime-bakeoff.md,
  docs/research/concurrency-runtime-rust.md, docs/research/dragonfly.md.
- Claims: [io-uring-crate-version], [io-uring-multishot-accept-kernel],
  [io-uring-multishot-recv-kernel], [io-uring-read-opcode-kernel],
  [monoio-min-kernel-fallback], [dragonfly-iouring-helio],
  [glommio-locks-never-necessary], [seastar-shared-nothing].
