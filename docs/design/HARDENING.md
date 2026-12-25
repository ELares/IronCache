# Design: RESP request-size and adversarial-input hardening

Issue: #138 (merged from the failure-ops and security-threat audit lenses).
Related: #15 (parser), #137 (connection admission), #18 (errors), #95 (fuzzing).

## Goal and scope

The parser is the first code an unauthenticated client reaches, so its limits are
a security surface, not fixed compatibility constants. This specifies the
configurable bounds that keep a crafted or dribbled request from exhausting
memory or CPU, each with a clean protocol-error-or-disconnect contract and a
metric. It complements connection-level admission (#137): this document bounds a
single frame, #137 bounds aggregate connections and output buffers.

## Design

Each limit is a config knob (#85) with a safe default and a defined failure mode:

- **`proto-max-bulk-len`** (default 512 MB [bulk-string-max-512mb]): max single
  bulk-string length. Exceeding it is an `ERR` protocol error and the connection
  is closed.
- **Multibulk element cap:** at most 1,048,576 elements in one request array, as in
  older versions of Redis (7.4 takes any number). Bounds the `*<huge>` announcement
  vector. Exceeding closes the connection.
- **Before the login:** as long as a client has to log in, a request of it may have
  no more than 10 elements of 16 KiB each, and it may be no more than 1 MiB ahead of
  its replies. The limits of a request are those of Redis, and so are the errors.
  They are enough for every way to log in.
- **Total query-buffer cap (`query-buffer-limit`, default 1 GiB, #528):** the
  total bytes that have arrived on a connection and have not run yet are capped,
  defeating the slow-loris / memory-amplification vector where a client
  announces a large multibulk (`*<huge>\r\n`) and then DRIBBLES the elements: the
  frame never completes, so the read buffer would otherwise grow without bound.
  This is enforced at the CONNECTION level (the accumulated read buffer,
  not a single in-progress frame): after each recv grows the buffer the serve loop
  compares its length against the live cap and CLOSES the connection when it is
  exceeded. It also counts for a client that sends commands and does not read the
  replies (PROTOCOL.md). `0` disables it (Redis `client-query-buffer-limit`
  parity). Runtime-settable via `CONFIG SET query-buffer-limit`.
  NOTE: this is the bound that is actually implemented. Earlier revisions of this
  document described a per-frame "accumulated incomplete-frame bound" that did not
  exist in the code; the real protection is this per-connection query-buffer cap
  (its inbound analog is the `output-buffer-limit` output cap below).
- **Output-buffer cap (`output-buffer-limit`, default 1 GiB, PROD-SAFETY #5 /
  #529):** the total pending reply bytes for a connection are capped, both at the
  end of a pipelined batch (pre-flush) AND intra-batch after each command's reply
  is appended (#529, so a single pipelined batch of large-reply commands cannot
  accumulate unbounded output and OOM the host before the post-batch check runs).
  Replies go out in portions of 256 KiB, so it takes a very large one to get over
  the default, or many large ones that come from other shards together.
  Exceeding it CLOSES the connection with the oversized buffer dropped unsent. `0`
  disables it. Runtime-settable via `CONFIG SET output-buffer-limit`.
- **RESP3 aggregate nesting depth cap:** bounds recursion/stack on nested
  aggregates so a deeply nested frame cannot blow the parser.
- **Line length cap:** 64 KiB, as in Redis, for a bare inline line and for the
  lines that announce an array or a string.
- **Parser work:** a syntactically valid but pathological frame cannot burn
  unbounded CPU on one core (which, under shared-nothing, would stall that core's
  whole shard). A frame that arrives in many pieces is not parsed again from its
  beginning with each of them, so the work grows with the bytes and not with their
  square. What says nothing (blank lines, `*0`, attributes) is dropped at once.
- **Turns:** a connection that has sent very many commands lets the others on its
  shard go on after 1 ms, before it runs the next one (PROTOCOL.md).

Every rejection increments a `rejected_oversize_frame` (and per-reason) metric
(#152) and emits a catalog protocol error (#18) before disconnecting where the
protocol still permits a reply, or disconnects immediately where it does not.

## Open questions

- Default numeric value for the nesting depth (set against measured client
  behavior so no legitimate client trips it; tuned in #85). The
  query-buffer and output-buffer caps (#528/#529) default to a high 1 GiB ceiling
  so a legitimate large request / reply / deep pipeline is unaffected while a
  pathological accumulation is bounded.

## Acceptance and test hooks

- A cargo-fuzz target (`fuzz/fuzz_targets/decode.rs`, #534/#95) feeds arbitrary
  bytes to the request decoder `ironcache_protocol::decode` and asserts it never
  panics (release is `panic = "abort"`, so a decode panic is a whole-process crash).
  It runs both the production `Limits::default()` caps and a tightened set, so the
  multibulk-count-overflow, bulk-length-overflow, and inline-length rejection
  branches are reachable; dribbled incomplete frames return `Incomplete` without
  panic. It runs BOUNDED per PR (`-max_total_time=60`) in the `fuzz` job of
  rust.yml, Linux, seeded from `fuzz/corpus/decode/`. Deep RESP3 aggregate nesting
  is not on the request-decode path (requests are a flat multibulk of bulk strings);
  the nesting-depth cap in "Open questions" awaits the reply/streamed-type surface.
- A test asserts each limit triggers its protocol-error/disconnect contract and
  bumps the metric, and that no legitimate mainstream-client request trips a
  default limit.
- The query-buffer cap (#528) is verified over a real socket to CLOSE a connection
  that dribbles a never-completing multibulk once its inbound buffer crosses the
  cap, and the output-buffer cap (#529) is verified to cut a single pipelined batch
  of large-reply commands off mid-batch (`crates/ironcache/tests/conn_limits.rs`).
- What a client may send before it has logged in is compared with Redis
  (`tests/differential.rs`), and a client that gets too far ahead of its replies is
  closed (`tests/pipelines.rs`). That a request costs the same in one piece and in
  many is a property of the codec (`tests/proptest_codec.rs`) and part of the fuzz
  target.

## References

- Issues #15, #137, #18, #152, #85, #95.
- Claims: [bulk-string-max-512mb].
