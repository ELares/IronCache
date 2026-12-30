# Design: Graceful shutdown contract (SHUTDOWN, SIGTERM/SIGINT, drain, save-on-exit, orchestrator grace)

Issue: #139. Decisions: ADR-0014 (ephemeral default, opt-in snapshot/warm-restart),
ADR-0009 (behavioral equivalence for the Redis-compatible knobs), ADR-0002
(shared-nothing, a connection lives its whole life on one core). Related: #62
(mmap warm-restart, which owns the SIGUSR1 trigger and explicitly rejects a RESP
admin trigger), #58/PERSISTENCE.md (durability tiers and the forkless snapshot),
#140/CONNECTION_LIFECYCLE.md (connection teardown and per-core reclamation),
#137/ADMISSION.md (the OOM-write rejection surface reused for write refusal),
#86/OBSERVABILITY.md (shutdown phase/metric surface), #83 (binary self-upgrade,
the other planned-restart path). Part of the vision EPIC #1.

## Goal and scope

A single static binary that is redeployed often (ECS task replacement, a
Kubernetes rollout, a `systemctl restart`, an `ironcache upgrade` #83) is told to
stop far more often than it crashes, so the planned-stop path is the one operators
actually exercise. This spec owns that path: the `SHUTDOWN [NOSAVE|SAVE] [NOW]` command,
SIGTERM and SIGINT as graceful-stop signals, the replica that gets the place of a primary
before it stops, in-flight command completion plus
connection drain plus write refusal during drain, an optional save on exit, and the exit-code
plus grace-timeout contract an orchestrator needs to stop the process cleanly instead of
SIGKILLing it. It does not re-decide the durability stance (ADR-0014 owns that). Out of
scope: crash recovery (#58), the idle
/dead-peer reaping of connections that are not being deliberately drained (#140),
and the binary swap choreography of self-upgrade (#83).

## Design

### The SHUTDOWN command and its save default

- `SHUTDOWN` with no argument performs a blocking save if and only if at least one
  save point is configured, and otherwise exits without saving
  [redis-shutdown-save-nosave-default]; `SHUTDOWN SAVE` forces a save even when no
  save point is configured and `SHUTDOWN NOSAVE` suppresses the save even when one
  is [redis-shutdown-save-nosave-default]. IronCache keeps this Redis-compatible
  surface (ADR-0009) but binds "a save point is configured" to its own durability
  model: a `data_dir` counts as one, also without a periodic save. Whoever gives the
  server a place for its data wants to find it there after a planned stop. Because
  IronCache is ephemeral by default (ADR-0014), the unconfigured binary has no save
  point, so a bare `SHUTDOWN` on a default deployment exits without writing anything,
  which is the correct cache behavior and matches the Redis
  default-when-no-save-point branch exactly.
- With `NOW`, a primary does not try to give its place to a replica first (below). The words can come in
  any order, as in Redis. `SAVE` together with `NOSAVE` is a syntax error. Redis also has `FORCE` and `ABORT`,
  which do not exist here (#150).

### SIGTERM and SIGINT as graceful stop

- SIGTERM and SIGINT both initiate a graceful shutdown rather than terminating the
  process from inside the signal handler. The handler only records the request and
  the received signal; the running event loop observes that on its next turn and
  drives the stop sequence, which is how Redis turns a stop signal into a
  controlled `prepareForShutdown` plus `exit(0)` rather than an abrupt exit
  [redis-sigterm-sigint-graceful-shutdown]. A SIGINT during a stop that is already
  under way ends the process at once, so whoever sits at the terminal can always insist
  with one more Ctrl-C. Another SIGTERM changes nothing. It comes from somebody who does
  not know of the first one, or from a wrapper that passes it on, and must not cost the
  data. Redis makes the same difference.
- The save decision a signal-triggered stop uses is the same default as a bare
  `SHUTDOWN`: save iff a save point is configured
  [redis-shutdown-save-nosave-default]. There is one stop sequence; the command
  modifiers and the signals are just two doors into it. They differ in one point: if
  the save fails, `SHUTDOWN` answers with an error and the server stays up, whereas
  after a signal the process always ends.

### A primary with replicas

- A primary with replicas gives its place to one of them before anything else happens (ADR-0043; REPLICATION.md,
  "When a primary is stopped"). It tries that for `shutdown_failover_timeout_secs`, 10 seconds by default, and mostly
  it takes some milliseconds. Until then it serves its clients, `/readyz` says that it is ready, and no phase
  of the stop has begun. After that it stops as a replica. Only if no replica gets near within a second, because a large
  value changes all the time, whoever writes has to wait until one has everything.
- From the moment when it is told to stop, a node confirms nothing any more that it copies as a replica, and does not take
  the place of its primary by itself (REPLICATION.md, "When a replica is stopped").
- `SHUTDOWN NOW`, `shutdown_failover_timeout_secs = 0`, or a SIGINT while it tries leave this out.
- If no replica gets the place in time, the node stops as a primary, with a WARN in the log. That does not change the exit
  code: whatever it has confirmed is in its last snapshot, if there is a `data_dir`.
- If a `SHUTDOWN` can't save after that, the server stays up as a replica, and copies the new primary.

### In-flight completion, connection drain, and write refusal

The stop sequence runs in ordered phases, each on the owning core (ADR-0002) so
there is no cross-core stop barrier:

1. **Stop admitting.** The accept path stops taking new connections (it reuses the
   admission accounting in ADMISSION.md #137, just biased to zero), so the
   in-flight set can only shrink.
2. **Refuse writes.** With a `data_dir`, newly arriving write commands are rejected
   with `-LOADING`, the error that a live upgrade uses as well, because clients know that
   they have to try again after it. If this node has given its place to a replica by then,
   they hear `-MOVED` instead, and go there at once. So every write that a client got an
   `OK` for is in the snapshot. After a signal this starts at once; for `SHUTDOWN` it starts
   right before the snapshot and ends if the save fails. Reads continue. Without a
   `data_dir` there is nothing to protect, and writes go on until the end.
3. **Complete in flight.** Commands already accepted and executing are allowed to
   finish; the server does not abandon a half-run multi-key command. The save waits for
   them, and for the transactions across shards that have begun (TRANSACTIONS.md), also
   those that still have to wait for their turn. So the snapshot has all of a
   transaction or nothing.
4. **Drain connections.** Idle and finished connections are closed and their
   per-core resources reclaimed exactly as CONNECTION_LIFECYCLE.md (#140) reclaims
   a reaped connection (read/write buffers, pub/sub and blocking-key registrations,
   the maxclients accounting cell), so drain reuses the existing teardown rather
   than a second code path. Blocked clients (BLPOP/BRPOP/WAIT) are told right away
   (BLOCKING_COMMANDS.md). Their wait is over and their connections are closed.
5. **Persist if asked, then exit** (next two sections).

With a `data_dir` the save (5) does not wait for the connections (4), and the process
ends as soon as the save is done: an idle connection must not eat up the time that the
save may need.

A live upgrade (LIVE_UPGRADE.md) that is under way does not keep anybody from stopping the server. The process
that serves ends the new one first, and then does all this.

The save needs all shards, so none of them leaves before it is over. Shard 0 makes it
and tells the others. They cannot tell by themselves that they are no longer needed:
shard 0 may still be busy with a slow command when they have nothing left to do.

### The save on exit

- Save-on-exit is not a new persistence mechanism. When the resolved save decision is "save", the stop
  sequence writes the same snapshot as a `SAVE` (PERSISTENCE.md), without a `fork()`, and waits until
  the files are on the disk before it reports success.
- If nothing has changed since the last save, that one is just as good, and there is no other. So whoever saves
  right before the stop, as `ironcache upgrade` does, does not wait for the same files twice. This is decided when all
  writes are over, and three things have to be the same as after that save:
  - the number of changes: every shard counts its own (REPLICATION.md), and a save notes how many there were when it froze
    the tables. A key that goes because its time is up does not count, since no start loads it;
  - what the snapshot says how far the node is (PERSISTENCE.md, "Every save has its own files");
  - the files: the content of the manifest, and the inode, the length and the time of each file that it names. So a stop
    saves again if somebody has deleted or replaced one.

  Only a save of this process counts, not the snapshot with which it has started.
- If that fails, the stop reports it with a non-zero exit code (below) rather than exiting 0 over an
  unwritten snapshot, so an orchestrator does not record a clean stop that lost data.

### Exit-code and grace-timeout contract for orchestrators

- The process exits `0` only if the resolved save, if any, is durable. A save that
  failed, ran out of time or was cut off by a SIGINT exits with `1` and an
  error in the log, so a supervisor can distinguish a clean stop from one that lost
  data.
- A stop during the boot, before every shard has loaded its part of the snapshot, has
  nothing to save: it exits `0` at once. No client has got in by then (PERSISTENCE.md, "How a
  start goes").
- The save, together with the wait for a save that is already running, is bounded by
  `shutdown_save_timeout_secs`, 45 seconds by default. Before that, a primary has
  `shutdown_failover_timeout_secs`, 10 seconds, to give its place away. Together that fits inside the
  supervisors IronCache is deployed under:
  - **Kubernetes** sends SIGTERM, runs the optional preStop hook first, waits
    `terminationGracePeriodSeconds` (default 30 seconds), then SIGKILLs the
    container if it has not exited [k8s-termination-grace-period-default-30s-sigterm-sigkill].
    The Helm chart and the manifests here set it to 75 seconds and use 10 of them for
    the preStop hook, which leaves 65. Whoever needs longer for a large dataset has to
    raise both values.
  - **systemd** sends the stop signal (SIGTERM by default) and, if the unit has
    not stopped within `TimeoutStopSec` (default 90 seconds, from
    `DefaultTimeoutStopSec`), escalates to SIGKILL
    [systemd-timeoutstopsec-default-90s-sigterm-sigkill]. Some distributions ship a
    shorter default, so the unit file sets the 90 seconds itself.
  - **Docker** waits only 10 seconds by default. The compose files set
    `stop_grace_period` to 60 seconds, and to 75 for the cluster.
- So the process always ends on its own terms, with an exit code that says whether the
  data is saved, before the supervisor's SIGKILL fires.

### Shutdown observability

- The log says what happens (that a replica gets the place, that the server saves, and how it has ended), and
  `/readyz` says `draining` from the signal on. There is no metric for the phases.

## Open questions

- `SHUTDOWN FORCE` and `SHUTDOWN ABORT` (#150).

## Acceptance and test hooks

- On a default (ephemeral, no save point) deployment, a bare `SHUTDOWN` exits
  without writing any artifact, and `SHUTDOWN SAVE` is an error; with a `data_dir`
  both write a snapshot, with or without a save interval, unless the last one has
  everything already, and `SHUTDOWN NOSAVE` never does [redis-shutdown-save-nosave-default].
- SIGTERM and SIGINT each drive the full graceful sequence (not an in-handler
  exit), and resolve the same save default as a bare `SHUTDOWN`. During a stop, another
  SIGTERM changes nothing, and a SIGINT ends the process at once
  [redis-sigterm-sigint-graceful-shutdown].
- During drain: new connections are refused, new writes get the defined refusal
  error while reads still succeed, every write that was acknowledged is there after
  the restart, in-flight commands complete, and a client that is blocked in a BLPOP
  is disconnected at once rather than parked past the grace window.
- Exit code is 0 iff any save is durable; a save that fails, hits
  `shutdown_save_timeout_secs` or is cut off by a SIGINT exits non-zero.
- The default of that limit is below what the shipped Pod spec (with preStop), the
  compose files and the unit file grant.
- If a primary with replicas is stopped while clients write to it, by a signal or by `SHUTDOWN`, one of the replicas has all
  slots and everything that was confirmed before the old primary has ended. A replica that stands still does not get
  them. If all nodes are stopped at the same time, no primary waits, and nothing is lost either. `SHUTDOWN NOW` leaves the
  slots where they are.

## References

- ADR-0014, ADR-0009, ADR-0002, ADR-0026; issues #139, #62, #58, #140, #137, #86,
  #83, #147, #150, #18, #97, #8, #1; specs PERSISTENCE.md, CONNECTION_LIFECYCLE.md,
  ADMISSION.md, OBSERVABILITY.md, JEPSEN_PLAN.md, ERRORS.md.
- Claims: [redis-shutdown-save-nosave-default],
  [redis-sigterm-sigint-graceful-shutdown],
  [k8s-termination-grace-period-default-30s-sigterm-sigkill],
  [systemd-timeoutstopsec-default-90s-sigterm-sigkill].
