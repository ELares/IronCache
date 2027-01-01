# Design: ironcache upgrade with verified rollback

Issue: #83. Decisions: ADR-0020 (clap `upgrade` subcommand + minisign artifact
signing), ADR-0017 (Simple gate: kernel-only at runtime, static-binary size
ceiling, install-time bound). Related: #81 (single static binary), #82 (the
`upgrade` verb surface), #84 (packaging, artifact, and signature distribution),
#391 (live upgrade), #1 (vision EPIC).

## Goal and scope

Replacing a long-lived cache process is the highest-risk routine operation
IronCache has: an in-flight working set is at stake, and a corrupt or
incompatible binary that survives the swap takes the node down until a human
intervenes. `ironcache upgrade` (the clap subcommand, ADR-0020) upgrades the
single static binary (#81) in place with a verified, automatically reversible
swap, so a bad build does not strand a node whose configuration the old one can still
read. The mechanism (1) verifies the new
artifact's detached signature before touching disk, (2) swaps atomically while
keeping the prior binary recoverable in exactly one slot, (3) probes the new
process for liveness, version, and readiness, and (4) rolls back on its own if
the probe fails. It does not write to the state directory itself; only the servers do,
when they save.

In scope: the on-node upgrade mechanism and its rollback contract. Out of scope:
the release pipeline, how artifacts and signatures are produced and published
(#84), and signing-key generation and rotation (the on-node side only consumes
and pins the public key per ADR-0020). Upgrade is operator-initiated only; there
is no background self-updater.

## Design

### Verify before swap (minisign, offline single key, no PKI)

The upgrade refuses to swap an unverified artifact. `ironcache upgrade` fetches the archive for this
machine, the release's list of checksums (`SHA256SUMS`), and the signature of that list. It checks the
signature with the public key that is built into the program that runs the command, and then the
checksum of the archive. Minisign verifies a detached signature over a file with a single small
Ed25519 public key, offline, with no PKI and no transparency log or network
dependency [minisign-offline-ed25519-detached-verify]; the public key ships in
the repo and the docs, so any operator can verify on any box with no
infrastructure (ADR-0020 rejected cosign/sigstore for exactly this reason). A wrong or missing
signature or checksum ends the upgrade with no on-disk change and a nonzero exit. What a release may
consist of (the cargo-deny/license/RUSTSEC policy) is checked when it is made, not on the node
(SUPPLY_CHAIN.md, #144).

Resolved decision (signature scheme and key pinning): minisign detached
signature, verified before the swap, against an in-repo/in-docs public key
verified offline. Key rotation is a release-pipeline concern (#84), out of scope
for the on-node mechanism, which consumes whatever key is pinned at install
time.

### The unit of the server

systemd restarts whatever it is told to. If `--unit` is not the unit of the server at
`--resp-addr`, that stops another server, whose writes nobody has held up, or starts one
that somebody has stopped. So the command looks at this before it touches anything: the
`process_id` in the server's `INFO` has to be the main process of the unit, or in its
control group (a unit can start the server from a script). Otherwise the upgrade ends
there. The probe after the restart sees it as well, but then it has happened.

### Atomic swap with one retained slot

The new binary is written to a temporary file in the binary's own directory (the
same filesystem, so `rename(2)` is atomic), verified there, and later swapped onto
the live `ironcache` path. The copy is made before the node is held up. That makes
the pause shorter, and a full disk or missing rights come to light while nothing
has happened yet. What was verified is what is installed, whatever becomes of the
file that it came from, and nobody can run the copy before it is verified. We borrow the self-update atomic-rename pattern from #81:
the new file is placed next to the current executable and an atomic rename swap
is performed, which on Unix you can do even though you cannot write into a
running executable [self-replace-atomic-rename]. The self-update crate ecosystem
replaces the running binary via this same atomic rename but ships no built-in
rollback [self-update-crate-version-backends]; the rollback contract below is the
part IronCache adds on top.

The swap uses a NEVER-ABSENT single-rename idiom so the `ironcache` path is never
momentarily missing (a crash / power-loss in an absent window would leave systemd
with no `ExecStart` binary and no auto-recovery). The earlier two-rename sequence
(`rename(ironcache -> ironcache.old)` then `rename(ironcache.new -> ironcache)`)
had exactly that absent window between the two renames and is rejected. Instead:
(1) stage the new bytes to `ironcache.new` on the same filesystem, verified and
fsync'd; (2) while `ironcache` STILL exists, create the `ironcache.old` rollback
slot by hard-linking the current `ironcache` inode into it (falling back to a
durable byte copy when hard-linking is unavailable, e.g. `EXDEV`/`EMLINK`); (3)
ONE atomic `rename(ironcache.new -> ironcache)`, which replaces the destination
atomically, so `ironcache` transitions directly from the old inode to the new one
with no absent window, and the old inode survives because `ironcache.old` still
names it. An interruption therefore always leaves `ironcache` pointing at either
the old inode or the new one, never absent and never torn. A symlink `ironcache`
is refused (it would be clobbered into a real file and `.old` would dangle); the
operator points the swap at the real binary.

Only one upgrade of a binary can be at work at a time. It locks `ironcache.lock`
from its first step to its last one, and removes it then. Two at once would take
each other's files for their own: one could install what the other has not
verified yet, and `ironcache.old` would become the new version. The lock is on a
file of its own and not on the folder, because a server locks its `data_dir`, and
that may be the same folder.

Exactly one prior binary is retained, as `ironcache.old`, alongside the live
binary, not in the state directory. One slot is the Simple choice (ADR-0017),
bounds disk to a single extra copy, and keeps rollback independent of
state-directory health. A versioned archive of old binaries is explicitly
rejected; one recoverable predecessor is the whole contract. Rollback restores
`ironcache.old` onto `ironcache` while PRESERVING the `.old` slot (by way of a third name,
`ironcache.restore`, and an atomic rename), so `.old` always still holds the
last-known-good binary and a subsequent failed upgrade can still roll back. The third name
is a copy, so that whoever writes to the binary later does not change both. If there is no
room for one, because the new version has filled the disk with its log, it is a hard link.

If the new binary is the one that is installed already, byte by byte, `.old` stays as it
is. This happens when a second unit runs the same binary, or when an upgrade is run again
after one that ended before anybody knew whether the new version runs. Its predecessor
would be the new version itself then, and there would be no way back.

### Post-swap stabilization probe

After the swap, the new process must clear a health bar, or `ironcache.old` comes
back. The probe is the sole arbiter of "good"; assuming success is
rejected. The new process must, within a bounded `--health-timeout`:

1. Be another process than the one before, and stay up past a stabilization
   window (it must not crash-loop immediately after exec).
2. Say in `INFO` that it is exactly the requested version. The `--version` of the
   file proves nothing: the unit may run another file, and then the old version
   comes back up.
3. Say that it is ready (`/readyz`), which it only does when it has loaded its data.

The two answers come from two ports, and both addresses are typed in by the operator. So every
answer of the metrics endpoint says which process it comes from (`X-IronCache-Process-Id`), and
that has to be the `process_id` in `INFO`. If the old server says it, too, a wrong
`--readyz-addr` is found before anything has changed.

Accepting connections on an empty cache is not a successful upgrade, and `/readyz` does not
tell: a server that finds nothing in its `data_dir` is ready at once. After a start, `INFO`
has the time of the snapshot that was loaded (`rdb_last_save_time`). It has to be the one
that the old server has confirmed, or a later one, and the server must not say that a part is
missing (`snapshot_load_status`). The first look at the ready server counts, because later
it may have saved an empty cache.

Resolved decision (missing data): this is an error, but not one that brings back
`ironcache.old`. The unit gives both versions the same folder, so the old one would not find
more. And a server that is stopped saves first, which can put the little that it has in the
place of the snapshot. So the command leaves everything as it is, and says what is wrong.

Resolved decision (version match): exact equality to the requested target,
not a compat range. An exact match keeps the probe unambiguous: the operator
asked for version X, and the running process must report exactly X or the
upgrade is treated as failed. A compat-range allowance would let a silently
wrong build pass the probe.

Resolved decision (stabilization window and `--health-timeout` defaults): a 5s
stabilization window inside a 30s total `--health-timeout` by default, both
overridable on the command line. The stabilization window guards against an
immediate crash-loop; the outer timeout bounds how long the operator waits
before auto-rollback fires.

Resolved decision (loading): the time in which the server loads its data does not
count against `--health-timeout`. It depends on the data and not on the version,
and taking a good version back makes the node load everything once more. A server
that hangs has to come to an end, too, so this is limited to ten times the
`--save-timeout`: whoever has raised that for a large data set need not think of
a second number. Loading took 0.7 to 4 times as long as saving where it was
measured. The time counts after all if the process ends while it is loading, so
that a version that crashes on the data gets no more time than any other.

### Auto-rollback on any miss

Any missed probe condition (process down, version mismatch, readiness not
reached within `--health-timeout`) triggers automatic rollback with no operator
action: restore `ironcache.old` onto `ironcache` (the same atomic rename, in
reverse), restart the service, and probe the restored binary as well. If the server that runs has
nothing to do with the new binary, because it was not restarted or comes from
another file, it is left alone. Auto-rollback keeps the
node serving rather than leaving a dead binary and paging a human, so a failed
upgrade never strands the node. After a success, `.old` is the version from before, for
whoever wants to go back by hand. After a rollback the failed new artifact is
discarded (not retained as `.old`); the `.old` slot always holds the
last-known-good binary.

### Interrupted

A signal (Ctrl-C, `kill`, or the end of the terminal) must not leave the node with
its writes held up and its save policy switched off. Until the swap it calls the
upgrade off, and the server gets both back at once, even in the middle of a long
SAVE. From the swap on, nobody but this command looks after the new binary, so it
goes on until one of them runs as it should. A second Ctrl-C ends it at once.
`systemctl` runs in a process group of its own, because Ctrl-C at a terminal goes
to the whole group.

### The data

The server writes its data before it is stopped, and the new one loads it. Before that `SAVE`, the
command holds up the writes of all clients (`CLIENT PAUSE ... WRITE`), so the snapshot has everything that
anybody has got an `OK` for. If the save fails, nothing has been swapped yet, and the server goes on as it was. When
it is stopped after that, it finds that nothing has changed, and does not write the same once more (SHUTDOWN.md).

A rollback does not touch the `data_dir`. The old version loads what is there: the snapshot from before the
restart, or one that the new version has written since.

This takes as long as saving and loading take. A live upgrade (LIVE_UPGRADE.md) has no such gap, but the
command does not use it yet. So it leaves a server alone that is prepared for one (`live_upgrade_enabled` in
`INFO`), unless the operator says that a restart is all right (`--restart`).

## Open questions

- Whether the command should use the live upgrade where that is possible (#391).

## Acceptance and test hooks

- `ironcache upgrade` verifies the detached minisign signature against the
  pinned public key and refuses (nonzero exit, no on-disk change) on a mismatch or
  a missing signature [minisign-offline-ed25519-detached-verify].
- The swap is atomic AND never-absent: an upgrade interrupted at any point leaves
  the `ironcache` path pointing at a runnable binary (the old inode before the
  single final rename, the new one after it), never absent and never torn
  [self-replace-atomic-rename].
- Exactly one `ironcache.old` is retained alongside the binary across an
  upgrade; an upgrade to another version replaces it (no versioned archive accumulates).
- A `--unit` that the server does not belong to ends the upgrade before anything has
  changed, for any server.
- A new server that has loaded another snapshot than the one that was confirmed before, or
  only a part of it, is never reported as a success.
- A failed health probe (process down, not exactly the target version, or
  readiness not reached within `--health-timeout`) auto-restores the prior
  binary with no operator action, and the node keeps serving.
- No code path updates a live server implicitly; upgrade is operator-initiated
  via the `upgrade` verb (#82, ADR-0020).
- Everything that was confirmed before the restart is there after it, if `maxmemory` has room for it. (Releases
  up to 2026.0921.1 counted less than the data takes, so with them that has to be looked at first: `docs/UPGRADE.md`.)

## References

- ADR-0020 (CLI dispatch + minisign signing), ADR-0017 (Simple gate);
  issues #83, #81, #82, #84, #391, #1; specs CLI_BINARY.md, SUPPLY_CHAIN.md, LIVE_UPGRADE.md;
  packaging/distribution and signature publication are #84.
- Claims: [minisign-offline-ed25519-detached-verify],
  [self-replace-atomic-rename], [self-update-crate-version-backends].
