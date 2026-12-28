# ADR-0035: Every save has its own files

Status: Accepted
Issue: #60

## Context

A snapshot is one file per shard and a manifest with their names and checksums.
Every save wrote the same names, `dump-shard-<n>.icss`, one shard after the
other, and the manifest last. Each file was replaced atomically, but not the set:

- When one shard could not write its file, the others had already replaced
  theirs. The old manifest no longer matched them, so the next start skipped
  them: 602 of 5,000 keys were left.
- A crash between the first file and the manifest did the same, for more than
  half the time that a save takes.

The snapshot that a save is there to protect against the loss of was the first
thing that a failing save destroyed.

A snapshot can also be damaged by something else: a failing disk, a copy that
was not finished, a downgrade. A start skipped what it could not read, without a
word, and the next save replaced the rest: a file with one wrong byte, or a
missing one, could not be put back any more.

## Decision

**A save never touches the files of the one before it.** It takes a new id, and
its files have that id in their names: `dump-shard-<n>-<id>.icss`. The manifest
names the files, so replacing the manifest is the one step that changes the
snapshot. After that, every snapshot file that the manifest does not name is
deleted.

- The id is one more than the highest in the directory, in the manifest or in a
  name, so a name is never used twice, also after a crash.
- A failed save deletes its files. Those of a crash are deleted at the start of
  the next save, not when the server starts, since another process may still be
  saving there.
- The files of a delta have the id of their full save in the name.
- One type, `SnapshotDir`, picks the names, writes the manifest and deletes.
- The format is the same, and load takes all names from the manifest. Older
  versions can load the new files, and this one loads theirs.

**A snapshot that cannot be loaded as a whole is set aside.** A start reads all
files before it loads them. If there is a problem, it is logged and shown in INFO
and the metrics, the files get a folder of their own, and the server starts with
the rest. No save replaces such a snapshot before it is safe there.

PERSISTENCE.md has the details.

## Rejected Alternatives

- **A directory per save**, with a link or a manifest that points to it. The
  same guarantee, but older versions do not look into directories, so going back
  to one would start it empty.
- **Two sets of files in turn** (`a` and `b`). A crash leaves a set of which it is
  not clear whether it is needed, and with deltas there can be more than two.
- **Keeping the last few snapshots.** A backup needs another disk anyway
  (deploy/BACKUP.md), and each one takes the space of the whole data.
- **One file for all shards.** The shards would have to take turns writing.
- **Not starting with a damaged snapshot**, as Redis does. For a cache, most of
  the data is better than none. Whoever sees it differently can have it for the
  case that nothing can be loaded (`refuse_empty_start_on_version_mismatch`).
- **Failing `/readyz`.** It would not bring the missing data back, and the rest
  would be gone, too.

## Consequences

- After a failed save or a crash at any point, a start finds the last snapshot
  that was completed, whole.
- The disk needs room for two snapshots during a save. Before, it was one and a
  file per shard that was being written.
- Copying the directory takes more care than before: file names change with each
  save, so a tool that only adds files to a folder keeps the files of all saves.
  deploy/BACKUP.md has a recipe.
- An older version that loads such a snapshot and then saves leaves these files
  behind. They are deleted when a newer one saves again.
- A start reads the snapshot once more than before, on all cores. As every shard
  reads all files anyway, that is a small part of the time, and a faster checksum
  saves more than it takes.
- A snapshot that was set aside takes its space until somebody deletes it.

## Amendment (2026-12-25): what a start reads

The decision stands, but two of its consequences have changed:

- The check now also finds out which shards have keys in which file, and a shard
  loads only the files with keys for it. A server that has as many shards as before
  reads the snapshot twice, not once for each shard and once more.
- An older version cannot load a file with a key that takes 4 GiB or more. The
  length of such a record did not fit its field, which made everything after it
  unreadable for any version. These files now have a longer length and the format
  version 2, so an older version does not try to read them: to it they are damaged.
  All other files are as before.

## Amendment (2026-12-27): one server for each data dir

Two servers with the same `data_dir` replaced each other's snapshots without a
word. Each of them loaded what the other one had saved last, and its own data was
gone.

A server now locks the folder (`flock`) before it reads anything in it, and a
second one does not start. What is locked is the folder itself: a lock file would
have to be left behind, and whoever deletes it lets a second server in. The
system lets go of the lock when the process has ended, also after a crash. The new
process of a live upgrade gets it from the old one. Where a folder cannot be
locked, the server starts all the same and says so, and on a network drive the
lock only holds for one machine.
