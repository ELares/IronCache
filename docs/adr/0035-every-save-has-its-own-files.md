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
