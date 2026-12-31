# Design: Live upgrade (a new process takes over from the running one)

Issues: #391, #638. Decisions: ADR-0002 (shared-nothing), ADR-0014 (durability stance). Related:
SNAPSHOT.md (the frozen tables that are sent), PERSISTENCE.md (the files that the new process writes),
SHUTDOWN.md (the error for writes, and a stop during a live upgrade), UPGRADE.md (`ironcache upgrade`, which
restarts the server). How to use it: [docs/UPGRADE.md](../UPGRADE.md).

## Goal and scope

A restart costs the time that the new process needs to load the data. We measured that on 4 cores, with
values of 1 KB and the files in memory:

| Data | From the end of the old process until the new one has all keys |
|---|---|
| 266 MB | 0.6 s |
| 1,060 MB | 2.4 s |

It grows with the data. In a live upgrade the old process serves its clients until the new one has
everything, however long that takes. A `SIGUSR1` starts it, and a server only does it if its configuration
names a socket for it (`handoff_socket`).

What clients notice:

- For a moment, writes are refused with `-LOADING`: typically some milliseconds, as long as it takes to send
  what has changed at the very end. Reads go on.
- Right after that every connection is closed once. Whoever connects again gets the new process. Nobody is ever
  turned away: the port stays open the whole time.
- A write that got its answer is there afterwards. A write that got an error, or no answer because the connection
  was closed, was not done, if the client had sent nothing else after it. (In a pipeline it is as always when a
  connection breaks: the commands without an answer may have been done.) `MSET`, `DEL` and `UNLINK` with keys on
  several shards are done or refused by each shard for itself, as always.

Not in scope: nodes of a raft cluster (they have replicas for this), and one port for each shard
(`cluster_mode = shard-owners`).

## The steps

There are two processes, the old one and the new one, and they have the same number of shards. Shard `n` of the old
one has a connection to shard `n` of the new one, over the unix socket.

1. **Look first.** The old process checks what can be known beforehand: whether there is enough memory, whether the
   program can be found, and whether the new process could stay when the old one has ended (see "Who has started the
   server"). If the old process is still loading its data, or a save is running, it waits for the end of that. From
   then on no other save begins: the data dir belongs to the new process.
2. **Start.** The old process starts the program with the arguments that it was started with itself. It
   looked for the file when it started, so another version in the same place is found, and a link may lead somewhere
   else by now. The new process reads the configuration again. It gets the listening socket for clients as its
   standard input, but it does not take connections yet. It also gets the lock of the data dir, so that belongs
   to both of them, and to nobody else at any time.
3. **Compare.** The new process refuses if the number of shards or databases, the address, the port, or the way the
   keys are divided among the shards is not the same. The number of shards is always that of the old process,
   also if there is another one in the configuration.
4. **Copy.** Each shard sends its tables, one after the other, from a thread of its own. As long as a table is on
   its way it is frozen, as for a snapshot. From that moment on, the shard has a list of the keys in this table
   that change. The new process puts everything into its store, and then writes it to files.
5. **Rounds.** Each shard sends what is on its list and begins a new one. This is done again as long as it gets
   faster, at most 10 times. So how much changes meanwhile does not matter, only how much changes during the last
   round. If a whole database has changed (`SWAPDB`), or if the list has become too long, a round also sends the
   tables of that database again. The clients have their turn after every 64 KB. If that takes long because there
   are so many of them, the shard sends more after it, for up to a third of the time that they had.
6. **Last round.** No connections are taken from now on; they wait in the queue of the system. Each shard lets what
   has begun come to its end, refuses writes, and sends the rest. The new process writes that to files, too.
7. **Take over.** The new process makes its files the snapshot, answers, and waits for the end of the
   connections. The old process closes those of all clients, then those to the new process, and ends. The new
   one takes the connections that are waiting.

Time matters in step 6 and 7 only.

## Why nothing gets lost

- Every key is in one table, always the same. What happens to it before that table is frozen is in the table, and
  every later change is on the list, whatever the reason was: a command, a key that has expired or was evicted. So
  after step 4 the new process lacks nothing that is not on the list.
- When a database is emptied, the new process hears that, and empties it, too. Only then does it get what has come
  into that database since. After a `SWAPDB` it empties both databases, and gets them once more.
- A round sends for each key on the list what it is *now*, or that it is gone. So the order of the changes does not
  matter, and a key that changes a thousand times is sent once.
- Before the last round each shard waits until nobody has a lock on any of its keys (TRANSACTIONS.md). From then
  on it refuses writes, so nothing can change after what is sent last. A transaction over several shards has all its
  locks before it writes anything, so it is either complete before the last round, or it is refused as a whole.
- Only one of the two processes serves at any time. The new one begins when its connections to the old one have
  ended. Before the old one ends those, it makes sure that none of its clients can begin another command there, and
  it never serves again after that.
- With a data dir, everything is in files before the new process answers in step 7. So a crash of it a moment
  later is like any crash after a save.

## When something goes wrong

Until step 7 the old process has everything, and only it decides whether the upgrade goes on. The new one ends as
soon as it has a problem, or hears that the old one has one.

| What | What happens |
|---|---|
| The new process does not start, crashes, or gives up | The old one notices at once, and goes on as before |
| It hangs | The same, after a while: 30 s for the start, 10 s for the last round, 30 s to take over. The copy can take as long as it needs, but if nothing at all happens for 5 minutes, that is the end of it |
| Not enough memory, the wrong settings, a full disk | The same. The reason is in the log of the old process |
| Somebody stops the server (`SIGTERM`, `SHUTDOWN`) | The old process ends the new one, then saves and stops as usual |
| The old process crashes before step 7 | The new one ends. The files in the data dir are those of the last save |
| The old process crashes in step 7 | The new one has everything, and serves |

To go on as before, the old process ends the new one (`SIGKILL`; if that could be about to serve, it waits until it
is gone), takes writes and connections again, and deletes the files that the new one has written. Its next save is a
full one.

## The files of the new process

It may take long to write everything, so this must not be a part of the time without writes. Each shard writes a
full file after the copy, and a small one with the changes after a round if there are at least 1,000 of them. That
leaves only the rest for the last round. If a whole database was emptied or swapped, the shard writes its full file
again. They are the same kinds of files as those of `snapshot_deltas`, and the manifest that makes them the snapshot
is replaced in step 7 (PERSISTENCE.md). The old snapshot stays until then, so the disk needs room for two.

If this fails in the last moment, that is no reason to give up: the new process has the data, and it saves again at
once.

## Who has started the server

The new process is a child of the old one, and stays when the old one has ended. That is a problem if somebody waits
for the end of the server. The old process looks who that is before it does anything:

- **systemd** ends everything that is left of a unit when its main process has ended. With `NotifyAccess=main` it
  listens to the server, which names the new main process (`MAINPID=`) before it ends. Without that there is no live
  upgrade.
- **A container** ends with its first process. There is no live upgrade if the server is that process, or if a small
  init or a shell is (`tini`, `docker-init`, `sh`, ...).
- **supervisord, runit, s6 and daemontools** start the server again when its process ends, which would be a second
  one. There is no live upgrade.
- **launchd** does that, too, but the server does not recognize it. Do not set `handoff_socket` there.

## Memory

For a moment there are two processes with the same data. So the old one looks how much memory is left: on the machine,
and up to the limit of its container, its systemd unit, or whatever that one is in (`live_upgrade/memory.rs`). What was
only read from files counts as free, because Linux gives that to whoever needs it.

- Beforehand there has to be enough for what the server uses, a quarter more, 32 MB, and what always has to stay:
  32 MB and 1 MB for each shard, or 2 % of the whole if that is more, but at most 1 GB. The server goes on all the time
  and needs that, and nobody can look all the time.
- Until the new process has taken over, the main thread looks every 10 ms. That is enough for what clients and other
  programs do, but data can go to the new process faster than that. So the threads that send it look as well: after an
  eighth of what is left was sent, or before a long value, for which the new process needs memory twice for a moment.
- If less is left than what has to stay, the old process ends the new one and goes on.

The packaged unit hides `/proc/meminfo` from the server (`ProcSubset=pid`). Then it adds up what
`/sys/devices/system/node` says about the parts of the machine. If it finds nothing at all it begins anyway: that is so
on other systems than Linux.

If the memory runs out all the same, for example because another program takes a lot at once, Linux ends the largest
process. That would be the old one, together with everything that is in it. Therefore the new process raises its
`oom_score_adj` to 1000 when it starts, so that Linux ends it before any other one. When it takes over it gets back the
number that it had, and the old one, which nobody needs any more, has 1000 for the rest of its time. systemd stops a
whole unit when Linux has ended one of its processes, unless the unit has `OOMPolicy=continue`, as the packaged one
does. This helps most of the time, but not always: the memory of a process that Linux has ended comes back a few
milliseconds later. If the old process needs some in the meantime, Linux does not wait, and ends it as well.

## Security

Whoever is connected to the socket gets all the data. So its file is only for the user of the server, the old process
only accepts connections from the process that it has started, and only while it waits for that. The new process does
not check who is at the other end. Therefore the folder of the socket has to be one where only the user of the
server can create files.

## Alternatives that were rejected

- **A log of all changes, sent in order.** We had that. It had room for 65,536 writes for each shard, so a live
  upgrade of a busy server always failed, and it encoded every value once more for each write. A list of keys
  needs only the names. If it gets too long after all, the tables are sent again, so there is no need to give up.
- **Hold writes back instead of refusing them.** They would have to go to the new process with their connections,
  or fail after they had waited. Clients know what to do with `-LOADING`.
- **Hand over the connections of clients.** Everything that a connection can be in the middle of would have to move
  with it: a transaction, subscriptions, a blocking command, half of a command, TLS. Clients can connect again.
- **`SO_REUSEPORT`, so that both processes listen.** The system divides new connections among both, and drops those
  that wait for the one that ends.
- **No files before the old process ends.** A crash of the new process would lose everything, also what was in the
  last snapshot of the old one if somebody had saved over it by then.
- **An operator who decides when an answer is missing.** The old process can always tell whether the new one has
  taken over, because it can end it.

## Acceptance criteria

- `crates/ironcache/tests/live_upgrade.rs` runs two real processes. Clients count up while one takes over from the
  other: each gets every number exactly once, with and without a data dir, as a node of a cluster, and several times
  in a row. A new process that does not work changes nothing, a stop during a live upgrade stops the server, and
  systemd hears which process is the main one.
- `live_upgrade/send.rs` compares what both sides have after random commands, and after more changes than any
  log had room for.
- `live_upgrade/old.rs` lets the new process hang, give up, crash, and take all the memory at each step.
