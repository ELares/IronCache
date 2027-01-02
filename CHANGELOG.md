# Changelog

All notable changes to IronCache are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project adopts
[Semantic Versioning](https://semver.org/spec/v2.0.0.html) as of the `0.1.0` tag
(currently in the `0.x` prerelease series, so a minor bump may still carry
breaking changes until `1.0.0`).

## [Unreleased]

Nearly every part of the server has been gone through for this version. Before you upgrade, read
these three:

- The [pre-flight checks](docs/UPGRADE.md#pre-flight-checks-run-before-every-upgrade). This version
  does not start with some configurations that the ones before it took without a word.
- [All nodes at once](docs/UPGRADE.md#from-an-older-release-all-nodes-at-once), for raft clusters.
  One with replicas or with a `cluster_secret` has to be stopped as a whole, this one time.
- "Changed" below, which may concern the programs that use the server.

### Security

- The nodes of a cluster with a `cluster_secret` sent the secret itself to whoever connected to the
  cluster bus or the replication port. Now both ends prove that they know it, and it never leaves a
  node. **A cluster that had a secret with an older version needs a new one.**
- A raft node refuses messages that contradict themselves. Without a `cluster_secret`, a single
  forged one could end a node, and again at each start.
- `RESET` left a restricted user with full rights. The password that `ACL SETUSER` or the `aclfile`
  gives to the `default` user did not count for new connections.
- Rights are checked where they were not: for the keys of blocking pops, `WATCH`, `MEMORY USAGE` and
  `SORT ... STORE`, for the patterns of `PSUBSCRIBE`, and for the channels of `SSUBSCRIBE` and
  `SPUBLISH`. A user who loses a right loses it at once, also while waiting in a `BLPOP` or
  listening to a channel. A new user with the name of a deleted one does not inherit the connections
  of that one.
- Commands and subcommands are in the ACL categories of Redis 7.4. With `-@dangerous`, for example,
  a user could use `LATENCY`. docs/UPGRADE.md says for whom that changes something.
- A setting that stands below the nodes of `cluster_topology` in the configuration file, for example
  at its end, had no effect, also if it was the password: TOML makes it a part of the last node. Now
  the server does not start with such a file, and says which setting it is.
- Passwords no longer show up in `HOTKEYS` and `SLOWLOG`, or in the log if there is a mistake in the
  configuration file. `ACL GENPASS` takes its random numbers from the operating system.
- Somebody who has to log in first can send no more than 10 words of 16 KiB per command, and a web
  request (`POST`, `Host:`) closes the connection, both as in Redis.

### Fixed: stopping, saving and starting

- **A graceful stop (SIGTERM, SIGINT, `SHUTDOWN`) no longer loses data.** All shards stay until the
  final save is done, and no write is taken once it has begun. If the save fails or takes too long,
  the log says `STOPPED WITHOUT SAVING`, and the exit code is 1.
- A second SIGTERM ended the server at once, without its save: two people had stopped it, or a
  wrapper had passed on a signal. Now only SIGINT (Ctrl-C) ends a server that is stopping already,
  as in Redis.
- **A failed save no longer damages the snapshot before it**, and neither does a crash during one.
  Every save writes files of its own, and the snapshot changes in one step. A data dir needs room
  for two of them.
- **A damaged snapshot is no longer loaded in part without a word**, and then replaced by the next
  save. It is kept in `snapshot-set-aside-<id>`, and the log, `INFO`, `/metrics` and an alert say
  so. The same goes for a snapshot of a newer version.
- Two servers with the same `data_dir` replaced each other's snapshots, and two on the same port
  each got a part of the clients. The second one does not start now.
- A stop right after a save wrote everything once more. Now it only does that if something has
  changed since. So `ironcache upgrade`, which saves before it stops the server, takes less time.
- `SAVE` and `BGSAVE` said `OK` without a `data_dir`, and while another save was going on, although
  nothing was saved. Both are errors now.
- Saves and starts need no copy of the data in memory any more. Loading a large hash, set or sorted
  set took quadratic time: about a second for 20,000 members, and a good part of an hour for a
  million.
- `FLUSHALL` during a save copied every table before it emptied it, and a command that only read a
  large collection copied the table with its key, which took 10 to 26 ms for a million members.
- Writes that came during a save did not count for the save policy after it. A failed `BGSAVE` was
  not in the log.
- With `snapshot_deltas`, the list of changed keys could grow without end, and `FLUSHALL` noted
  every single key.
- A log that could not be written (a closed terminal, a pipe without a reader, a full disk) ended
  the server without its final save, and so did `SIGHUP` without TLS.
- With fewer open files allowed than all shards need, the server started some of its shards and said
  that it was ready. Now it does not start.
- Under the systemd unit that we ship, a server with `persist_cpu` was ended by systemd at its first
  save. A copy of the unit needs `SystemCallErrorNumber=EPERM` and
  `SystemCallFilter=sched_setaffinity`, too.
- On a Mac, jemalloc stopped half way through its own start, and all threads shared one lock. Linux
  was never affected.
- A server that can't write to its `data_dir` says so when it starts, not only at the first save.
- While a server was loading its data, clients got in already. Some commands had to wait for a shard
  that was not ready, and what others wrote could be lost if the server was stopped then. Now
  whoever connects waits until all data is there. The log says how many keys a server loads, or that
  it starts empty.

### Fixed: upgrading

- `ironcache upgrade` let the old server write over the snapshot that it had just confirmed, so that
  some or all keys could be gone although the upgrade reported success.
- It reported success although the old version went on, if `--target` or `--unit` was that of
  another server. Now it asks systemd first, so that the other server is not restarted. It took a
  good version back if that needed more than 30 seconds to load its data, if the old server had only
  just been started, or if `--readyz-addr` was wrong. If another server answered there, it believed
  that one. If the restart failed, the new program stayed in its place.
- It reported success although the new server had found nothing in its `data_dir`, or an older
  snapshot. Now this is an error, which leaves everything as it is. The command also says how many
  keys there are, and warns if an old server takes more memory than its `maxmemory`.
- `ironcache.old` is the last program that was different, also if the same version is installed
  twice. Before, the way back was gone then. To go back also works when the disk is full.
- With `--binary` it could not use the files of a release, and with `--to` it did not work where
  nothing may be run from `/tmp`. Now it copies the new program next to the old one, checks it
  there, and only then holds up the writes of the server.
- Ctrl-C or a lost connection left the server with its writes held up and without its save policy.
  Now it gets both back at once. A second upgrade of the same program is refused as long as one is
  at work.
- It could not talk to a server with TLS, or whose `default` user is off (new: `--user`, `--tls-ca`,
  `--tls-name`).
- The live upgrade (`handoff_socket`, SIGUSR1) always gave up with the default settings, refused
  writes for the whole copy, and under systemd the new process was stopped together with the old
  one. Now writes wait for less than a second in the usual case. docs/UPGRADE.md says what it needs.
- With `systemctl kill -s USR1` a live upgrade often did not work: systemd sends the signal to the
  new process as well, and that was ended by it.
- If there was not enough memory for the two processes of a live upgrade, Linux ended the old one, with
  everything that was in it. Now the old one looks how much is left all the time, also of the limit of
  its container or systemd unit, and ends the new one if it gets too little. If Linux is faster, the new
  one goes first. A copy of the unit needs `OOMPolicy=continue`, or systemd stops the server then.
- `ironcache upgrade --cluster` could lose confirmed writes when a replica took over, and could not
  do clusters with several primaries. It is written anew, prints every step, and can be stopped and
  run again.

### Fixed: replicas

- **A replica has all keys of its primary.** With more than one shard it only had those of one of
  them. After 65,536 changes in a shard it copied everything from scratch, again and again, and got
  nothing new in between.
- `WAIT`, `INFO`, `min-replicas-to-write` and failovers go by what a replica has confirmed, not by
  what its primary has sent. `WAIT` does not confirm a write that a failover has lost.
- `CLUSTER REPLICATE` could erase the data of a node that had slots of its own. A replica belongs to
  a whole node now, as in Redis, a node can have any number of them (a slot could have only one),
  and they stay with it when slots move.
- **`CLUSTER FAILOVER` loses nothing any more.** The primary itself holds its clients up for some
  milliseconds, until the replica has everything, and gives it its place. The same happens when a
  primary is stopped, so that nobody has to wait for a failover then.
- A primary that hangs, or whose machine is gone, is replaced, too. The replica with the newest copy
  takes over, not just any of them. One whose connection to its primary had been broken for more
  than a minute before does not do it on its own. If a replica does not take over, its log says why.
- A primary that is cut off from the others stops taking writes before a replica can take its place.
  Before, it went on confirming writes that were lost later. Commands that were waiting on it at
  that moment, and the rest of long replies, are no longer carried out or sent either.
- A primary that was started again right after a crash went on with its last snapshot, and its
  replicas threw their newer copies away. Now it asks them first, and one that has more takes its
  place, also if it has got another address meanwhile.
- After a failover, the old primary and all other replicas copied everything again from the new one,
  and so did a replica after each restart, also if only its primary was restarted. Now they go on
  with what they have, and only get what is different. A node that has crashed may still have to
  copy everything.
- A replica did not remove keys that had expired on its primary, so its memory grew without end. One
  that had stood still for a while could show old data for new.
- A replica that is about to stop no longer confirms writes that are not in its last snapshot.

### Fixed: clusters

- **Moving a slot loses no write any more**, and brings no deleted keys back. The old node makes the
  switch itself once the new one has everything, and removes its keys afterwards. All shards take
  part.
- A node only used a part of its shards and of its memory: with three nodes and eight shards each,
  three or four of the eight.
- One node that hangs kept the others from deciding anything, and a new cluster could stay without
  most of its slots, or without a lasting leader.
- A node that had just been started took writes for every key until it had heard from the others,
  and those were lost. It answers `-CLUSTERDOWN` until it knows what the cluster has decided, and
  `/readyz` says so.
- Who belongs to a raft cluster is in its log, and no longer in the configuration of each node.
  Before, a changed `cluster_topology`, or more `replicas` in the Helm chart, could begin a second
  cluster (ADR-0040).
- If the configurations of the first nodes gave them different slots, those of whoever led the new
  cluster first counted, and nobody heard of it. Now they do not begin before all configurations say
  the same, and their logs say which node has another one.
- A node that has lost its log, or a part of it, asks the others how much they know before it votes.
  It could help to elect a leader that lacked something that had been decided, and it did not always
  get its log back (ADR-0041).
- Two nodes that came back after a restart with the address of each other both served the slots of
  both, and so did a new node with the address of a lost one. What was written there was lost. A node
  is only known by its id now, also when a replica looks for its primary.
- A node that came back with another address was lost for clients: they were sent to the old one for
  ever, and `CLUSTER MEET` with the new one said `OK` and changed nothing. Now the others notice by
  themselves within some seconds that it has moved, and the command works, too.
- A node that came back with another port had forgotten the cluster, because the name of the file with
  the cluster's log contains the port. If all nodes got other ports, they began a new cluster, and the
  slots were where the configuration had them in the beginning. Now a node finds its log again, and it
  does not start with that of another node.
- Nothing kept two servers from running with the id of one node, for example if the old machine of a
  node that had moved was switched on again. The others took both for one, so the cluster could lose
  what it had decided. Now a node does not start if another server with its id runs, and `CLUSTER MEET`
  does not let in a copy. If the two do not see each other, the other nodes notice, and say so in their
  logs.
- A replica that was told to leave the cluster (`CLUSTER FORGET`) never heard of that itself. It went on
  copying its old primary, also after it was let in again, when all others took it for a new node
  without slots. Now that ends on all nodes at once, and a node that comes back begins like a new one.
- **A full disk does not end a node any more.** One of the next elections or changes of the cluster
  ended it, and what it had not saved was lost. Now each node keeps 1 MB free for the cluster's log. If
  that is used up as well, the node waits for room, and the others treat it like one that is down.
- A node that had missed much did not catch up over a slow link, and until then the whole cluster
  could hardly change anything. Now it catches up while the cluster goes on.
- A damaged log of the cluster stops the start. It was taken for a shorter one. A slot that does not
  exist in the `cluster_topology` crashed every node at each start.
- Every node took `SSUBSCRIBE` and `SPUBLISH` for every sharded channel, so clients at different nodes
  did not hear each other. Now a channel is at the node with its slot, and the others answer with
  `-MOVED`, as in Redis. Whoever listens gets a `sunsubscribe` when the slot goes to another node.
- A `PUBLISH` only reached clients of the same node. In a raft cluster it reaches those of all nodes now,
  as in Redis.
- `CLUSTER ADDSLOTS` took slots away from other nodes without a word, `CLUSTER SETSLOT` said `OK` to
  the id of a node that nobody knows, `CLUSTER MEET` made up an id for a node that did not answer,
  and `CLUSTER FORGET` could take away so many votes that the whole cluster stopped. All four are
  errors now.
- `CLUSTER FLUSHSLOTS` could take a slot from the node that had just got it. A node only gives up what
  is still its own.
- The reply to a cluster command says what has come of it. It could be an error although the change
  was made, or `OK` before the asked node knew about it.
- `CLUSTER SHARDS` left out nodes without slots. As in Redis, they are there with an empty list now.
- `CLUSTER NODES` called every node `connected`, and `CLUSTER SHARDS` called it `online`, also if it was
  down. In a raft cluster, all nodes show after three seconds that it has failed, as in Redis.
  `CLUSTER INFO` counts its slots as failed, and `CLUSTER SLOTS` leaves out replicas that are down.
- `CLUSTER BUMPEPOCH` in a raft cluster made one node count a change that the others did not know. If
  that node was about to give a new cluster its slots, it never did. Now it replies `+STILL <epoch>`
  and changes nothing.
- Nodes that listen on all addresses told clients and other nodes `0.0.0.0` as their own one. If the
  others still know a node at that address after an upgrade, it tells them where it is. A node behind
  a name with several addresses was only tried at the first one. A node that joined later could not
  be reached after a change of the leader.
- A server with `cluster_mode = "raft"` but without a `cluster_topology` ran without Raft and did not
  say so. Now it does not start. There is a warning if `cluster_enabled` is missing, if there is no
  `data_dir` for the cluster's log, and if the cluster only has two nodes, because then no replica
  can take over from a primary that is down.
- A cluster with `cluster_tls` that was set up as docs/TLS.md said never came together. The guide is
  right now, and a node whose certificate no other one would accept does not start and says why.

### Fixed: memory and expiry

- **`maxmemory` limits what the process really uses.** The shards used to count only the bytes of
  keys and values. With a limit of 64 MB and 16-byte values, a node had 160 MB in use and had not
  evicted anything yet. A full node now stays within a few percent of the limit, and shrinks when
  the limit is lowered, also without traffic. With a policy that evicts, a write gets `-OOM` only if
  there is nothing to evict. **The same `maxmemory` holds less data than before**, so raise it if
  you had set it by what a node could hold (ADR-0034).
- **A full cache follows its clients to other keys again.** Under the default policy
  (`allkeys-lru`), once every stored key had been read, each new key was evicted to make room for
  the next one, for as long as the server ran. Popularity now fades when a key is no longer used
  (ADR-0032).
- An eviction costs the same however many keys a shard has. It used to scan the whole shard for
  every 64 of them, and the `*-random` and `*-lfu` policies searched a list of all keys for each key
  that was added or removed. A new policy or encoding threshold no longer stalls a server with many
  keys. `volatile-ttl` ignored the deadline.
- **Every key goes when it expires, also if nobody asks for it.** One that came from a snapshot or
  from another node, or had its TTL from `RENAME`, `COPY`, `MOVE` or `RESTORE`, stayed in memory
  until a client used it.
- **Fields of a hash go when they expire, also if nobody asks for the hash**, and it goes with the last
  of them. Until now they stayed until a command used it. So a hash that nobody needed any more took
  up its memory for good, and was still counted and listed as a key.
- Many keys with the same deadline no longer hold up other commands. With 5 million of them on a
  shard, a single command could take 0.4 seconds. And a server with little to do frees their memory
  soon: for half a million keys, that takes less than a second. In 0.1.0, three quarters of it were
  still in use after 12 seconds.
- Keys whose TTL is renewed again and again no longer fill up the memory, and to renew it takes about
  a tenth less processor time.
- `HINCRBY`, `HSETNX`, `SORT ... GET` and replicas went on with hash fields whose time was up, and
  `DUMP` lost the TTLs of hash fields.
- `used_memory` no longer includes free memory that the allocator keeps at hand for each thread, as
  in Redis. `MEMORY USAGE` returns what a key adds to the count that `maxmemory` limits, and does
  not count as a use of the key.

### Fixed: clients and transactions

- **`MULTI`, `EXEC` and `WATCH` work with keys on any shard.** Before, all of them had to be on the
  shard of the connection, so with 8 shards 7 of 8 transactions failed. Commands about all keys,
  `PUBLISH`, `ACL` and `BGSAVE` work in them as well. A key that a client names again in a `WATCH`
  takes no more memory.
- **Blocking commands notice what happens on other shards.** With 8 shards, 7 of 8 clients in a
  `BLPOP`, `BLMOVE` or `BZPOPMIN` waited for ever, `BLMOVE` lost elements, and some replies were
  sent twice. Whoever waits longest is served first, whichever command brings the element.
- A client that waits in one of them only keeps its command in memory, with each key once. Before, it
  kept everything that had come in with the command, and more for each time that it named a key.
- **A client with `CLIENT TRACKING` hears of every change.** With 8 shards it heard of 8 of 64
  changes, and went on with its old values. Expired and evicted keys and transactions were not told
  either, nor that another node has the keys now. That is told before anything can change there.
- **A client that listens to channels is only cut off if it does not keep up.** Before, more than
  1,024 messages at once were enough, whatever their size: from a pipeline, a transaction, or a
  `DEL` of some thousand keys with keyspace events. Now the size of what waits for it counts
  (`pubsub-output-buffer-limit`). A subscription also kept everything in memory that the client had
  sent together with it.
- **No keyspace event gets lost between the shards.** With several shards, a client that listens to
  events missed some of them, without any sign of it, as soon as a command changed more than about a
  thousand keys, or many commands came at once. With 4 shards it heard of 1,100 to 1,600 of 3,000
  keys. An event could also come after a message that was published later.
- `PUBLISH` only asks the shards where somebody listens. It waited for all of them each time: in a
  pipeline, 48,000 messages per second went through with 4 shards, and now it is 1.2 million if
  nobody listens.
- `RENAME`, `RENAMENX`, `COPY`, `LMPOP`, `ZMPOP` and `MSETEX` work with keys on different shards.
  `SMOVE`, `LMOVE`, `MSETNX`, `SORT ... STORE` and all commands that store a combination are atomic
  there: two clients could both move the same member. `SWAPDB` swapped the databases of one shard
  only.
- Pipelined commands for several shards keep their order. `MGET` could return old values, and keys
  could survive a `DEL` or `FLUSHALL`.
- A client that sends a very long pipeline before it reads the first reply (as `redis-py` does) no
  longer waits for ever. One that has sent very many commands no longer keeps a shard to itself, and
  a `SET` of 64 MB no longer blocks it for 18 seconds.
- **The replies to a long pipeline no longer pile up in memory.** Those from other shards were all put
  together before the first one went out. So they could take far more memory than everything that was
  stored, the other clients of the shard had to wait meanwhile, and `output-buffer-limit` cut off
  clients that did read. Now they come in portions, and only a single very large reply can get over
  the limit.
- **The replies to a transaction are in memory only once.** All of them were kept until the last
  command had run, and then copied into one buffer. Only after that did `output-buffer-limit` count.
  Now it counts while the transaction runs, on all shards, and the replies go out in portions.
- **So are the values that a transaction writes.** Its commands were kept until the last one had run, so
  a transaction with 200 MB of values needed 430 MB. Now each of them is gone once it has run, and the
  same transaction needs 260 MB.
- **`INFO commandstats` and the slow log show what a transaction does.** Its commands counted when they
  were queued: also if they never ran, always as if they had worked, and without the time that they took.
  The slow log only had the `EXEC`. Now each of them counts when it runs, like any other command, and
  for `HOTKEYS` as well.
- `CLIENT KILL` closed the wrong clients: ids were given by each shard for itself, and `TYPE`,
  `USER` and `MAXAGE` were ignored. A killed client is gone at once, and what a `CLIENT PAUSE` had
  held up for it does not run any more. `CLIENT LIST` has all fields of Redis 7.4.
- Large replies over TLS no longer hang. Idle connections no longer keep the memory of their last
  large command. The `timeout` also counts for clients that take nothing of their replies.
- With `--runtime io_uring` or `io_uring_raw`: blocking commands wait, a client that has got a
  message while it was idle gets the reply to its next command, and one client that does not read
  can't use up the buffers of the others.
- The server looked once in a millisecond whether somebody wants to connect, also when nobody used it,
  and a new client had to wait for that. Now it sleeps until somebody comes. On Linux, the first answer
  comes after 0.13 ms instead of 0.7, and an idle server with one shard needs an eighth of the CPU time,
  which is a little less than Redis needs.
- Ten times a second, every shard asked the allocator how much memory the server uses, and the more
  shards there were, the longer each of them had to wait for that. An idle server with 128 shards needed a
  whole core. Now one of them asks for all, and it needs a twentieth of a core.

### Fixed: commands

- Short commands with extreme numbers (a count of -9223372036854775808, an offset near the end of
  the range) could stop the server. They are errors now, as in Redis. So could a `SORT` with many
  `GET`s, or one that finds the same large value again and again: what its patterns find may take
  512 MB now.
- `GETEX` with a time to live of 0 or less (`EX 0`, `PX -1`) deleted the key. It is an error now
  that leaves the key alone, as in Redis. `SET`, `GETEX`, `MSETEX`, `HSETEX`, the `EXPIRE` family
  and the commands for the time to live of hash fields accept and refuse the same options as Redis,
  with the same errors: `HSETEX` takes them in any order, for example, and an option may come again.
- `BITCOUNT` and `BITPOS` found nothing if the end of the range was before the beginning of the string
  (`BITCOUNT key 0 -100`). It means the first byte then, as in Redis. `BITPOS key 0` of an empty string
  is -1 instead of 0, and `GETRANGE key -1 -5` of a string with one byte is empty.
- `MGET`, `HMGET`, `HGETEX`, `COMMAND INFO`, `CLIENT LIST`, and `SRANDMEMBER`, `HRANDFIELD` and
  `ZRANDMEMBER` with a negative count return an error if their reply would be longer than
  `output-buffer-limit` allows. All of it was in memory first, and then the connection was closed.
  With several shards, `PUBSUB NUMSUB` also takes much less memory for a long list of channels.
- The keyspace events of `notify-keyspace-events` are those of Redis for every command. 41 commands
  made none, and some made one although they had changed nothing. `expired` and `evicted` events are
  sent at once.
- A command that changes nothing (`SADD` of a member that is there, say) is no write any more: a
  transaction that watches the key goes through, and nothing is saved or replicated for it.
- Numbers are read and written as in Redis. Whole scores that end in eight zeros or more came back
  in exponent form (`1735300000000` as `1.7353e+12`), and a score that does not fit was stored as
  infinity or 0.
- `INCRBYFLOAT` and `HINCRBYFLOAT` add decimal numbers exactly, with 17 places. 0.1 and 0.2 were
  0.30000000000000004, and a number with more than 15 digits could change although 0 was added to it.
- Under RESP3, `ZPOPMIN` without a count, `SPOP` with one, `INFO` and others have the types of
  Redis. Errors for unknown subcommands, wrong numbers of words, wrong options and wrong types have
  the texts of Redis, and if several things are wrong with a command, the same one is named.
- `RESTORE` made keys without elements from a damaged payload. Those are refused now. The commands for a
  HyperLogLog say so if it is damaged (`INVALIDOBJ`), and `LINDEX` with an index that is no number
  returns nil if there is no such list, both as in Redis.
- `INFO` has the figures of all shards. `errorstats` had those of one, `expires`, `avg_ttl` and the
  processor time (`used_cpu_sys`, `used_cpu_user`) were always 0, and only the first of several
  sections was shown. `MEMORY USAGE` and `DEBUG OBJECT` only found the keys of one shard,
  `MEMORY STATS` always showed 0 bytes.
- `keyspace_hits` and `keyspace_misses`, and with them the hit ratio in dashboards and the console, count
  every key that a command looks for in order to read it, as in Redis. Only `GET`, `GETEX` and `GETDEL`
  did, so `MGET` and all reads of hashes, lists, sets and sorted sets were missing.
- `OBJECT ENCODING` of a string says what it says in Redis: `raw` as soon as a command has changed a
  part of it (`APPEND`, `SETRANGE`, `SETBIT`, `BITFIELD`, `PFADD`), also if it is short, and never `int`
  after an `INCRBYFLOAT`. After `proto-max-bulk-len` has been lowered, `SETRANGE` still works in the
  beginning of a string that is longer.
- `ACL SAVE` replaces the file in one step, and the server can always read it again (names with
  blanks are refused). `CONFIG SET` with several parameters changes all of them or none.
- `COMMAND`, `COMMAND LIST` and `COMMAND GETKEYS` show the flags, categories, key positions and
  subcommands of Redis.

### Fixed: large collections and many keys

- Commands that look at a part of a large collection no longer copy or walk through all of it. With
  a million members: `ZRANK` and `ZRANGE` took 80 ms and now take 0.1, a step of `SSCAN`, `HSCAN` or
  `ZSCAN` took 70 to 130 ms and now 0.2, `SRANDMEMBER` and `SPOP` took 42 ms and now 0.1. `HGET`
  took 3 ms and now 1 us.
- `SINTER`, `SUNION`, `SDIFF`, `ZINTER`, `ZUNION`, `ZDIFF` and their `STORE` forms copy no sources
  any more. With a small set and one with a million members, `SINTER` took 222 ms and now takes 0.1,
  `ZINTER` 330 and now 0.07. A key on another shard is sent once, however often the command names it.
  The same goes for `BITOP`, `PFCOUNT` and `PFMERGE`.
- `BITCOUNT`, `BITPOS`, `BITFIELD_RO` and a `BITFIELD` that only reads do not copy the string any more,
  and neither does `BITOP` if all keys are on one shard. The first two and `BITOP` go many bytes at a
  time: with 8 MB, `BITCOUNT` took 1.4 ms and now takes 0.2, `BITPOS` took 7.3 and now takes 0.3, and
  `BITOP AND` of two strings took 17 and now takes 0.8.
- `SETBIT`, `BITFIELD`, `SETRANGE`, `APPEND` and `PFADD` change the string where it is. They made two or
  three copies of it, and one bit of a string of 8 MB took 2.1 ms and now takes 0.06.
- A value of 8 MB is sent in 2 ms instead of 3, and stored in 3.2 instead of 5.8. For this the server
  keeps the memory of a value from 7 to 28 MB for some seconds, so that the next one can have it.
- `RENAME` and `MOVE` take the value along instead of copying it (between two shards it is still
  copied).
- For every change of one element, a replica got the whole hash, list, set or sorted set. Now it only gets
  what has changed, if the collection takes more than 1 KB. For 100 changes per second in a hash with 1,000
  fields, that was 5.6 MB per second, and now it is 0.07. Of a list, it gets what is new at the two ends. If
  elements in the middle change, that can still be a large part of the list, but only once for everything
  that happens to it within a short time.
- The checksum of `DUMP` and `RESTORE` goes eight bytes at a time and no longer bit by bit: for 10 MB
  it took 80 ms, and now takes 6.5. The slot of a key, which every command with a key needs, took
  120 ns for 16 bytes, and now takes 5.
- An `HSET` with 100,000 new fields took 41 seconds, and now takes well under one. `SADD` and `ZADD`
  were like that, too.
- `LREM` moved the rest of the list for each element that it removed. Every second one of 100,000 took
  240 ms, and now takes one.
- A list that had become short kept the memory from the time when it was long (2 MB for 10 elements that
  are left of 100,000), and said that it was a `quicklist`. Now it gives the memory back, and is a
  `listpack` again, as in Redis.
- Large sets, hashes and sorted sets take 40 to 55 % less memory, and no longer stop their shard for
  25 to 40 ms when their table grows (ADR-0048).
- To delete a very large value, or all keys, took as long as it takes to free all of it, and nobody else
  had a turn meanwhile: 400 ms for a `FLUSHALL` with five million keys in one shard. `UNLINK` and the
  `ASYNC` forms were no better, and it was the same when such a key expired, was evicted or got a new
  value. Now the shards free it little by little between their commands.
- After very many fields of a hash had expired, the next command on it removed all of them first. With
  100,000 of them an `HGET` took 32 ms, and now takes one. The others go in the background.
- Once the first deadline of a hash field was over, each further one cost a look at all fields that have
  one: with a million of them several milliseconds each time, hundreds of times a second if they expire
  within an hour (a shard then answered 2,700 instead of 31,000 commands per second). On a replica, `HLEN`
  copied and sorted all of them. Now they are kept in order.
- Every step of a `SCAN` sorted all keys of the shard, and `KEYS`, `CLUSTER COUNTKEYSINSLOT` and
  `CLUSTER GETKEYSINSLOT` did that once for every 256 keys. Now each key is looked at once
  (ADR-0047), and for the last two a shard does that in small steps, so other clients get their turn
  meanwhile. The key table grows in linear time, and compares its fingerprints with a tenth of the
  instructions.

### Fixed: console and deployment

- **A server in Docker could not save to a new volume**, because Docker gave the volume to root. The three
  nodes of `docker-compose.cluster.yml` did not even start. Now the volume belongs to the server. The Compose
  files still name image 0.1.0, so they see to that themselves, and README.md says how to do it for
  `docker run`.
- If the volume with the `data_dir` was not mounted, a server under systemd started without its data, and
  saved to the disk below. `packaging/ironcache.service` and DEPLOY.md have a line now
  (`RequiresMountsFor=`) with which it does not start then.
- The console asks only for what it shows. It could not show large values, one key without rights
  made a whole page an error, and keys beyond the 200th of a page were left out without a word.
- The console gives a change of the cluster 30 seconds instead of 5, always answers, and writes
  every change to the audit log. It notices a SIGTERM in a container, and its log says why a node
  can't be reached.
- With `node_tls` and a CA, the console only accepted a certificate for the name
  `ironcache-cluster`. Now it has to be for the host of the node, or for the new `node_tls_name`.
- `docker-compose.console.yml` started a second cache instead of joining the one that runs. Whoever
  used it has a project `ironcache-console` to remove (`docker compose -p ironcache-console down`,
  with `-v` if its data can go, too).
- **The backup guide said that a cluster of several nodes survives the loss of one of them.** It does
  not without replicas, and by default the chart sets up none: the keys of that node are gone. The
  steps for bringing a node back were wrong, too. An old Raft log must not go back into a cluster that
  is still there.
  See [deploy/BACKUP.md](deploy/BACKUP.md).
- With the example for `maxmemory` in the chart's `values.yaml`, no pod could start. The size has to be
  text (`"1536mb"`).
- **Kubernetes refused each `helm upgrade` to another version of the chart**, because the labels of the
  volumes named the version. The chart leaves them as they are now, and only pods that are different start
  again. It refuses a later image as long as there are pods with 0.1.0, because these have to stop first
  ([docs/UPGRADE.md](docs/UPGRADE.md), "From 0.1.0").
- The scaling guide said that a larger `persistence.size` makes the disks bigger. Kubernetes refuses that.
  [deploy/SCALING.md](deploy/SCALING.md) has steps that work, and no pod restarts for them.
- The Helm chart's alert for a node that is down could not fire. The ServiceMonitor names its job
  `ironcache` now (before: the name of the Service), which concerns rules and dashboards of your
  own.

### Added

- `CLUSTER FAILOVER FORCE`, `CLUSTER RECOVER` (one node goes on if the others are gone for good),
  `CLUSTER MIGRATESLOTS` and `CLUSTER CANCELSLOTMIGRATIONS` (as in Valkey 9), the form of
  `CLUSTER REPLICATE` that Redis has, and `cluster_raft_leader` and `cluster_raft_id` in
  `CLUSTER INFO`.
- `replica_of` in the entry of a node in `cluster_topology`: a new cluster has its replicas from the
  beginning, and nobody has to send a `CLUSTER REPLICATE` to each of them.
- `SHUTDOWN NOW`, `CLIENT UNBLOCK`, `CLIENT REPLY`, `CLIENT GETREDIR`, `CLIENT HELP`,
  `CLIENT LIST TYPE`.
- `RESTORE` takes what Redis before 7.0 `DUMP`s for a list, a small hash or a small sorted set. These
  are ziplists, and used to be bad data.
- ACL rules for the subcommands of `ACL`, `COMMAND`, `HOTKEYS`, `LATENCY`, `MEMORY`, `OBJECT`,
  `PUBSUB` and `SLOWLOG`, like `+slowlog|get` (#367). So a user can be allowed to read everything
  that the console shows, and to change nothing.
- Settings: `shutdown_save_timeout_secs` (45), `shutdown_failover_timeout_secs` (10),
  `failover_max_age_secs` (60), `tracking-table-max-keys` (1,000,000),
  `pubsub-output-buffer-limit` (32 MiB, how much may wait for a client that listens to channels, or for
  another node of the cluster).
- `CLIENT LIST` shows how many messages wait for a client, and how much memory they take (`oll`,
  `omem`). `INFO stats` counts the clients that were cut off because they did not read
  (`client_output_buffer_limit_disconnections`).
- `/metrics` says how much processor time the server has used (`ironcache_cpu_seconds_total`).
- `/readyz` of a replica waits until it has everything from its primary. `/readyz?exclude=copy`, for
  startup probes, does not.
- `ironcache upgrade` has `--save-timeout`, `--user`, `--tls-ca`, `--tls-name` and
  `--tls-insecure-skip-verify`, and `--binary` takes a release archive.
- `ironcache cli` sends any command, and prints the answer as `redis-cli` does:
  `ironcache cli CLUSTER NODES`. So far it could only ask whether the server answers, and the image
  has no other client. It can log in (`--user`, `--auth-file`, or a password in the environment), and
  has the same options for TLS as `ironcache upgrade`.
- `ironcache check` reads the certificates and keys, too.
- Helm chart 0.4.0: `cluster.replicasPerPrimary`. With `replicas: 6` and a 1 there, three nodes share
  the slots, and each has a replica.
- Helm chart 0.4.0: `acl.existingSecret`, `extraEnv`, `console.nodeTls`, `console.nodeHttpUrl`,
  `console.historyEmbeddedHours`, `console.extraEnv`. Without `console.seeds` the console watches
  the nodes of its own release.
- Metrics and alerts: `ironcache_persistence_last_save_ok`,
  `ironcache_persistence_snapshots_set_aside`, `ironcache_error_replies_total`,
  `ironcache_client_output_buffer_limit_disconnections_total`;
  `IronCacheSaveFailed`, `IronCacheSnapshotSetAside`, `IronCacheNotScraped`.
- `packaging/ironcache.socket` names its socket (`FileDescriptorName=resp`), so that a unit can have
  several (#389). DEPLOY.md describes socket activation.
- A cluster node warns at its start if its snapshot has keys that only other nodes serve. DEPLOY.md
  describes how a single server becomes a cluster with its data.

### Changed

- **The server does not start** with a `--config` file that is not there, a `data_dir` or a port
  that another server uses, a `proto_max_bulk_len` over 1 GiB or under 1 MiB, more than 16,777,216
  tables (`databases` times `slots_per_db`), an `aclfile` with a pattern after `~*` or `&*`, fewer
  open files allowed than it needs, a damaged log of the cluster, wrong slots or an address that two
  nodes have in the `cluster_topology`, a setting below it that does not belong there, or a certificate
  for `cluster_tls` that no other node would accept.
- **Without a `maxmemory`, a server keeps to 70 % of the memory that its container or its systemd unit
  can have** (`MemoryMax=`, `MemoryHigh=`), and evicts keys when it gets there. 0.1.0 grew until Linux
  ended it. So if an old server takes more than that already, raise the limit before the upgrade
  (docs/UPGRADE.md, check 7).
- `query_buffer_limit` and `output_buffer_limit` can be 0 (no limit) or at least 1 MiB, also in a
  `CONFIG SET`. A lower one, or a `proto-max-bulk-len` of a few bytes, locked out every client until
  a restart.
- **The port for the other nodes of a raft cluster listens at `bind`**, as in Redis. With the
  default (`127.0.0.1`) the nodes on other machines can't connect; a warning says so.
- With replicas, as in Redis: `INFO replication` says `role:slave`, `min_replicas_max_lag` is in
  seconds, `replica_max_lag` is off by default, `WAIT` on a replica is an error, and `FLUSHALL`
  there gets `-READONLY`. `repl_backlog_disk_bytes` has no effect any more.
- A replica that has to copy everything anew removes its own data first, so it never needs memory for
  two copies. Until it has everything, it sends clients that want a key to the primary. `SCAN`,
  `KEYS`, `DBSIZE` and `SAVE` get `-LOADING`, as from a Redis replica.
- A primary with replicas that has no contact to most of the nodes refuses commands with keys, also
  those that only read, and `CLUSTER INFO` says `cluster_state:fail`. A `failover_timeout_secs`
  under 4 counts as 4. After a planned stop it comes back as a replica. A replica whose copy is more
  than a minute older than what its primary had takes over only with `CLUSTER FAILOVER FORCE`.
- A new leader is elected after 1 to 2 seconds instead of 150 to 300 ms, so that a machine that is
  busy for a moment keeps the leadership.
- `CLUSTER` commands that change something work at any node, wait up to 3 seconds for a leader, and
  are errors if they would do nothing. In raft mode one `CLUSTER SETSLOT` is enough to move a slot,
  and there is no `-ASK` and no `-TRYAGAIN`.
- A key in a slot that no node has gets `-CLUSTERDOWN Hash slot not served`, as in Redis.
- Over `maxmemory`, `EXEC` is refused as a whole, and so are `BLMOVE`, `BRPOPLPUSH` and `HEXPIRE`,
  as in Redis. `RENAME` is not refused any more.
- `010`, `-0` and `+5` are no numbers for any command, as in Redis.
- A step of `SCAN`, `SSCAN`, `HSCAN` or `ZSCAN` may return up to 63 more than `COUNT`, and cursors
  are other numbers. A `SCAN` that is going on during the upgrade has to begin again. The keys, and
  the members of large collections and of set operations, come in another order.
- A set of whole numbers with more than `set-max-intset-entries` members is a `hashtable`, as in
  Redis.
- `OBJECT FREQ` returns the number that the `*-lfu` policies go by (0 to 127, exact up to 16).
  Overwriting a key counts as a use, and so does `TOUCH`.
- No key expires on its own, and none is evicted, during a `CLIENT PAUSE`, as in Redis.
- A client that gets more than `query-buffer-limit` ahead of its replies is closed. `SRANDMEMBER`,
  `HRANDFIELD` and `ZRANDMEMBER` with a negative count refuse replies over 512 MB.
- The files of a snapshot have other names with every save, so a backup job that only adds files
  keeps all of them. deploy/BACKUP.md has a new recipe, and says how to bring back an old snapshot
  of a primary with replicas.
- `INFO commandstats` counts subcommands by themselves (`cmdstat_config|get`). `MEMORY STATS` has
  fewer figures: some were wrong, and Redis does not have the others.
- A command that was refused is only counted as that, as in Redis. `total_commands_processed`, the
  latency histogram of `/metrics` and the slow log do not have it any more.
- The commands about TTLs of hash fields answer as in Redis: -2 for each field if there is no such
  key, and an error for a negative time.
- `ironcache upgrade` needs a running server, a `--target` that exists, and a user who may run
  `INFO`.
- `ironcache bench`, which is not built yet, ends with an error, and so does `ironcache cli` if it
  gets no answer. Under the name `redis-cli` the program sent a `PING` instead of the command that it
  was given. Now it sends that.
- The help of `ironcache` and `ironcache-console` says in plain words what each command and each
  option does: `-h` in one line, and `--help` with all that matters for it.
- The server goes on after a `SIGHUP`, so one that was started in a terminal goes on when that is
  closed.
- `terminationGracePeriodSeconds` in the chart and the manifests is 75 instead of 60, for a primary
  that gives its place away before it saves.
- The environment variables of socket activation (`LISTEN_FDS` and the like) are removed once they
  have been read, so that no child takes the sockets for its own.

### Removed

- `SAVE HANDOFF` and the setting `upgrade_handoff_dir`, which only builds from 2026.0709.4 on had. A
  configuration that names it stops the start. They put the data into a folder that is the same for
  all servers of a machine, so another server could load it.
- `--drain-timeout` and `--pause-ms` of `ironcache upgrade --cluster`. `CLUSTER FAILOVER` does that
  by itself.

## [0.1.0]

First tagged release (2026-07-07). IronCache is a Redis-wire-compatible, thread-per-core cache in Rust with
optional Raft clustering, a deterministic engine (ADR-0003), and an optional Linux io_uring
datapath. This `0.x` release is a pre-1.0 prerelease: it is stable enough for a trusted-network
deployment (see PRODUCTION_READINESS.md and the M1 trust-blocker + M2 operator-experience work
that landed under EPIC #527), but the version is not yet a stability promise. Everything below
shipped ahead of this tag.

### Security

- `ironcache upgrade` minisign authenticity anchor (issue #386, ADR-0020): a `MinisignVerifier` that
  verifies a detached minisign signature over the release `SHA256SUMS` (`<sums>.minisig`) against a
  pinned Ed25519 public key, adding AUTHENTICITY (the publisher is trusted) on top of the existing
  SHA-256 INTEGRITY check. Since `SHA256SUMS` pins every artifact's hash, one small signature against
  one committed key authenticates the whole release offline (no PKI, no network, no transparency log).
  The crypto reuses `ring`'s Ed25519 (already linked as the TLS provider, so no new crate) with
  hand-rolled Blake2b-512 (the modern minisign prehash) + base64, each validated against RFC-7693 /
  RFC-4648 known-answer vectors PLUS an end-to-end test against a real `rsign2`/minisign signature (so
  the format is proven against genuine minisign, not just self-consistent). `run()` auto-selects the
  minisign verifier the moment `verify::PINNED_UPGRADE_PUBLIC_KEY` is set; until the production key is
  committed (+ the already-wired release signing secret is provisioned) it falls back to the
  integrity-only verifier, so behavior is unchanged today. Every tamper (binary, `SHA256SUMS`,
  signature, trusted comment, wrong key) is rejected fail-closed.
- IronCache Console security sign-off (issue #364): a threat model + control
  inventory at `crates/ironcache-console/SECURITY.md`. It records the trust
  boundary, the assets/adversaries, the code-side controls in place (three-tier
  RBAC + constant-time Bearer auth, PII tiering, SSRF/injection defense,
  credential hygiene, hostile-peer bounds, the XSS-safe UI + CSP + security
  headers), and the sign-off gates. Verdict: the code-side controls are
  implemented and reviewed; the console is safe on its loopback default and on a
  trusted network with tokens configured, but is NOT cleared for public exposure
  until the deployment gate (the least-privilege node ACL user #367 and the
  VPN-locked exposure #369) is satisfied in the infrastructure repo.
- IronCache Console web hardening (issue #369): defense-in-depth on the Prometheus
  HTTP client and the API surface. The history HTTP client no longer follows
  redirects (a 3xx can no longer pivot the console to a different host), and it
  rejects connecting to link-local / cloud-metadata addresses (169.254.0.0/16
  incl. 169.254.169.254, fe80::/10, and the IPv4-mapped-IPv6 forms) by checking
  the RESOLVED IP, while still allowing the in-VPC RFC1918 Prometheus. The JSON
  `/api/*` responses now carry `X-Content-Type-Options: nosniff` and
  `Cache-Control: no-store` so the sensitive data is not MIME-sniffed or cached.
  These complement the existing controls (server-config-only Prometheus URL, the
  metric allowlist, the three-tier RBAC, and the strict UI CSP). The deployment
  hardening (VPN-locked load balancer, the least-privilege node ACL user #367)
  remains infra follow-up.

### Changed

- Rewrote `CONTRIBUTING.md` for the implementation phase (#536). It no longer claims "there is no
  implementation code yet"; it now documents the real clone-to-green-tests flow (pinned toolchain via
  `rust-toolchain.toml`, `cargo build`/`cargo test`), the actual merge gates (`rust.yml` fmt / clippy
  pedantic / test / MSRV 1.85 / musl / io_uring / invariant lints / cargo-deny, plus differential,
  driver-matrix, docs ADR-index, and the non-blocking adr-governance workflows), the ADR-0003
  determinism rule and its invariant lint, the docker Linux dev loop for the io_uring datapath, and
  ADR + design-doc governance.
- The internal key-to-shard owner is now ALIGNED to the client-visible CRC16 cluster slot
  (`owner_shard(key) = slot_to_shard(key_slot(key), n)`, a contiguous partition), replacing the old
  raw-key FNV-1a `hash64(key) % n`. This is the foundation of issue #517 (eliminating the cross-shard
  hop for cluster-aware clients): once a shard owns a contiguous slot range and a cluster client
  routes each key to the owner, the connection homes on the owning shard and the internal hop is
  skipped. Two immediate effects even before the endpoint work lands: hash-tagged keys (`{u}.a`,
  `{u}.b`) now CO-LOCATE on one shard (a hash-tagged multi-key command / `MULTI-EXEC` stays home-only,
  shrinking the cross-shard fan-out), and the internal partition matches the `CLUSTER SLOTS` space.
  Client-invisible in the default (non-cluster) mode; routing is deterministic + seedless (ADR-0003)
  and never on the wire. `hash64` (FNV-1a) is retained as a pure hash but no longer backs
  `owner_shard`. New unit tests cover slot-owner totality, the range partition, and hash-tag
  co-location; all cross-shard, coordinator, persistence, and sim suites pass unchanged.

- The store read path (`ShardStore::read`, every GET) now does a SINGLE hash-table probe instead of
  two. It previously called `find_mut` to bump the S3-FIFO access frequency, then a SECOND `find` to
  produce the immutable `ValueRef` view -- two SwissTable SIMD group walks per GET. It now bumps the
  freq and yields the view through one `find_mut` (the `&mut Entry` reborrows immutably for `view_of`
  after the bump; the redundant second probe was pre-NLL over-caution). Semantically identical (same
  lookup, same freq bump); part of issue #511 (the by-reference GET value path is the remaining half).

- Cross-shard hops in a pipeline now OVERLAP instead of serializing (the tokio serve loop). A remote
  single-key command previously enqueued its `ShardWork` to the owning shard and AWAITED the reply
  inline before decoding the next command, so a pipeline of N cross-shard commands paid N sequential
  cross-thread round-trips -- which made a 2-shard node SLOWER than 1-shard on cross-shard traffic
  (negative scaling). The loop now DEFERS a run of consecutive remote hops (enqueue, keep decoding)
  and drains their replies together at the next barrier / end of batch; the owning shard is a single
  FIFO consumer, so the whole run is serviced in one pass. Any non-hop command (a synchronous /
  control / home / fan-out command, e.g. SELECT/MULTI/PING or a blocking park) is a BARRIER: the
  pending run is spliced into the output buffer BEFORE the barrier's own reply, preserving strict
  FIFO reply order on the wire, and state-mutating barriers (SELECT/AUTH/MULTI/ASKING) still take
  effect before the following command routes. `shards == 1` is byte-identical (no hops), and the
  io_uring datapath keeps the inline-await path for now (a following change mirrors the overlap).
  Covered by new pipelined cross-shard ordering tests (FIFO, same-owner RMW, barrier-splice, 100-key
  no-crosstalk, error-in-order, SELECT-barrier) plus the differential-vs-real-Redis gate.

- RESP replies now encode STRAIGHT into the connection's output buffer instead of through a
  fresh per-reply `BytesMut`. `ironcache_protocol::encode` is now generic over any
  `bytes::BufMut` sink (it was `&mut BytesMut`; `BytesMut` still satisfies it, so external
  callers are unchanged), and `Vec<u8>` -- the serve loop's output buffer -- is a `BufMut`
  sink, so every reply drops one heap allocation (`BytesMut::with_capacity(64)`) and one
  buffer-to-buffer copy that each reply previously paid. Applied at all six reply-encode
  sites (the serve hot path plus the multikey / spanning-move / spanning-combine /
  whole-keyspace / coordinator cross-shard reply encoders). The encoded bytes are
  byte-identical (verified: protocol encode/decode + RESP2/RESP3 reply-shaping suites pass).

- Pipelined-request read-buffer compaction is now O(P) instead of O(P^2) over a depth-P
  pipeline. Both serve loops (the tokio path and the io_uring datapath) previously called
  `read_buf.drain(..consumed)` after EACH command in a pipeline batch; each drain memmoves
  all remaining buffered bytes to the front, so a batch of P commands did ~P^2/2 byte-moves
  (a measurable read-buffer write-amplification at high pipeline depth, and zero cost at
  P=1). They now advance a running `consumed_total` cursor (decoding from
  `read_buf[cursor..]`) and drain the whole processed batch ONCE after the loop; the
  blocking-park path drains before handing the buffer to the parker. Behavior is
  byte-identical (verified: the RESP decode, pipelining end-to-end, and blocking/park
  suites pass); only the per-batch memmove cost changes.

- Cache-mode eviction-pool refill (`refill_evict_pool`) now selects the coldest
  candidates with a bounded max-heap of size `EVICT_POOL_CAP` instead of cloning
  every resident key into a vector and full-sorting it (the #285 "do first"
  follow-up). The per-refill cost drops from O(N) key allocations + O(N log N) sort
  to O(N log CAP) comparisons + O(CAP) memory, and a candidate warmer than the
  warmest kept is skipped without allocating its key, so refill no longer scales its
  allocations with the resident count N. This makes maxmemory eviction feasible at
  large resident sets without touching the table itself; the selected victim set is
  byte-identical to the prior full sort (same deterministic `(freq, scan_hash, key,
  db)` order, ADR-0003), pinned by a new N-greater-than-CAP equivalence test.
- `CLIENT PAUSE <ms> WRITE` is now genuinely write-only (reads + admin like SAVE,
  INFO and PING proceed; only writes are paused), matching Redis and fixing the
  ironcache-upgrade write-freeze that deadlocked its own SAVE (#388). The serve
  loop previously stalled on a write-flag-agnostic post-batch pause check, so a
  WRITE pause conservatively held the entire connection for the window, including
  reads, PING, INFO and SAVE. Because the upgrade issues `CLIENT PAUSE WRITE`
  then `SAVE`, the SAVE was held by the very pause it had set, timed out, and the
  upgrade safe-aborted. The pause stall is now per-command, applied right before
  each command is dispatched: an ALL pause holds every command (unchanged), a
  WRITE pause holds only writes (including EXEC of a write-containing transaction
  and any unknown command, conservatively), and `CLIENT UNPAUSE` is never held so
  a pause is always recoverable from the connection that set it. The default
  (no pause) path is unchanged: a single relaxed atomic load per command, with no
  clock read or command classification unless a pause is active.
- `ironcache upgrade` now write-freezes (`CLIENT PAUSE WRITE`) before the final
  save so no acknowledged write is lost across the upgrade (#388). Previously the
  upgrade was SAVE-first only, leaving a small window: between the SAVE completing
  and the old process dying at the restart, the still-living old process could
  acknowledge writes that were not in the snapshot, losing them on restart. The
  orchestrator now issues a node-wide `CLIENT PAUSE <ms> WRITE`, lets in-flight
  writes drain, then SAVEs (so the snapshot captures a state after which nothing
  acked exists outside it), then swaps and restarts; the old process dies at the
  restart so the freeze needs no explicit unpause, and the new process boots
  unpaused from the complete snapshot. An upgrade that aborts at ANY point while the
  freeze is active and the old process is still alive (a failed SAVE, a failed
  preflight, a failed binary swap, or a failed restart) issues a best-effort
  `CLIENT UNPAUSE` so production is never left write-frozen. The pause window is
  derived from
  `--health-timeout` plus a margin. The freeze is on by default; `--no-freeze`
  opts out and restores the prior SAVE-first-only behavior (for a read-mostly or
  rebuildable cache that accepts the tiny window). With no persistence configured
  the freeze is skipped (the restart loses data regardless, still gated on
  `--yes`).
- The `timeout` idle-client directive is now runtime-settable via `CONFIG SET
  timeout <secs>` / `CONFIG GET timeout` (it was boot-only, so changing it used to
  require a full server restart that dropped every connected client). The serve
  loop re-reads the live value from the runtime-config overlay at the top of each
  connection-loop iteration before its idle wait, so a `CONFIG SET timeout` takes
  effect immediately for already-connected clients on their next idle wait; `0`
  disables idle disconnection, and a negative or non-numeric value is rejected
  rather than silently coerced. This matches Redis, where `timeout` is a modifiable
  config.
- The eight collection-encoding thresholds (`hash-max-listpack-entries`,
  `hash-max-listpack-value`, `list-max-listpack-size`, `set-max-intset-entries`,
  `set-max-listpack-entries`, `set-max-listpack-value`, `zset-max-listpack-entries`,
  `zset-max-listpack-value`) are now LIVE via `CONFIG SET`/`CONFIG GET` (#40). They
  were previously accepted-but-IGNORED no-ops: `CONFIG SET` replied `+OK` while the
  store kept using the compiled defaults, and `CONFIG GET` echoed the compiled
  default rather than the value that was set (a lie). Now `CONFIG GET` reports the
  live value and the store reads the live threshold at the encoding-transition
  decision, so e.g. `CONFIG SET hash-max-listpack-entries 4` then creating a NEW
  hash with five fields stores it as a hashtable. A change affects FUTURE
  operations only, matching Redis: existing keys keep their encoding until the next
  rewrite (resident data is never re-encoded). `list-max-listpack-size` takes the
  signed Redis form (a negative `-1..-5` byte tier or a positive element count);
  the rest are positive counts / per-element byte caps, and an invalid value (zero
  or negative where not allowed, non-numeric) is rejected rather than silently
  ignored. The list listpack/quicklist transition is now a one-way ratchet (it no
  longer demotes when a list shrinks below the budget), matching Redis's quicklist
  and the hash/set/zset encoding ratchets. When a threshold is at its default the
  encoding behavior is byte-identical to before.
- `proto-max-bulk-len` is now runtime-settable via `CONFIG SET proto-max-bulk-len
  <bytes>` / `CONFIG GET proto-max-bulk-len` (it was a hardcoded 512 MB constant).
  The serve loop builds each connection's RESP decoder bulk-string limit from the
  live overlay, and the string-value-growth ceilings (APPEND / SETRANGE) and the
  bitmap bit-offset ceiling (SETBIT / GETBIT / BITFIELD) read the live value too,
  so the whole 512 MB-derived family of limits moves together. A change applies to
  newly-accepted connections and to subsequent value-growth edits; a human size
  (`512mb`) or a plain byte count is accepted, and `0` (which would reject every
  value) or a malformed value is rejected. The default keeps the prior 512 MB
  behavior byte-identical.
- `tcp-keepalive` is now supported and runtime-settable via `CONFIG SET
  tcp-keepalive <secs>` / `CONFIG GET tcp-keepalive` (it was absent: connections
  only had `TCP_NODELAY` set at accept). The accept path now enables `SO_KEEPALIVE`
  with the configured idle interval (Redis default 300 seconds; `0` disables it),
  so a dead peer behind a NAT/firewall that dropped state is detected and the
  half-open connection reaped. Read from the runtime overlay at accept, so a
  `CONFIG SET tcp-keepalive` applies to newly-accepted connections; an established
  connection keeps the option it was accepted with, matching Redis. Configurable at
  boot via TOML (`tcp_keepalive_secs`) and the `IRONCACHE_TCP_KEEPALIVE` env var.
- IronCache Console dashboard re-skin to the bespoke brand design system (issue
  #359). The generic dark dashboard is replaced with the real design language: a
  full-height sidebar (brand chip plus grouped nav) and topbar (page title, a
  cluster-state pill, a node selector, a Live toggle, refresh and theme-toggle
  icon buttons, an avatar), light and dark themes built from brand color tokens
  (the page/card surfaces, the ink primary text, the sparingly used red CTA, the
  lime accent), 16px rounded cards with a soft shadow, and a tabbed single-page
  layout. The real-data views are fully wired from the `/api/*` JSON: an Overview
  with five metric cards (throughput, hit rate, memory, keys, clients), an inline
  ops/second sparkline over a rolling 60-second buffer, and a per-node summary;
  plus the Nodes, Slowlog, Clients, and Keyspace tables. The not-yet-built views
  (Cluster, Replication, Shards, Console, Pub/Sub, Config, ACL) appear in the nav
  to match the design but show an honest empty-state card explaining why each is
  unavailable on a standalone node, with NO fabricated data. The fonts are
  self-hosted (SIL Open Font License 1.1; Hanken Grotesk and JetBrains Mono),
  embedded and served from `/assets/`, so the strict UI Content-Security-Policy
  (`default-src 'self'`) needs no CDN. All styling lives in `app.css` as classes
  with no inline style attributes or handlers, dynamic values (the per-node
  memory bars, the sparkline geometry, the theme) are driven through CSS custom
  properties and inline-SVG element nodes, and every server string still reaches
  the DOM only via textContent, so the strict CSP and the XSS-safe posture are
  unchanged. The token-based auth flow (sessionStorage, the privileged-401 sign-in
  reveal) is preserved. The icon set is a small hand-drawn inline-SVG family (no
  icon CDN).

### Added

- A new opt-in `cluster_mode = "shard-owners"` (`IRONCACHE_CLUSTER_MODE=shard-owners`), the config
  foundation of issue #517: a SINGLE node exposes its N internal shards as N hashslot owners (each on
  its own port) so a cluster-aware client routes each key straight to the owning shard, eliminating
  the internal cross-shard hop. This PR wires the mode declaration + validation only (it requires
  `cluster_enabled` and rejects a `cluster_topology`, since owners derive from the shard count; it is
  mutually exclusive with the raft governance mode). The node binds one listener PER shard at
  `port + i` and its `CLUSTER SLOTS` / `SHARDS` / `NODES` advertise the N shards as N contiguous
  hashslot owners at those ports (the SAME `slot_to_shard` partition the internal router uses). A
  cluster-aware client therefore dials each key's owner port, the connection homes on the owning
  shard, and the internal cross-shard hop is ELIMINATED; a key sent to the wrong port gets a `-MOVED`
  to the owner's port, so the client converges to zero hops. It boots healthy (`cluster_state:ok`,
  all 16384 slots assigned) with no manual `CLUSTER ADDSLOTS`. Like any Redis Cluster, it requires a
  cluster-aware client: a plain client pinned to one port is served only for the keys that port owns
  and is MOVED for the rest. NOTE: shard-owners mode currently requires the tokio runtime (the
  io_uring per-shard listeners are a follow-up) and is incompatible with systemd socket activation
  (which supplies one inherited socket, but the mode needs N distinct ports) -- both are rejected at
  boot rather than mis-bound; the per-shard port block `port .. port + shards - 1` must also fit
  within 65535, validated at config load. The whole-keyspace commands (KEYS / SCAN / DBSIZE /
  RANDOMKEY / FLUSHDB / FLUSHALL) are now SCOPED to the connecting shard for Redis Cluster parity
  (#526): a command issued to shard i's port answers for shard i's slot range ONLY -- DBSIZE returns
  that shard's count (a per-node sum over the N ports equals the true total, each port distinct, no
  over-count by N), KEYS / SCAN enumerate only that shard's keys (the union across ports is the whole
  keyspace, each key once, and SCAN terminates when the connecting shard is exhausted), RANDOMKEY
  returns a key that shard owns, and FLUSHDB / FLUSHALL clear only that shard's slice (each cluster
  node flushes its own slots). This matches how a real Redis Cluster node answers those commands for
  ITS OWN slots, so a cluster-aware aggregator (redis_exporter, `redis-cli --cluster`, a cluster
  client's per-node DBSIZE sum) no longer over-counts. Static / Raft mode is byte-unchanged (the
  keyspace is one logical whole there, so the global scatter-gather across shards is correct and
  stays). Together with the data-path semantics (keyed commands, MOVED, CROSSSLOT) the whole-keyspace
  scope now matches Redis Cluster as well.

- Benchmarks now compare against the LATEST Redis (8.x), not the distro-packaged 7.x, and the README
  gains a higher-core scaling run (16-vCPU AWS Graviton, `redis-benchmark`, Redis 8.8.0 vs IronCache
  vs Dragonfly, GET/SET). On 16 cores IronCache wins SET decisively (about 2.5x Redis 8's io-threads
  config, whose io-threads accelerate reads but not the serialized write mutation) and edges GET past
  Redis 8's best config (about 1.2x); Dragonfly posted the higher raw peak in that deep-pipeline run
  (measured directly, not from its marketing). The prior 2-vCPU table is kept and reframed as the
  small-node worst case (it used Redis 7.4). NOTE: a later corrected thread-per-core re-bench
  (2026-07-10) found this run's IronCache GET was depressed by cross-shard-hop oversubscription (a
  config artifact) and REVERSED the GET standing -- IronCache leads GET by about 19% single-endpoint
  and roughly 2x cluster-aware via #517 zero-hop (see README); #507 is CLOSED.

- Rolling-upgrade cluster OBSERVERS (issue #392 Phase 3): a new `ironcache::cluster_upgrade` module
  translates a cluster snapshot (`ClusterView`: a shard's primary + replicas, the target version, the
  lag bound, the raft-quorum flag) into the five `upgrade_step` inputs (`replicas_to_upgrade`,
  `replica_catching_up`, `promotion_safety` via `safe_to_promote`, `primary_demoted`,
  `old_primary_upgraded`) plus `select_promote_candidate` (the least-lagging upgraded in-sync
  replica). This is the pure observe/decision layer of the live `UpgradeActions` impl -- unit-tested
  against synthetic cluster states -- for a single shard being rolled; the wire I/O (fetch each
  node's `/topology` + `INFO`, send `CLUSTER FAILOVER`, drive the per-node upgrade) is a following
  slice. The version is each node's self-reported `ironcache_version` against an explicit
  `target_version` (dev/lock builds pin `0.0.0`, so a live diff needs an explicit target).
  `run_rolling_upgrade` / `drive_upgrade_step` + the `UpgradeActions` trait, the orchestration loop
  that turns the pure `upgrade_step` decision (#494) into an executed cluster rolling upgrade:
  observe the committed cluster state, compute the next step, and execute its action (upgrade the next
  replica, promote via the `safe_to_promote` guardrail, upgrade the demoted old primary last), looping
  until done. Bounded by a tick budget so a stuck upgrade (a replica that never catches up, or a
  promotion that stays blocked because quorum never returns) fails loud (`UpgradeReport`) rather than
  looping forever, and an action error stops the upgrade rather than pressing on. The cluster ACTIONS
  (the raft `PromoteReplica` commit + the per-node self-updater) sit behind the `UpgradeActions` trait
  so the SEQUENCING is unit-tested against a simulated-cluster mock (the safety invariants -- primary
  upgraded last, no promotion without quorum + an in-sync candidate -- are enforced by `upgrade_step`);
  the live actions are the clustered layer.
- Upgrade-handoff snapshot tmpfs target + RAM-headroom guard (issue #390 Phase 2b): a new
  `ironcache::handoff` module decides where to stage the `ironcache upgrade` handoff snapshot -- tmpfs
  (`/dev/shm`, no disk I/O) when it fits in available RAM with headroom, else the durable `data_dir`.
  `handoff_target` is the pure OOM-prevention decision (tmpfs pages ARE RAM, so a snapshot larger than
  free RAM would swap/OOM the box; the guard requires `max(25% of snapshot, 512 MiB)` headroom and
  falls back to the disk path when RAM is tight or unknown), `headroom_for` the scaling policy, and
  `available_ram_bytes` reads `/proc/meminfo` `MemAvailable` on Linux (None elsewhere -> safe
  fallback). The decision is truth-table tested on every host; the RAM read is validated on a real
  Linux host. (Wiring the upgrade save/load path onto this target + the pinned-host save/load-time
  measurement are follow-ups.)
- systemd socket-activation fd ADOPTION (issue #389 Phase 2a): the server now adopts an inherited
  listening socket from systemd instead of self-binding, so the listen queue survives an
  `ironcache upgrade` restart and clients queue in the backlog instead of getting connection-refused.
  `ironcache-runtime::tokio_rt` gains `adopt_listener_fd` (wraps the inherited fd, fail-closed on a
  non-stream socket, sets non-blocking) and `listener_for` (adopts the `LISTEN_FDS` fd parsed by
  `listen_fds`, else self-binds); both shard bootstraps (tokio + io_uring) now obtain their one
  listener via `listener_for`. FAIL-OPEN: not socket-activated, a malformed `LISTEN_*` env, or an
  unusable inherited fd all fall back to self-bind, so a non-socket-activated boot is unchanged. Ships
  a `packaging/ironcache.socket` unit (`ListenStream=6379`, tuned `Backlog=`) wired to
  `ironcache.service` via a fail-open `Wants=`. (The Terraform user-data update lives in the infra
  repo.)
- io_uring fixed-buffer datapath WIRED into the serve loop (issue #284): `ironcache-runtime` gains
  `recv_batch`, and the io_uring serve loop's hot read now calls it instead of the raw owned recv. On
  first use per shard it resolves the datapath once (the startup probe) and, for a registered-buffer
  tier, registers a per-shard slab (64 x 16 KiB); each read then lands in a registered buffer (no
  per-request page-pin) and its bytes are appended to the accumulator -- behavior-preserving for the
  partial-frame pipelining model, with the owned recv kept as the untouched fallback (drained slab or
  owned tier). A per-shard thread-local (a cheap `Rc`-clone held across the recv `await`) holds the
  one registered slab. Validated on a real ring: `recv_batch` appends after a carryover + reports a
  clean EOF, and accumulates a 40 KiB payload across multiple fixed reads. No throughput claim (the
  registered-read-vs-owned comparison + a zero-copy parse-in-place are deferred to a pinned host).
- io_uring fixed-buffer SEND (issue #284): `ironcache-runtime::fixed_datapath` gains `send_fixed`,
  the reply side over registered buffers, completing the fixed recv/send pair. It stages the reply
  into a checked-out registered buffer and writes it via `write_fixed_all` (no per-write pin). Its
  fall-back contract mirrors `recv_fixed`: it returns `None` (use the owned-buffer send) when the
  reply does not fit one buffer (a rare large bulk value) OR the slab is drained, so the caller has
  one clean branch. Functionally validated on a real ring by a full fixed recv+send round-trip.
- io_uring OneShotFixed datapath substrate (issue #284, IOURING_DATAPATH.md "Registered fixed-buffer
  slab"): `ironcache-runtime`'s new `fixed_datapath` module adds `FixedRing` (a per-shard slab of
  buffers registered once with the ring via tokio-uring's `FixedBufPool`) + `recv_fixed`, which reads
  into a checked-out REGISTERED buffer via `read_fixed` so the bytes land directly in the pre-
  registered slab (no per-request pin/malloc) and the parser reads them in place. `checkout` returns
  `None` when the fixed slab is drained -- the read back-pressure signal (never grow past the fixed
  budget). This is the mid tier `select_datapath` picks when the kernel lacks multishot; the raw
  multishot/provided-buffer-ring tier is a following slice. Linux + `io_uring`-feature gated,
  functionally validated on a real ring (register + check-out + `read_fixed` round-trip).
- io_uring startup capability probe + datapath selection (issue #284, IOURING_DATAPATH.md "chosen
  by startup probe"): `ironcache-runtime`'s new `uring_probe` module lets one Linux artifact run
  across kernel versions. `probe_uring_caps` creates a ring and, via `register_probe`, detects which
  opcodes the RUNNING kernel supports (multishot recv/accept, provided buffers, fixed-buffer read);
  the pure `select_datapath` then picks the fastest datapath that kernel actually supports
  (`MultishotProvided` -> `OneShotFixed` -> `OneShotOwned`), so an old kernel transparently gets the
  slower-but-correct path instead of an `EINVAL` from an unsupported opcode. The selection decision +
  types are cfg-free (truth-table tested on every host); the real probe is Linux + `io_uring`-feature
  gated (validated on a real kernel by the CI io_uring datapath job). Adds `io-uring` as a direct
  optional Linux dependency (already present transitively via `tokio-uring`).
- Rolling-upgrade orchestration state machine (issue #392 Phase 3): `ironcache-repl`'s new
  `upgrade_plan` module adds `upgrade_step`, the pure next-step decision of the clustered RPO=0
  rolling upgrade, in the same shape as the rebalance controller's `apply_step`. It encodes the
  #392 sequence -- upgrade the in-sync REPLICAS first (one at a time, waiting for each to re-sync),
  then PROMOTE an upgraded in-sync replica (consuming the `safe_to_promote` guardrail), then upgrade
  the demoted OLD PRIMARY last -- and never emits a promotion while replicas remain, so the primary
  is always upgraded last. It is derived purely from committed state + driver verdicts (so a driver
  restart re-derives the step and RESUMES, holding no checkpoint), which makes the sequence
  truth-table unit-tested rather than needing a live cluster; the binary swap + the raft
  `PromoteReplica` commit are the clustered driver's job.
- io_uring fixed-buffer group pool bookkeeping (issue #284 substrate): `ironcache-runtime`'s new
  `buffer_pool` module is the pure per-shard free/outstanding ledger the registered-buffer fast path
  is built on (IOURING_DATAPATH.md). `BufferPool` hands out and reclaims buffer ids over one fixed
  slab and computes each buffer's slab offset, enforcing the invariants the ring depends on: an
  outstanding buffer is never re-issued (no aliasing of a live kernel read), a non-outstanding buffer
  cannot be released (no double-free), exhaustion yields `None` (never a reused live buffer), and the
  id->offset arithmetic is exact. It also carries the read back-pressure rule (`can_rearm`): with the
  fixed slab drained the shard defers re-arming recv rather than allocating, so a burst cannot blow
  the memory bound. It owns no memory and makes no syscall and has no `unsafe`, so the dangerous
  bookkeeping is validated on any host (cargo test + a HashSet oracle); the `io_uring_register_buffers`
  of the slab is the thin Linux layer built on it.
- Rolling-upgrade promotion gate (issue #392 guardrail): `ironcache-repl`'s new `safe_to_promote`
  composes the two safety guardrails the clustered rolling upgrade names into one pure verdict
  (`PromotionSafety`): QUORUM (the config-plane raft must have a majority to COMMIT the
  `PromoteReplica` fence, checked first) and the LAG GATE (the candidate replica must be in sync via
  the existing `replica_is_in_sync`, so the synchronous committed fence loses no acknowledged write,
  RPO=0). It refuses to promote a lagging or down-link candidate, and defers when quorum is absent.
  Pure + deterministic, so the guardrail is truth-table unit-tested rather than needing a live
  cluster; the surrounding orchestration + the raft commit are the clustered layer.
- systemd socket-activation protocol parser (issue #389 Phase 2a): `ironcache-runtime`'s new
  `listen_fds` module parses the `sd_listen_fds` environment (`LISTEN_PID` / `LISTEN_FDS` /
  `LISTEN_FDNAMES`) into a typed list of inherited listening fds, or a typed rejection. This is the
  pure gate that decides whether to ADOPT an inherited listen socket vs self-bind, where the dangerous
  bugs live: adopting fds meant for a DIFFERENT pid, an off-by-one on the `SD_LISTEN_FDS_START` (= 3)
  numbering, or a name->fd mis-map that would bind the RESP listener to the replication socket. It is
  fail-closed (a foreign/malformed environment never yields a live fd) and, by taking `self_pid` as a
  parameter rather than calling `getpid()`, is deterministic and fully unit-tested against the
  documented systemd protocol on any host. The raw-fd adoption itself (`TcpListener::from_raw_fd`) is
  a thin Linux-only layer downstream, a tracked follow-up.
- Console image publishing (issue #363): the release + image pipelines now also build and publish the
  console. On a `v*` tag, `image.yml` builds + pushes `ghcr.io/elares/ironcache-console` (multi-arch,
  provenance + SBOM) in a SEPARATE `publish-console` job so a console-image problem can never affect
  the cache image, and `release.yml` / `rolling-release.yml` ship a `ironcache-console-<ver>-<plat>.tar.gz`
  binary as an additive asset (the existing `ironcache-*` upload/publish/SHA256SUMS globs pick it up).
  `deploy-lint` gains an `actionlint` job (workflow syntax + shellcheck of every `run:` block), the
  only PR-CI validation available for these tag-triggered workflows. (The console image the Helm/k8s/
  compose manifests reference is now produced by the pipeline.)
- Console HA readiness (issue #363): a boot WARNING when the console runs embedded (per-replica,
  in-memory) history on a non-loopback bind, since behind a load balancer each replica would then show
  a different `/api/timeseries` window (the fix is a shared `prometheus_url`); the console is otherwise
  already stateless (header-token auth, independently-polled topology, per-replica `/livez` + `/readyz`
  probes) and safe to run as N replicas behind an LB. DEPLOY.md documents the stateless-behind-a-load-
  balancer HA topology.
- Console packaging (issue #363): a container image (`Dockerfile.console`, the same static-musl,
  distroless/nonroot recipe as the cache image) plus reference deployment artifacts for the stateless
  console: an optional Helm Deployment + Service + PDB (`console.enabled=true`), a raw
  `deploy/k8s/ironcache-console.yaml`, and a `deploy/compose/docker-compose.console.yml` overlay (two
  replicas behind an nginx LB). A new `deploy-lint` CI workflow validates all of it on every PR that
  touches it (`helm lint` + `kubeconform` on the rendered chart and raw manifests, `hadolint` on both
  Dockerfiles, `docker compose config` on the compose files), so the manifests cannot silently rot.
  DEPLOY.md documents deploying the console in each form. (The tag-triggered release/image-publish
  entry that BUILDS the console image is a tracked follow-up.)
- Reference least-privilege console aclfile (issue #367): `deploy/aclfile.console.example` ships two
  scoped IronCache ACL users the console authenticates as when it dials nodes: `console_monitor`
  (read-only, exactly the poll loop's PING/INFO/CLIENT LIST, no key access, no mutation) and
  `console_admin` (the management surface: CONFIG GET/SET, the CLUSTER mutators, INFO, SAVE, key CRUD)
  with the destructive `@dangerous` tail (FLUSHALL, FLUSHDB, SHUTDOWN, KEYS, SWAPDB, DEBUG, MIGRATE,
  the destructive CLUSTER slot ops, ...) left DENIED, granted per-subcommand where the command supports
  it (so a whole-command grant cannot silently re-open a destructive sibling verb), and NOT granted ACL
  by default (a bare `+acl` would let the scoped admin `ACL SETUSER` itself to `+@all`). The rules are
  grounded in the console's ACTUAL RESP command inventory, and a new
  integration test loads the shipped file byte-for-byte into a real server and asserts the enforcement
  over the wire (each user can do exactly what the console needs and nothing more), so the reference
  file is an EXECUTABLE acceptance, not just documentation. Only the account-specific Terraform/secret
  provisioning is out of scope for the repo. DEPLOY.md documents the pattern.
- Dash table cache-mode segment-local eviction (issue #285 stage 2, DASHTABLE.md): `ironcache-dashtable`
  gains `insert_cache`, which on a full segment EVICTS the coldest slot IN THAT SEGMENT (O(`SEGMENT_CAP`)
  = O(1)) instead of splitting, so the standalone table now models the (b) lever of #285 (O(1)
  segment-local eviction, no table-wide scan, no per-key side state). The victim is the slot minimizing
  the deterministic total order `(freq, scan_hash, key)` -- the SAME freq-in-object order the store's
  `refill_evict_pool` uses (EVICTION.md, ADR-0003) -- so a model test asserts the standalone table
  evicts the exact victim the store would. `with_directory_bits` pre-sizes the segment array for a known
  working set. Still standalone (not wired into the store, stage 3) and safe/`miri`-clean; the memory /
  throughput WIN vs DragonflyDB is the Linux head-to-head (stage 4), but the victim QUALITY is now
  proven on any host.
- `DUMP` / `RESTORE` (issue #129, KEYSPACE.md): the Redis/Valkey-compatible value serialization blob.
  `DUMP key` emits an opaque byte string (`<type><rdb-encoded-value> || rdb_version[2] || crc64[8]`);
  `RESTORE key ttl blob [REPLACE|ABSTTL|IDLETIME n|FREQ n]` recreates the value from one. The blob
  INTEROPERATES with a real `redis-server` (the differential oracle, #97) both directions: a blob
  IronCache emits, redis RESTOREs to the same value, and vice versa. The checksum is CRC-64/Jones (the
  Redis polynomial), validated against its published check value; RESTORE decodes the raw, integer
  (`INT8`/`INT16`/`INT32`), and LZF-compressed string encodings redis can emit, and rejects a too-new
  version or a bad checksum fail-closed (byte-exact `BUSYKEY` / `DUMP payload ...` errors). Scope is the
  STRING type; because a HyperLogLog is stored AS a string, this gives HLL DUMP/RESTORE byte-interop for
  free (issue #242 part 2: an HLL DUMPed here RESTOREs + PFCOUNTs identically on redis, asserted by a new
  cross-server round trip in the differential test). Other value types are a tracked follow-up.
- `ironcache upgrade --to <version|latest>` (issue #394, completes it): the "easy upgrade" UX over the
  #394 fetch core. `--to 2026.0701.1` (or `--to latest`) resolves THIS host's release asset from GitHub
  (`--repo` overrides the default `ELares/IronCache`), then downloads / verifies / extracts / installs
  it via the same path as `--from-url`. The platform asset is chosen at compile time via `cfg!` (the
  four `linux-{amd64,arm64}-{musl,glibc}` targets release.yml ships; a platform with no asset is a clean
  error before any network). `latest` follows GitHub's `releases/latest` redirect (curl `--write-out
  %{url_effective}`) to read the newest rolling tag, so there is no API token, no JSON, and still no new
  dependency. `--binary`, `--from-url`, and `--to` are mutually exclusive (exactly one source).
- `ironcache upgrade` HTTPS auto-fetch (issue #394): `ironcache upgrade --from-url <tarball-url>
  --sums-url <sums-url>` downloads a release tarball + its `SHA256SUMS` over HTTPS, verifies the
  tarball against the manifest, extracts the `ironcache` binary, and installs it through the SAME
  verified / SAVE-first / write-freeze / health-gated / auto-rollback flow as the local `--binary`
  path (which stays the default; exactly one source is required). The fetch reuses the SYSTEM `curl`
  (TLS against the OS trust store, redirect-following, https-only, byte + time bounds) and `tar` as
  BOUNDED subprocesses through the same `run_bounded` seam the version probe uses, so it adds NO new
  Rust dependency (the static + musl + cargo-deny posture, ADR-0017). The authenticity-relevant check
  is the tarball's sha256 against the published `SHA256SUMS`; that trust is forwarded to the standard
  binary-level verify. (The minisign signature over `SHA256SUMS` will gate the fetch once #386 lands.)
- HyperLogLog PFDEBUG introspection (issue #242, part 3): `PFDEBUG GETREG|ENCODING|TODENSE key`,
  the HLL-internals debug verbs the Redis test suite uses. GETREG returns all 16384 register
  values as an integer array (decoded from either encoding); ENCODING returns `sparse` or
  `dense`; TODENSE converts a sparse HLL to dense in place (one-way), preserving every logical
  register and leaving an already-dense HLL untouched. The key is `args[2]`, routed to its owner
  shard like `OBJECT ENCODING` (the `ObjectArg2` key spec). Categorized like Redis PFDEBUG:
  `@write @hyperloglog @admin @slow @dangerous`, so a `-@admin`/`-@dangerous` user is denied it.
  `PFSELFTEST` (a heavy fixed self-test) is intentionally not implemented.
- HyperLogLog sparse encoding (issue #242, part 1): a fresh HLL is now created SPARSE (18
  bytes: the `HYLL` header + one XZERO(16384) opcode, byte-identical to a redis-server fresh
  HLL) instead of the 12304-byte dense object, so a low-cardinality HLL (the common case: a
  per-page unique-visitor counter) costs tens of bytes, not 12 KB. PFADD keeps the HLL
  sparse via a canonical re-encode of the logical registers and PROMOTES it one-way to dense
  only when a register would exceed the sparse VAL cap of 32 or the opcode stream would
  exceed `hll-sparse-max-bytes` (~3000, the Redis default). PFCOUNT, PFMERGE, and the
  cross-shard coordinator all read sparse sources through the same logical-register view, so
  the estimate is identical whatever the encoding; PFMERGE also WRITES the smallest valid
  result (sparse when the merged cardinality fits, else dense), in both the single-shard and
  cross-shard paths, so a merge of low-cardinality HLLs stays compact. The opcode geometry (ZERO/XZERO/VAL run
  maxima and byte widths, the value cap) is pinned to the Redis source and covered by a
  golden-vector test plus a sparse->dense promotion model test that asserts the registers
  are preserved across the flip. DUMP/RESTORE byte-interop and the PFDEBUG/PFSELFTEST verbs
  remain deferred (they need the DUMP/RESTORE command and the differential oracle #97).
- Console rebalance-APPLY rail (issue #361, over engine #371): a `POST /api/cluster/rebalance` action
  + an "Arm rebalance" button on the cluster view that issues `CLUSTER REBALANCE APPLY` to arm the
  planned migrations (the engine drives the HA-6 copy; it does not flip ownership, so it cannot lose a
  write). It is admin-tier + audit-logged like the other mutating actions, and requires a typed
  destructive confirmation (`{"confirm":"REBALANCE"}` / typing `REBALANCE` in the UI) so a stray or
  replayed POST cannot start moving slots. With the existing add/remove-node (#451) + failover (#450)
  actions and the rebalance dry-run (#445), the console now lets an operator inspect a plan and then
  trigger a rebalance/failover from the UI with confirmation + audit -- #361's acceptance.
- `CLUSTER REBALANCE APPLY` (issue #371, REBALANCE_APPLY.md): the operator command that ARMS a planned
  rebalance. In raft mode it proposes, per planned move (`SlotMap::rebalance_moves`, up to a per-call
  cap), a committed `SETSLOT MIGRATING <dest>` on the source + `SETSLOT IMPORTING <src>` on the
  destination -- which drives HA-6's `run_import_control` to auto-copy the slot's keys + tail to the
  destination. It does NOT propose the ownership flip: the operator finalizes each slot with
  `CLUSTER SETSLOT <slot> NODE <dest>` once `CLUSTER COUNTKEYSINSLOT` shows the destination caught up
  (an automatic flip, gated on the destination being safely in-sync, is a tracked follow-up), so APPLY
  never races a last-moment source write against the flip. Idempotent + resumable: each `SETSLOT`
  apply is idempotent, re-running skips already-migrating slots and arms the next batch, and an
  already-balanced cluster arms nothing. `REBALANCE` is admin + dangerous-tier (pre-gated in #444), so
  a non-admin cannot trigger it; the `DRYRUN` / default form stays the read-only planner.
- `apply_actions` + `SetSlotAction` (issue #371, REBALANCE_APPLY.md): the pure mapping from an
  `ApplyStep` decision to the concrete committed `CLUSTER SETSLOT` proposals the rebalance-APPLY driver
  issues through the raft path. `StartMigration` -> both the source-side `MIGRATING <dest>` and the
  destination-side `IMPORTING <src>` (which arms HA-6's auto-copy); `Commit` -> the `NODE <dest>`
  ownership flip; `AwaitCopy`/`Done` -> nothing. Keeping this mapping pure (and the raft I/O in the
  driver) makes the driver's proposal set unit-testable without a quorum.
- `apply_step` + `ApplyStep` (issue #371, REBALANCE_APPLY.md): the pure decision core of the
  rebalance-APPLY controller. Given the authoritative committed state (has the owner flipped to the
  destination? is a migration in flight?) and the driver's caught-up verdict, it returns the next
  committed step for one `SlotMove`: `StartMigration` (propose committed `SETSLOT MIGRATING`/
  `IMPORTING`, then HA-6 auto-copies the slot's data + tail), `AwaitCopy` (not yet caught up, keep
  polling), `Commit` (safely caught up, propose the `SETSLOT NODE` flip), or `Done`. The
  data-safety judgement of WHEN the destination is safely caught up (the import in-sync on the
  source's offset per ADR-0026, not just `COUNTKEYSINSLOT` parity) is deliberately left to the driver
  where the live import state lives; this function is the pure state transition. Because every input
  is read fresh from the committed map + the live import state, the controller needs no durable
  checkpoint and RESUMES correctly after a crash. The cross-node copy itself is the existing HA-6
  slot-import (not a new transport).
- `SlotMap::rebalance_moves` (issue #371, REBALANCE_APPLY.md slice 1): the pure planner that turns
  `rebalance_plan`'s per-node targets into a concrete ordered `{slot, src, dst}` move list the APPLY
  driver will drive one at a time. Donors (over target) shed their lowest-numbered surplus slots to
  receivers (under target) in node order; conservation-preserving (it relocates surplus, never creates
  or drops a slot), deterministic (same map -> same moves), O(slots + nodes). Empty for a single node
  or a map already at the plan's exact targets. Pure + read-only; no cross-node dependency (the key
  transfer + controller are later slices).
- Design doc `docs/design/REBALANCE_APPLY.md` (issue #371, design-first): how to build the
  slot-moving `CLUSTER REBALANCE APPLY` driver that #444 deferred, now that the read side
  (`COUNTKEYSINSLOT` / `GETKEYSINSLOT`) is honest. Scopes the pure move planner (per-node deltas to
  concrete `{slot, src, dst}` moves), and the load-bearing decision: use an INTERNAL self-consistent
  transfer encoding for resharding (round-trip-testable on macOS, reusing the persistence `KvObj`
  encoders) rather than blocking on the ORACLE-GATED Redis-compatible `DUMP` / `RESTORE` (#129 / #242).
  Details the per-slot controller (committed `SETSLOT MIGRATING`/`IMPORTING` -> drain via
  `GETKEYSINSLOT` + bus ship + idempotent restore -> `SETSLOT NODE`), its safety (no data loss: the
  key lands on the destination before the source deletes it; no split ownership: the epoch fence), and
  a macOS-testable staged plan (a two-node loopback cluster, no external oracle).
- `CLUSTER COUNTKEYSINSLOT` / `GETKEYSINSLOT` are now HONEST in cluster mode (issue #371, slice 2 of
  SLOT_KEY_ENUMERATION.md): they were documented placeholders returning `0` / empty because a slot's
  keys span every internal shard (the client CRC16 slot and the FNV `owner_shard` are independent
  hashes). The serve loop now rewrites a cluster-mode slot-scan into an internal whole-keyspace verb
  and broadcasts it across all shards, summing the per-shard counts (like `DBSIZE`) or concatenating +
  truncating the per-shard key lists to `<count>` (like `KEYS`), reusing the tested
  `dispatch_remote_whole_keyspace` fan-out. The data hot path and the standalone deployment are
  untouched: the commands stay cluster-mode-only (standalone still returns `-ERR cluster support
  disabled`), there is no write-path index, and a malformed slot-scan falls through to the existing
  `CLUSTER` validation for the exact Redis error. This is the read-side foundation for the #371
  rebalance-APPLY driver (which drains a slot via paginated `GETKEYSINSLOT` + per-key move). An
  integration test over a real 4-shard cluster node proves the count/keys aggregate across shards (a
  home-shard-only answer would undercount).
- Per-shard slot-enumeration partials `count_keys_in_slot` / `keys_in_slot` (issue #371, slice 1 of
  SLOT_KEY_ENUMERATION.md): pure helpers over the `Keyspace` SCAN seam that count / collect (up to a
  bound) the live keys in one shard whose client cluster slot (`CRC16(hash_tag(key)) % 16384`, the
  `{hashtag}` rule) matches a target. On-demand scans (no write-path index), so they add ZERO cost to
  the data hot path and the standalone deployment; lazily-expired keys are skipped (matching what a
  client could read), and `keys_in_slot` is deterministic + short-circuits at the limit. These are
  the per-shard half of an honest `CLUSTER COUNTKEYSINSLOT` / `GETKEYSINSLOT`; the cross-shard
  coordinator wiring that sums/concatenates them is slice 2.
- Design doc `docs/design/SLOT_KEY_ENUMERATION.md` (issue #371, design-first): how to make
  `CLUSTER COUNTKEYSINSLOT` / `GETKEYSINSLOT` honest (they are placeholders returning `0`/empty
  today) as the read-side foundation for the rebalance-APPLY driver. Records WHY a slot's keys span
  every internal shard (the client CRC16 slot vs the FNV `owner_shard` are independent hashes), and
  chooses an on-demand cross-shard SCAN over the existing whole-keyspace fan-out instead of a
  write-path per-slot index, so the standalone hot path the perf gate measures stays byte-for-byte
  unchanged (the commands are cluster-mode-only, so the scan is unreachable in standalone). Stages
  the implementation and the #371 APPLY consumer (paginated `GETKEYSINSLOT` + per-key move).
- Console topology-churn harness now covers the slot-migration scenario (issue #368): a
  deterministic stable -> mid-migration -> committed-remap sequence over stub `/topology` servers
  asserts the console DETECTS an in-flight migration (`migration_in_progress` tracks
  false -> true -> false), the slot map stays coherent THROUGH the migration (the source still owns
  the slot until the move commits, so there is never a split-ownership window), the committed epoch
  never regresses, and the migrating slot carries its resolved peer. This was the one acceptance
  scenario the harness could not express until the engine reported migrations (#462) and the parser
  read them (#354); leader-change, epoch-bump, and node-down (graceful degradation) were already
  covered, so #368's churn matrix is now complete (and still does not depend on `ironcache-sim`).
- Console cluster overview now rolls up the replication topology (issue #357): the `/api/cluster`
  `cluster_topology` object gained a `replication` summary derived from the polled node's parsed
  `/topology` view (#354) -- `role`, one `{host, port, offset, lag}` entry per connected replica
  (N-replica, #365), `connected_replicas`, the worst-case `max_replica_lag` (the replication-health
  headline), the replica-side `master_host`/`master_port`/`master_link`, and `migrations_in_progress`
  (the count of slots actively migrating in/out of this node, the migration-progress view). This is
  the cache-specific replication picture Grafana cannot express, and it became real once the engine
  reported real per-replica endpoints + lag + N replicas (#365); before that the rollup would have
  been hardcoded placeholders. It is the polled node's authoritative view (a node knows its own
  replicas, not other nodes' replica sets); cross-node fan-out stays a multi-seed follow-up. The
  per-shard breakdown remains deferred (#362, multi-shard-only and near-useless on the `shards=1`
  prod box).
- Console consumes the full `/topology` replication + migration fidelity (issue #354): the
  topology parser was role-only and ignored the per-replica endpoints and the in-flight slot
  migrations the engine now reports (#365 N-replica, #354 migrations array). It now parses one
  `TopoReplica {host, port, offset, lag}` per connected replica, a replica's `master_host`/
  `master_port`/`master_link`, and one `TopoMigration {slot, state, peer_id, peer_host,
  peer_port}` per migrating slot, all additively (`#[serde(default)]`), so an OLDER engine that
  omits them still parses cleanly. The poll loop reads `ClusterTopology::migration_in_progress()`
  and refreshes topology FASTER while a resharding is in flight (`min(poll_interval, 1s)`,
  floored so it never hammers the engine), reverting to the steady cadence once the migration
  drains, so the console adopts the new slot owner promptly instead of waiting a full interval.
  The new fields flow through the `/api/cluster` REST surface automatically (serde-derived).
- The structured `/topology` read now reports in-flight slot migrations (issue #354 enabler):
  a new `migrations` array inside the `cluster` object, one entry per slot currently MIGRATING
  out of or IMPORTING into this node, each carrying `{slot, state, peer_id, peer_host,
  peer_port}` (the `-ASK`/`-MOVED` peer endpoint resolved from the slot map). The console can
  now detect a resharding in progress and refresh topology faster instead of polling on a fixed
  cadence. Empty (`[]`) in standalone and whenever nothing is migrating, so the steady-state
  document is byte-unchanged. PERF: the renderer scans the 16384 slots with a relaxed-acquire
  atomic load per slot (the same `migration_state` pre-check the hot `owns()` path uses) and
  takes the node lock ONLY for the few actively-migrating slots, on the rare cold `/topology`
  read; the data hot path and the all-static default answer are untouched.
- Multi-replica status model (issue #365, the N-replica structural piece): the primary's
  replication status cell tracked ONE replica (single `connected_slaves`/`slave_offset`/
  `slave_id` atomics), so when the transport served two replicas concurrently (one task
  each) they CLOBBERED each other to one. The cell now holds a per-`NodeId` list of
  `ReplicaState { node_id, acked }` behind the same cold-path lock as `master_endpoint`;
  each replica's serve task UPSERTs its own entry at attach + ack (monotonic) and removes
  it on disconnect, so N replicas are tracked independently. `INFO # Replication`,
  `/topology`, and `connected_slaves` now render one `slaveN:` line per real replica with
  its own resolved endpoint + offset + lag, instead of one clobbered line. Scoped HA-6
  imports are no longer counted as connected replicas (more correct). DATA-SAFETY: the
  list is REPORTING-only; the ADR-0026 in-sync quorum is the separate `InSyncReplicas`
  counter, untouched, and the full-sync/resume decision is unchanged. The lock is taken
  only on the repl cadence + the rare INFO/topology read, off the data hot path (no
  `bytes_per_key`/qps impact).
- The structured `/topology` read now reports real replication (issue #365, extending
  stages 1-3 to the console-facing surface): the `replication` object was a hardcoded
  `{"role":"master"}` and is now built from the live status cell, threaded into
  `TopologyHandle`. A REPLICA reports `{"role":"replica","master_host","master_port",
  "master_link"}`; a MASTER reports `{"role":"master","replicas":[...]}` with each
  connected replica's RESOLVED endpoint + offset + lag (0 or 1 in the single-replica
  model today, resolved by the same `node_id_from_announce` slot-map reverse lookup as
  INFO). Standalone keeps the byte-compatible `{"role":"master"}`. Additive +
  backward-compatible: the console's `/topology` parser tolerates unknown fields, so it
  keeps working until its parser is extended to consume them. CLUSTER SHARDS cross-node
  replica state and the N-replica model remain.
- `INFO # Replication` now reports the replica's REAL endpoint (issue #365, stage 3,
  the visible payoff over stages 1-2 #457/#458): the `slaveN:` line resolves
  `ip`/`port` from the replica's captured `NodeId` via the slot map
  (`node_id_from_announce(member.id) == NodeId`, the same reverse lookup the
  leader-hint resolution uses) instead of the long-standing `ip=,port=0` placeholder.
  Resolution is O(members) on the rare INFO read (off the data path). Falls back to
  the placeholder when standalone (no cluster), the id is unset, or the replica is not
  yet a member; the offset and lag (the load-bearing fields) were already real.
  CLUSTER SHARDS / `/topology` per-replica detail and the multi-replica model remain.
- Primary captures the connected replica's advertised id (issue #365, stage 2 of
  REPL_FIDELITY.md, building on stage 1's #457): `read_attach_handshake` now returns
  the replica's `NodeId` from its `REPLCONF`, and the primary records it in the status
  cell (`ReplNodeStatus::set_replica_id`, a lock-free `AtomicU64` like the offsets;
  surfaced in `ReplStatusSnapshot::slave_id`, cleared on disconnect) ONLY for a PLAIN
  attach, never a scoped HA-6 import (`slot_filter` is `Some`), since an importer is a
  transient slot data-copy, not an INFO `slaveN`. DATA-SAFETY: reporting-only; the
  captured id never affects the full-sync/resume decision or the ADR-0026 in-sync gate
  (those key off `ack`/`resume_token`/`slot_filter`, never the id). Stage 3 (resolve
  the id to the replica's real `ip`/`port` + report per-replica offset/lag in INFO /
  CLUSTER SHARDS / `/topology`) remains.
- Replicas now advertise their identity in the replication handshake (issue #365,
  stage 1 of REPL_FIDELITY.md): the attach `REPLCONF` carries
  `node_id_from_announce(self_announce_id)` (the replica's own `NodeId`, the first 16
  hex of its 40-hex id) instead of the prior `0` placeholder. This is the
  backward-compatible foundation that lets a primary later resolve a replica's REAL
  advertised endpoint (today INFO reports `ip=,port=0` because the primary never
  learned the replica's identity). DATA-SAFETY: `node` is advisory, so an older
  primary ignores it and the replica's sync keys off `ack`/`resume_token`, never
  `node`; the full-sync/resume and the ADR-0026 in-sync gate are byte-unchanged. The
  computation is a pure, unit-tested `replica_handshake_node_id` (verified to equal
  what the primary re-derives for the same id, the resolution invariant). The
  primary-side capture + per-replica reporting are stages 2-3.
- Design doc `docs/design/REPL_FIDELITY.md` scoping the per-replica replication
  fidelity remainder of issue #365 (the structured `/topology` read core landed in
  #439). Fact-checked against the source: the production replica handshake sends
  `Frame::ReplConf { node: 0 }` (an advisory placeholder, `replica_attach.rs:1270`),
  so the primary never learns a replica's identity or endpoint, and `ReplNodeStatus`
  models a single replica, which is why INFO reports `ip=,port=0` and a hardcoded
  peer offset. The doc establishes that resolution is clean once the id is real
  (`slot_id(NodeId) = format!("{:040x}", id.0)` is exactly reversible, so a real
  `NodeId` resolves to a `SlotMap` endpoint in O(members)), and stages the work as
  three observability-only PRs (advertise identity, capture per replica, report per
  replica) with an explicit data-safety boundary: it must not touch the
  full-sync/resume or the ADR-0026 in-sync gate. Design-first per the project's big
  engine-change discipline.
- Console multi-seed failover socket harness (issue #368, extending #354/#447): the
  poll loop's per-tick failover acquisition is extracted into a testable
  `acquire_failover_topology` (the run loop is now a thin driver over it), and a
  controllable fake RESP node (it answers the exact `acquire_node` sequence
  PING/INFO/SLOWLOG/CLIENT-LIST on one connection; "down" is a bound-then-dropped
  loopback port) drives the REAL acquire path over real sockets. New integration tests
  assert the resilience #447 added end to end: failover skips a down first seed and
  publishes the reachable one, all-seeds-down publishes a degraded (unreachable but
  node-listed) view rather than nothing, no seeds yields `None`, and a single healthy
  seed parses its INFO. Previously only the pure `pick_published_seed` policy was
  unit-tested. The RESP-node fault scenarios round out #368's `/topology` churn slice.
- Console slot-migration / FLIP action (issue #361, the online-migration control):
  `POST /api/cluster/setslot` drives `CLUSTER SETSLOT <slot> {NODE|MIGRATING|IMPORTING}
  <node-id>` or `<slot> STABLE`, with a "Migrate slot" card (slot + action select +
  node-id) in the Cluster view. DESTRUCTIVE: a pure `build_setslot_args` validates the
  whole rail (slot in 0..=16383, the action allow-list, a `node_id` required for every
  action except STABLE, and `confirm` echoing the slot number) into the RESP argv before
  any node call, so an out-of-range slot / unknown action / missing target / stray POST
  is a clean `400`; the engine commits the transition through the leader and is the
  authority on node existence. Admin-tier write + audit-logged; CSP posture preserved.
  This rounds out #361's cluster-management actions (failover + add/remove node +
  migration FLIP); step-up re-auth, off-box audit, and the rebalance-apply driver remain.
- Console add/remove node actions (issue #361, completing the "add/remove a node from
  the UI" acceptance): `POST /api/cluster/meet` (`CLUSTER MEET host port`, additive, no
  confirmation per the issue's scope) and `POST /api/cluster/forget` (`CLUSTER FORGET
  node-id`, DESTRUCTIVE), with "Add node" and "Remove node" cards in the Cluster view.
  FORGET uses the "type the target to confirm" rail: `confirm` must ECHO the exact
  `node_id` (the SPA makes the operator type the id), so a stray POST cannot forget the
  wrong node; the engine still refuses forgetting self / an unknown id. MEET validates a
  non-empty CRLF-free host and a non-zero port client-side, then lets the engine be the
  address authority. Both are Admin-tier writes (fail-closed) routed through the leader
  in raft mode and audit-logged; the CSP posture holds. The migration FLIP (`SETSLOT`)
  and the rebalance-apply driver remain.
- Console cluster FAILOVER action (issue #361, the first MUTATING cluster action):
  `POST /api/cluster/failover` issues a bare `CLUSTER FAILOVER` to the configured
  node (in raft mode the engine proposes a committed `PromoteReplica` of this node's
  slots through the leader, #443), with a Cluster-view "Failover" card. SAFE BY
  ENGINE CONSTRUCTION: the engine refuses it unless this node is an in-sync replica
  (the exact promotion gate the automatic path uses, ADR-0026) and rejects
  `FORCE`/`TAKEOVER`, so the console cannot bypass the data-safety gate; a refused
  failover surfaces the node's verbatim reason as a `502`. DESTRUCTIVE-CONFIRMATION:
  the request body must carry `{"confirm":"FAILOVER"}` (and the SPA makes the operator
  type the token) or it is a `400`, so a stray / replayed POST can never trigger a
  promotion. Admin-tier (a write, fail-closed) and audit-logged by the HTTP layer.
  The CSP posture holds (button wired with `addEventListener`, no inline handler, the
  token sent only as the `Authorization` header). The rebalance-apply driver,
  add/remove-node, and migration FLIP actions remain.
- Console topology-correctness-under-churn harness + coherence guard (issue #368):
  a new `slot_ranges_are_disjoint` checks that a discovered `/topology` slot map has
  no slot under two owners (the epic's "central hazard"); `fetch_cluster_topology`
  now runs it and logs a loud warning if the engine ever serves a split-ownership
  map (the committed-epoch fence should make that impossible), surfacing the
  incoherence instead of silently rendering a lie. A deterministic harness drives the
  real fetch+parse path against controllable stub `/topology` servers through a churn
  sequence (standalone, a two-node split at epoch 7 with leader 1, an epoch-8 remap
  with leader 2) and asserts the console never adopts a split-ownership map and never
  regresses the committed epoch; plus a node-down case (a closed port degrades to a
  typed error, never a panic or a fabricated topology) and a split-map case (returned
  but flagged incoherent).
- Console topology-staleness banner (issue #354): `GET /api/cluster` now reports
  `topology_age_seconds` (`now - last_poll_unixtime`, computed server-side and
  saturating so a poll stamped a hair ahead of the request clock reads `0`), and the
  dashboard raises a global banner ("Topology data is Ns old; the console poll may be
  stuck. Do not treat this view as live.") once the age exceeds four poll cycles. The
  banner is global (shows on every tab, so an operator sees it before acting on the
  Cluster view) and yields to the existing "could not reach the console API" banner
  (a browser-to-console outage is the more severe signal). This closes the gap where
  a stuck poll loop would show old topology as if it were live.
- Console multi-seed poll failover (issue #354): the node poll loop now tries the
  configured seeds IN ORDER each tick and publishes the first one that yields a
  reachable node, instead of only ever polling `seeds.first()`. It short-circuits
  (a healthy first seed still costs exactly one acquire), and if every seed is
  unreachable it keeps the last attempt's degraded view so the UI still shows an
  error topology and `/readyz` stays not-ready. The publish policy is a pure,
  unit-tested `pick_published_seed` (first reachable, else last, `None` only with no
  seeds), which the loop calls so behaviour and spec cannot drift. A single-seed
  deployment is unchanged. The staleness banner and migration-aware refresh remain.
- Console rebalance-plan SPA panel (issue #361, the UI over the #445 endpoint):
  the Cluster view now carries an admin "Rebalance plan" card with a "Load plan"
  button that fetches `GET /api/cluster/rebalance-plan` and renders the per-node
  table (node, current, target, signed move) plus a rollup summary
  (`N slots to move`, or `Balanced`). Loaded on the button (an explicit operator
  action, one `CLUSTER` command per click), NOT on every Cluster-tab visit. The
  panel keeps the strict-CSP posture: every value reaches the DOM via
  `textContent`/`createElement` (no `innerHTML`), the button is wired with
  `addEventListener` (no inline handler), and the admin token is sent only as the
  `Authorization` header (a 401/403 renders a sign-in/insufficient-privileges note).
  Replication and shards stay honest gated empty-states. The mutating apply/failover
  actions remain.
- Console rebalance dry-run plan (issue #361, the management dry-run rail over
  engine #444): `GET /api/cluster/rebalance-plan` issues `CLUSTER REBALANCE DRYRUN`
  to the configured node and renders the per-node slot-balance plan as typed JSON
  (`{ok, dry_run, balanced, total_slots_to_move, targets:[{node, current_slots,
  target_slots, slots_to_move}]}`), so an operator sees the slot diff BEFORE any
  apply. READ-ONLY (it is a GET, the engine mutates nothing and refuses APPLY) but
  Admin-tier (a privileged cluster-management action, gated server-side via
  `ADMIN_READ_ROUTES`). The reply parser is pure and total: a non-array reply or a
  row missing a field maps to a `502`, and per-node fields are read by key (no field
  order assumed). `total_slots_to_move` counts the slots that change owner (the sum
  of the positive deltas, equal to the absolute negative sum by conservation).
  Documented in the OpenAPI (`RebalancePlanResponse`). The SPA panel and the
  mutating apply/failover actions remain.
- `CLUSTER REBALANCE [DRYRUN]` slot-balance planner (issue #371, the rebalance
  half): reports, for every known node, the slots it owns now, the balanced target
  (the assigned slots spread as evenly as possible across the members), and the
  signed `slots_to_move` (negative sheds, positive receives). The planner is PURE
  and READ-ONLY (it mutates nothing); `SlotMap::rebalance_plan` runs in O(slots +
  nodes) and its targets sum to the total assigned slots, so balancing moves slots
  without ever creating or dropping one (conservation-preserving). The slot-moving
  APPLY driver is a tracked follow-up, so `APPLY` is refused (rather than silently
  dry-running) and an unknown mode is the canonical syntax error. A single-node /
  non-cluster node reports one trivially balanced entry (zero moves), matching the
  other single-node `CLUSTER` projections. ACL: admin/dangerous-tier now, so the
  future APPLY needs no reclassification.
- Operator-triggered `CLUSTER FAILOVER` (issue #371, the failover half): a bare
  `CLUSTER FAILOVER` on an IN-SYNC replica now proposes a committed
  `ConfigCmd::PromoteReplica` through the leader (the same raft path every other
  cluster mutator uses), promoting this node to owner of the slots it replicates;
  the committed promotion atomically transfers ownership and bumps the config epoch
  (the split-brain fence). DATA-SAFETY: it is refused unless this node passes the
  EXACT in-sync gate the automatic promotion uses (`is_in_sync` within
  `replica_max_lag`, ADR-0026), so a manual failover can never promote a node the
  automatic path would not, and a stale replica is never promoted (which would lose
  committed writes). `FORCE` / `TAKEOVER` (which would bypass the in-sync and
  consensus safety) are refused. On a non-raft single node `CLUSTER FAILOVER` stays
  not-supported (no replicas). With the `CLUSTER REBALANCE` dry-run planner (above)
  now landed, the remaining #371 piece is the slot-moving APPLY driver.
- Console cluster aggregation: cache-specific cluster snapshot (issue #357, core):
  `GET /api/cluster` now carries the cluster-wide `hit_ratio` over the aggregate
  totals plus a `cluster_topology` object rolled up from the discovered structured
  topology (#354/#365): the committed config epoch, member count, the
  slot-ownership rollup (assigned-slot total + distinct owner count), and the raft
  consensus state. This is the cache-specific cluster view the console exists for
  (the non-goal fence: Grafana cannot express the committed-epoch slot map or the
  raft topology), distinct from the generic INFO totals. Coherent single-node values
  in standalone mode; `cluster_topology` is null when `/topology` discovery is not
  configured. The per-shard breakdown (multi-shard-only) and the cluster-wide
  replication-lag rollup (needs the #365 repl-fidelity follow-up) remain.
- Console embedded ring-buffer history (issue #370): in-memory trend history
  WITHOUT an external Prometheus, behind the SAME pluggable `HistorySource`
  interface as the Prometheus adapter (so it is swappable with no API change). The
  poll loop records each reachable node's headline `INFO` figures (memory, keys,
  clients, hits/misses, commands, evictions/expirations, mapped to the engine's
  `ironcache_*` metric names) into a bounded `(metric, node)` ring buffer each tick;
  `/api/timeseries` then serves trend panels from it. Memory is bounded TWO ways (a
  retention window in hours + a per-series point cap), the same `is_allowed_metric`
  allowlist guards queries, and a standalone/OSS deploy with no Prometheus now gets
  real short-window trends instead of empty panels. Enabled with
  `history_embedded_hours` / `IRONCACHE_CONSOLE_HISTORY_EMBEDDED_HOURS` (used only
  when `prometheus_url` is unset; Prometheus wins when both are configured).
- Console cluster discovery via the structured `/topology` endpoint (issue #354,
  core): the console now fetches the engine's `GET /topology` (#365) from a
  configured per-node HTTP admin URL (`node_http_url` /
  `IRONCACHE_CONSOLE_NODE_HTTP_URL`) and folds the typed cluster view (membership,
  slot-to-owner ranges bound to the committed epoch, raft leader/term/commit/voters)
  into the polled `Topology`, instead of parsing human-readable `CLUSTER NODES`/
  `SHARDS` text. Discovery is BEST-EFFORT (a fetch/parse miss leaves the cluster view
  absent and never affects node reachability) and works in STANDALONE mode (the
  engine's `/topology` returns a coherent single-node answer, so the console never
  blocks on a leader/epoch/slot-map that does not exist). The parser tolerates
  unknown future fields (the document is `schema_version`ed), so the per-replica
  endpoint/lag fidelity (#365 parts 3-4) and the multi-seed-failover / staleness-
  banner refinements are non-breaking follow-ups.
- Structured topology read endpoint `GET /topology` (issue #365, core): a versioned
  JSON document on the admin HTTP listener (alongside `/metrics` `/livez` `/readyz`)
  the console reads authoritative topology from (node identity + engine version,
  `cluster_mode`/`enabled`, membership, slot-to-owner map, committed epoch, and raft
  leader/term/commit/voters) WITHOUT parsing human-readable `CLUSTER NODES`/`SHARDS`
  text. It returns a COHERENT single-node answer in standalone mode (the node owns
  all 16384 slots at epoch 0 with itself as the only member), never an error, so the
  `cluster_enabled=false` production deployment still has a real topology read path.
  Read-only by construction (it only reads the live `SlotMap`/`RaftHandle` snapshots)
  and JSON is hand-rolled (no new dependency). The per-replica endpoint/offset/lag
  fidelity (#365 parts 3-4, which need the replication handshake + lag-model changes)
  is the documented follow-up; the `replication` object reports the node role for now.
- Per-shard `/metrics` labels (issue #362, the additive engine change for the
  console): the `/metrics` scrape now carries an `ironcache_shard_<name>{shard="i"}`
  series for every counter/gauge with per-shard (thread-per-core) meaning
  (connections, commands, evictions, expirations, keyspace hits/misses, connected
  clients, keyspace keys), so a console can render shard-level views. It is purely
  additive in a DISTINCT `ironcache_shard_*` namespace: the node-rollup families are
  byte-unchanged (no mixed-label double-count within a family), and the default path
  (no `--metrics-addr`) is byte-identical (the per-shard cells are read only at
  scrape time, off every command). Process-global gauges (uptime, allocator memory,
  raft) stay node-level, since they have no per-shard meaning.
- `ironcache-dashtable` crate: the standalone Dash-style extendible-hashing table,
  stage 1 of the #285 table rewrite (the algorithm core, validated in isolation
  with zero `unsafe` so `miri` is trivial). It implements the extendible directory
  (top-bit index, per-segment local depth), incremental segment SPLIT on overflow,
  directory DOUBLING when a split would exceed the global depth (a pointer-array
  copy, never a record rehash, so there is no power-of-two doubling trough), and the
  1-byte fingerprint that gates a lookup to skip non-matching slots. Pinned by a
  HashMap-oracle property test over a 30k-op deterministic insert/get/remove stream
  (forcing many splits + doublings) plus a 5k-key structural-growth test. The dense
  `unsafe` cache-line-packed layout, the bucketized/stash probing, and the
  feature-flagged store wiring + freq-in-object segment-local eviction are the
  later stages in `docs/design/DASHTABLE.md`; this crate is not yet wired into the
  store.
- HOTKEYS: the faithful Redis 8.6 hot-key tracking container (issue #428).
  `HOTKEYS START METRICS <count> [CPU] [NET] [COUNT k] [DURATION s] [SAMPLE ratio]
  [SLOTS ...]` begins a session that attributes per-command CPU microseconds and
  network bytes to the command's keys; `HOTKEYS GET` returns the session totals plus
  the top-K `by-cpu-time-us` / `by-net-bytes` lists (RESP3 map, RESP2 flat array, null
  when no session); `HOTKEYS STOP` halts but keeps the data; `HOTKEYS RESET` frees it.
  The top-K uses a bounded Space-Saving sketch (Metwally/Agrawal/El Abbadi 2005): O(1)
  amortized weighted update, O(cap) memory, no false negatives for a true heavy hitter.
  ACL `@admin`/`@slow`/`@dangerous`. The tracker is a node-level structure gated by ONE
  relaxed atomic when inactive, so the default deployment and the per-PR perf-gate
  (which run with tracking off) never touch the lock or the sketch; `SAMPLE ratio`
  further bounds the active cost via systematic sampling. CPU is measured as monotonic
  command-execution time (the same clock SLOWLOG/COMMANDSTATS use; no user/sys getrusage
  split). Single-shard-correct node-wide aggregation.
- CLIENT TRACKING REDIRECT, stage 4 (issue #409): `CLIENT TRACKING ON REDIRECT
  <client-id>` routes this connection's invalidations to a SECOND connection (the
  redirect target) instead of to itself. The target receives them as a Pub/Sub
  `message` on the well-known `__redis__:invalidate` channel (which it must
  `SUBSCRIBE`), so a RESP2 client (which has no push type) can be tracked: with a
  REDIRECT target, `CLIENT TRACKING ON` no longer requires RESP3. `REDIRECT 0` means
  no redirection; a non-zero target must be a live connection (else
  `The client ID you want redirect to does not exist`). `CLIENT TRACKINGINFO` reports
  the target id in its `redirect` field. NOLOOP still keys on the tracking client
  (the registrant), not the target. This completes CLIENT TRACKING (#409): default /
  BCAST / OPTIN / OPTOUT / REDIRECT are all supported. Single-shard-correct scope, as
  with the rest of tracking (the redirect target's subscription and the key's owner
  shard coincide when `shards == 1`).
- CLIENT TRACKING OPTIN/OPTOUT + CLIENT CACHING, stage 3 (issue #409):
  `CLIENT TRACKING ON OPTIN|OPTOUT` and `CLIENT CACHING YES|NO`. In OPTIN mode a
  read's keys are tracked only when the connection ran `CLIENT CACHING YES`
  immediately before; in OPTOUT mode every read is tracked except after
  `CLIENT CACHING NO`. The CACHING flag is one-shot (consumed by the next command).
  `CLIENT CACHING` is valid only in OPTIN/OPTOUT mode; OPTIN and OPTOUT are mutually
  exclusive and neither combines with BCAST. `CLIENT TRACKINGINFO` reports the
  `optin`/`optout` flags and the pending `caching-yes`/`caching-no` state. The
  no-tracking hot path is unchanged (the one-shot consume is a single `is_some`
  check when no flag is pending). `REDIRECT` remains the final staged follow-up.
- CLIENT TRACKING BCAST mode, stage 2 (issue #409): `CLIENT TRACKING ON BCAST
  [PREFIX prefix ...]` broadcast tracking. A BCAST connection does NOT register the
  keys it reads; instead its prefixes are registered once and EVERY changed key
  matching a prefix pushes an `["invalidate", [key]]` (sticky, not one-shot, unlike
  default mode). No `PREFIX` means the empty prefix (track all keys). `PREFIX`
  requires `BCAST`, and a client's prefixes may not overlap (one being a prefix of
  another is rejected). `CLIENT TRACKINGINFO` now reports the `bcast` flag and the
  prefix list; `FLUSHALL`/`FLUSHDB` flush BCAST clients too (keeping their prefix
  subscriptions). The prefix match is a linear scan over the registered prefixes
  (a radix tree is a documented refinement); the no-tracking hot path is unchanged.
  `OPTIN`/`OPTOUT`/`REDIRECT` remain staged follow-ups.
- CLIENT TRACKING / server-assisted client-side caching, stage 1 (issue #409):
  `CLIENT TRACKING ON|OFF [NOLOOP]` and `CLIENT TRACKINGINFO` (RESP3). A tracking
  connection's reads register their keys in the serving shard's tracking table;
  when another connection changes a tracked key, the tracking client receives a
  RESP3 `["invalidate", [key]]` push so it can drop its local cache, and
  `FLUSHALL`/`FLUSHDB` push the flush form (`["invalidate", nil]`, drop
  everything). `NOLOOP` suppresses the echo for a connection's own writes; an
  invalidation is one-shot (the client re-reads to be re-tracked). `ON` requires
  RESP3 (the `REDIRECT` target for RESP2 is a later stage); `OFF`/`RESET`/
  disconnect purge the connection from the table. The common no-tracking path is a
  single cheap gate per command (the table is never created until a tracking
  client reads), so a server with no tracking clients pays nothing. The
  `BCAST`/`OPTIN`/`OPTOUT`/`REDIRECT`/`PREFIX` options are rejected with a clear
  not-yet-supported error (staged follow-ups) rather than silently mis-moded, and
  this stage is single-shard-correct (the default deployment; cross-shard tracking
  is a documented follow-up).
- Observability command parity, part 1 (issue #413): `INFO COMMANDSTATS` and
  `INFO ERRORSTATS`. `INFO commandstats` (and `INFO all` / `everything`) now reports
  one `cmdstat_<cmd>:calls=N,usec=N,usec_per_call=N.NN,rejected_calls=N,failed_calls=N`
  line per command, and `INFO errorstats` one `errorstat_<CODE>:count=N` line per error
  reply code, matching the Redis field shapes go-redis / redis-py parse. The per-command
  tally is recorded on the serving shard off the already-encoded reply (no second
  dispatch); the timing read is shared with the SLOWLOG hook, and `CONFIG RESETSTAT`
  clears both tables. The default `INFO` omits these sections (Redis keeps the default
  reply small). `HOTKEYS` is the part-2 follow-up.
- Sharded Pub/Sub (issue #410): `SSUBSCRIBE` / `SUNSUBSCRIBE` / `SPUBLISH` plus the
  `PUBSUB SHARDCHANNELS` / `PUBSUB SHARDNUMSUB` introspection (Redis 7.0). Shard
  channels live in a namespace SEPARATE from regular channels: an `SPUBLISH` delivers
  only to `SSUBSCRIBE` subscribers (a `smessage` push) and never to a `SUBSCRIBE`
  subscriber, and vice versa, with each command's receiver count and `PUBSUB`
  introspection scoped to its own namespace. A RESP2 subscriber may issue the shard
  (un)subscribe control commands in subscribe mode (not `SPUBLISH`, like `PUBLISH`),
  and the `ssubscribe`/`sunsubscribe` confirmation count is the shard-channel count
  only (independent of the channels+patterns total). Because IronCache Pub/Sub is
  node-local (no cross-node bus), an `SPUBLISH` is already confined to the node, which
  is the sharded "no cluster-bus fan-out amplification" property at the node boundary;
  the cluster-mode channel-slot to owner-node redirect is a documented follow-up. The
  commands are `@pubsub` and serve-routed (no scripting/keyspace change). The full
  cross-shard delivery + introspection reuses the existing per-shard subscription
  substrate.
- DEBUG conformance subcommand subset (issue #411): the `DEBUG` container, scoped
  strictly to what the upstream Redis/Valkey TCL conformance suites drive their
  assertions through, so those suites can run against IronCache unmodified (which
  strengthens the byte-for-byte differential claim far more than the command's
  end-user value). `DEBUG OBJECT <key>` reports a status line carrying the value's
  internal `encoding` (aligned with the OBJECT ENCODING mapping, so it cannot drift
  from `OBJECT ENCODING`), plus `refcount` / `serializedlength` / `lru` fields; a
  missing key is `-ERR no such key`. `DEBUG SET-ACTIVE-EXPIRE 0|1` toggles the
  node's background active-expiry cycle (the `0` state makes the active reaper inert
  so only lazy reap-on-access removes a key, the deterministic-expiry contract the
  suites rely on); the flag lives in the per-node runtime overlay so the toggle
  reaches every shard's drain. `DEBUG SLEEP <seconds>` blocks the serving shard then
  returns OK; `DEBUG STRINGMATCH-LEN <pattern> <string>` runs the same glob matcher
  KEYS/SCAN use and returns 1/0; `DEBUG JMAP` and `DEBUG QUICKLIST-PACKED-THRESHOLD`
  are accepted no-ops (IronCache has no JVM heap or quicklist packed nodes). DEBUG is
  ACL-gated under `@admin` + `@dangerous`; an unimplemented subcommand fails loudly
  (unknown subcommand), never a silent OK.
- Native compare-and-set and bulk-TTL primitives (issue #412): the atomic
  operations that previously forced a Lua script or a `WATCH`/`MULTI`/`EXEC` round
  trip, now as single server-side verbs (no scripting runtime, reinforcing the
  Tier-4 Lua non-goal). `SET` gains the Redis 8.4 compare-and-set options `IFEQ
  value` (write only if the current value equals `value`; a missing key is NOT
  created) and `IFNE value` (write only if it differs; a missing key IS created),
  mutually exclusive with `NX`/`XX` and composing with `GET` and the expiration
  options; the compare reads the value in place (no copy on the CAS hot path).
  `DELIFEQ key value` is the Valkey 9.0 compare-and-delete (the lock-release /
  leader-key pattern: delete only if the value is still our own token), returning
  `1` on a match, `0` otherwise, `WRONGTYPE` on a non-string. `MSETEX numkeys key
  value [...] [NX|XX] [EX|PX|EXAT|PXAT|KEEPTTL]` is the Redis 8.4 atomic multi-key
  set with a shared expiration (it extends `MSET`/`MSETNX`): the `NX`/`XX` gate is
  evaluated over every key before any write (all-or-nothing, reply `1`/`0`). The
  `MSETEX` key spec extracts exactly the strided keys after the `numkeys` prefix,
  so every key is gated through the ACL key-pattern check (the Redis 8.6 MSETEX
  ACL-bypass fix) with a restricted-user test. The digest-compare `SET` options
  `IFDEQ`/`IFDNE` are a documented follow-up (they need Redis's internal value
  digest, not reproduced here).
- Command-surface completeness (issue #414): `LOLWUT` now returns a non-error
  bulk string with the server version (so health probes and clients that call it
  succeed), and `BITOP` gains the Redis 8.2 set-algebra operators `DIFF`, `DIFF1`,
  `ANDOR`, and `ONE` alongside the existing `AND`/`OR`/`XOR`/`NOT`. `DIFF`/`DIFF1`/
  `ANDOR` combine the first source against the bitwise OR of the rest (and require
  at least two source keys); `ONE` keeps a bit set only where it appears in exactly
  one source. The combine is O(L*k) for a result of length L over k sources, the
  same lower bound Redis pays, and is shared byte-for-byte with the cross-shard
  spanning path.
- `ironcache upgrade` now performs a verified (sha256), data-safe (SAVE-first),
  health-gated, auto-rolling-back binary self-update (issue #387). The operator
  supplies a new binary with `--binary` and a release `--sha256sums`; the command
  verifies the binary's SHA-256 against its manifest entry, sanity-checks the new
  binary runs and reports its version (under a subprocess timeout, since the new
  binary is untrusted), triggers a synchronous fsync'd `SAVE` and confirms
  `LASTSAVE` advanced so the in-memory working set survives the restart (warning
  loudly and requiring `--yes` when no persistence is configured), pre-flights the
  `/readyz` health endpoint before touching disk, swaps the on-disk binary with a
  NEVER-ABSENT single-rename idiom (stage `.new`, hard-link/copy the current binary
  to the one retained `.old` rollback slot, then one atomic rename onto the target,
  so the `ExecStart` path is never momentarily missing and the live executable is
  never opened for write -- no ETXTBSY; a symlink target is refused, not clobbered),
  restarts the systemd unit, then health-gates the restarted server: it confirms
  the process actually RESTARTED and STABILIZED (the scraped
  `ironcache_uptime_seconds` reset below the pre-restart baseline and then crossed a
  5s stabilization window, so a no-op restart / stale process / crash-loop cannot
  pass), plus `/readyz` 200, `PING`/PONG, and the exact target version. On any
  health-gate miss it auto-rolls-back to the prior binary while PRESERVING the
  `.old` slot (so a subsequent failed upgrade can still roll back), unless
  `--no-rollback`. It is operator-run and privileged, never a RESP surface.
  OPERATOR NOTE: a non-interactive invocation (piped/cron, no TTY) MUST pass
  `--yes` -- with no TTY the confirm prompt reads as a decline and the upgrade
  aborts. The cryptographic signature anchor (#386), HTTPS/GitHub auto-fetch, and
  the lossless write-freeze (#388) are explicit follow-ups, with the `Verifier`,
  `BinarySource`, and `Saver` trait seams left in place for them. The packaged
  systemd unit's `ExecStart` now passes `--metrics-addr 127.0.0.1:9121` so the
  upgrade health gate's `/readyz` + `/metrics` endpoint is served.
- IronCache Console node-level MANAGEMENT layer (issue #361, single-node subset):
  the console becomes a bounded WRITE surface against one node, not just a monitor.
  New admin-tier write endpoints (`CONFIG SET`, key CRUD over `POST`/`DELETE
  /api/keys/{k}` plus expire/persist, an arbitrary-command Console at `POST
  /api/command`, pub/sub publish, ACL user management `SETUSER`/`DELUSER`, and a
  persistence `SAVE`/`BGSAVE`) plus the sensitive management reads (`CONFIG GET`,
  a `SCAN` key browser and key inspector, the pub/sub channel list, the ACL list,
  and the `INFO persistence` status). The HTTP responder, previously GET/HEAD-only,
  now reads a request body bounded by the existing request-size cap (an oversized
  body is a 413, malformed JSON a 400, never a panic) and routes POST/DELETE
  through the SAME tier gate that protects GET. Every mutation is ADMIN-tier,
  enforced server-side BEFORE the handler runs (a write verb maps to Admin
  regardless of path, so a trailing-slash / casing / method trick cannot drop it
  below the admin bar), and is audit-logged via tracing (action + target + result
  + the authenticated tier; never a value or secret). The console executes every
  command over its existing RESP connection AUTHed as the least-privilege node ACL
  user, so the node ACL is the ultimate bound (defense in depth) even for the
  arbitrary-command Console. The arbitrary command is bounded (a non-empty argv, a
  per-arg cap, and a total-bytes cap); the SCAN browser caps the page size and the
  pattern length and uses SCAN, never KEYS; the Bearer-header auth is CSRF-safe (no
  cookie). The dashboard Config, Keyspace, Console, Pub/Sub, ACL, and a new
  Persistence page are now FUNCTIONAL (read plus write) in the bespoke brand design
  language, replacing their gated empty-states; a mutation without an admin token
  surfaces "admin required" and reveals the sign-in rather than a raw error. The
  strict CSP (`default-src 'self'`, no inline style/script/handlers) and the
  XSS-safe posture (every server string via textContent, never innerHTML) are
  preserved: dynamic values go through CSSOM / classList and handlers via
  addEventListener. The genuinely-cluster-only views (Cluster, Replication,
  Shards) stay gated with their honest empty-states (no fabricated data). The
  OpenAPI document is updated to describe every new path, method, and schema.
  Typed-value writes are limited to a string SET in v1 (typed collection writes
  are a follow-up).

- IronCache Console: the cluster overview totals now include
  `commands_processed` and `connections_received`, summed across the reachable
  nodes from each node's INFO Stats counters, so the dashboard can derive a true
  throughput (operations per second) client-side by differencing the cumulative
  counter between polls. The OpenAPI document is updated to match. These are
  aggregate counts, so they stay in the OPEN tier with the other cluster totals.

- IronCache Console: a new `ironcache-console` crate and binary (epic #352,
  issue #353), a SEPARATE server from the data-plane that will discover an
  IronCache deployment, aggregate a cluster-wide view, and serve a monitoring
  dashboard while staying out of the data path. This first slice is the skeleton:
  layered config (TOML plus `IRONCACHE_CONSOLE_*` env plus CLI), structured
  tracing, and a bounded hand-rolled HTTP responder serving `/livez`, `/readyz`,
  and the console's own `/metrics` (so the monitor can be monitored: poll
  success/failure counters and a last-successful-poll age gauge). Node
  acquisition, the single-node topology view, aggregation, the REST API, the UI,
  and TLS land in later PRs (#355, #366, #356, #358, #359).
- IronCache Console node acquisition and the single-node snapshot (issues #355,
  #366). The console now polls a seed node on an interval and publishes a
  topology view. New modules: a minimal RESP2 reply parser (`resp`); an async
  RESP `NodeClient` (`node`) that connects with `TCP_NODELAY`, optionally `AUTH`s
  as a least-privilege ACL user with the password read from `node_password_file`
  at connect time (never logged), and issues admin commands, with EVERY connect
  and EVERY read bounded by an explicit timeout so a down or never-replying node
  can never hang the poller (the regression guard for a prior production hang); an
  `INFO` parser (`info`) that extracts the dashboard fields plus a total key count
  and keeps the full raw map for version skew; an `acquire` / `snapshot` model
  (`snapshot`) that folds connect plus PING plus INFO into a `NodeSnapshot` (a
  down node yields `reachable=false` with an error, never a panic) and a
  single-node `Topology` (Standalone, with room for a clustered mode); and a poll
  loop (`poll`) that records the success/failure self-metrics, holds the latest
  topology in a shared cell readable by the HTTP surface, and flips `/readyz` to
  ready only after the FIRST successful poll (so the console reads not-ready until
  it has real data). New config fields `connect_timeout_secs` and
  `op_timeout_secs` (TOML, `IRONCACHE_CONSOLE_*` env, both default 5). Optional
  node TLS is wired through the runtime crate's cluster TLS client (verified
  against a configured CA); it uses a fixed SNI today, so full per-host SNI and
  mTLS for the console-to-node link are deferred to #369, and the plaintext path
  is the fully supported v1 path. A minimal `/debug/topology` JSON route exposes
  the current view; the public REST API lands in #358.
- IronCache Console security and correctness hardening. The RESP reply parser now
  caps nesting depth, declared array element count, and declared bulk length (with
  checked arithmetic) so a hostile or compromised node cannot stack-overflow the
  process or amplify work / overflow with an absurd count or length. Node TLS now
  REQUIRES peer verification by default: with TLS on and no CA the console refuses
  to boot unless the operator EXPLICITLY sets the new
  `node_tls_insecure_skip_verify` (TOML, `IRONCACHE_CONSOLE_*` env, default false),
  which then runs encrypted-but-unverified with a loud warning, closing the prior
  silent accept-any-certificate path. The node password is held in a zeroized
  buffer (scrubbed on drop) with a redacted Debug so it is never logged or placed
  in an error. The unauthenticated `/debug/topology` recon route is now gated OFF
  by default behind the new `enable_debug_routes` flag (TOML,
  `IRONCACHE_CONSOLE_*` env), to move behind the privileged/auth tier (#360/#369)
  before exposure. PING now verifies the reply is PONG (or OK) rather than
  accepting any reply.
- IronCache Console REST API (issue #358) and richer per-node acquisition
  (finishing #355). Node acquisition now also fetches `SLOWLOG GET 128` and
  `CLIENT LIST` per node, parsed into typed `SlowlogEntry` and `ClientInfo`
  values (the client info keeps a raw map for unmodeled fields). Each rich
  section is RESILIENT: a per-section timeout, parse fault, or ACL denial records
  that section's error and yields a degraded snapshot, never failing the whole
  acquire or flipping the node to unreachable. A new JSON REST API hangs off the
  existing bounded HTTP responder (the whole-request deadline, the size cap, and
  the concurrency permit all still apply): `GET /api/health`, `/api/cluster`,
  `/api/nodes`, `/api/nodes/{addr}` (the addr is URL-decoded; 404 on an unknown
  node), `/api/slowlog`, `/api/clients`, `/api/keyspace`, and a hand-written,
  valid `/api/openapi.json` (OpenAPI 3.0). Data endpoints return 503 with a JSON
  error before the first successful poll. Responses are rendered with the new
  `serde_json` dependency (pure-Rust, on the existing license allowlist), and the
  response types derive `serde::Serialize`. The `/api/*` surface exposes node
  internals (addresses, slowlog argv = key names, client IPs); it is
  unauthenticated today and relies on the loopback default bind, and an inline
  SECURITY note marks that it must move behind the auth/RBAC tier (#360) and
  VPN-locked exposure (#369) before the console is exposed. The interim
  hand-rolled `/debug/topology` JSON route and its `enable_debug_routes` config
  flag are REMOVED, superseded by the real `/api/*` surface.
- IronCache Console authentication and three-tier RBAC, enforced in the BACKEND
  (issue #360). The `/api/*` surface is split into three tiers because read-only
  is NOT safe: the slowlog argv carries KEY NAMES, the client list carries client
  IPs (PII), and the node list carries node addresses. OPEN (`/api/health`,
  `/api/cluster` aggregate totals + node up/down counts, `/api/openapi.json`) is
  safe to serve unauthenticated; PRIVILEGED_READ (`/api/nodes`,
  `/api/nodes/{addr}`, `/api/slowlog`, `/api/clients`, `/api/keyspace`) exposes
  addresses, key names, and client IPs; ADMIN is reserved for phase-2 management
  verbs (#371, none today). Tokens are presented in the
  `Authorization: Bearer <token>` HEADER (CSRF-safe by construction, no cookie):
  two new config fields `read_token` (grants OPEN + PRIVILEGED_READ) and
  `admin_token` (grants every tier), each via TOML, `IRONCACHE_CONSOLE_READ_TOKEN`
  / `IRONCACHE_CONSOLE_ADMIN_TOKEN` env, NEVER logged and shown only as `(set)` /
  `(none)` in the `config` dump. A presented token is compared in CONSTANT TIME
  (reusing `ironcache-runtime`'s `constant_time_eq`, never `==` on a secret) and a
  wrong token is treated as anonymous (401, not 403, so the response does not
  confirm a valid-but-insufficient token format). The SAFE-BY-DEFAULT posture is
  keyed off the bind: a token configured ENFORCES the tier check; no token on a
  LOOPBACK bind serves all tiers (the historical dev mode) with a one-time boot
  warning; no token on a NON-loopback (exposed) bind serves OPEN only and returns
  401 on privileged routes (never silently leaks PII), with a prominent boot
  warning. The gate runs in the request path around the API handler, so the
  privileged data is never produced for an unauthorized request, and the route
  classification FAILS CLOSED: anything not on the explicit OPEN allow-list
  (including `/api/nodes/{addr}`, an unknown endpoint, or a trailing-slash variant
  of an OPEN route) is PRIVILEGED_READ, so no path can evade the gate. The UI and
  probe routes (`/livez`, `/readyz`, `/metrics`) are not gated (the SPA is static
  and itself calls the gated API). FOLLOW-UP: the UI login flow that sends the
  token from the browser is deferred; on the loopback dev default the existing
  dashboard keeps working.
- IronCache Console history layer (issue #356): historical time series behind a
  pluggable source. A new `GET /api/timeseries?metric=<name>&range=<seconds>&step=<seconds>`
  endpoint serves a metric's samples over a time window as JSON. The source sits
  behind a new async `HistorySource` trait (the seam an embedded ring-buffer
  source, #370, can implement later) with a `PrometheusSource` adapter that queries
  Prometheus's `query_range` HTTP API and maps the `matrix` result into a
  `TimeSeries` (label set plus `(unix_ts, value)` points). The adapter uses a new
  minimal, hand-rolled HTTP/1.1 GET client (`httpclient`), built in the same style
  as the RESP node client and the metrics HTTP server (a tokio `TcpStream`, no
  hyper/reqwest), so the static musl build stays pure-Rust and NO new dependency is
  added. The client is HARD bounded: the connect has a connect timeout and the
  response read has a read timeout, so a down or never-replying Prometheus TIMES
  OUT promptly rather than hanging (the same discipline as the node client); it
  handles both `Content-Length` and chunked `Transfer-Encoding` bodies and enforces
  a hard response-size cap so a hostile or huge reply cannot drive an unbounded
  allocation. HTTPS to Prometheus is deferred (the in-VPC Prometheus is reached
  over plaintext, and the runtime crate's TLS client presents a fixed cluster SNI
  unsuitable for an arbitrary host); an `https://` URL is rejected rather than
  downgraded. SECURITY (SSRF / PromQL injection): the Prometheus base URL comes
  ONLY from server config (`prometheus_url`), never from request input, and the
  `metric` parameter is allowlisted to a bare `ironcache_*` / `ironcache_console_*`
  name (raw PromQL, label matchers, function calls, and `&query=` injection are
  rejected with 400); the console builds the PromQL itself from that bare name and
  URL-encodes it. The `range`/`step` are parsed and clamped to bounds so a request
  cannot demand an unbounded series. The endpoint returns 503 when no
  `prometheus_url` is configured, 400 on a missing or disallowed metric or a bad
  numeric parameter, 502 on a source/transport failure, and 200 with the series
  otherwise. The window's "now" is read through the `ironcache-env` clock seam, not
  the system clock directly.
- IronCache Console dashboard SPA (issue #359). A functional, API-driven
  monitoring dashboard served by the console's OWN HTTP responder at `GET /`,
  with the stylesheet and script at `GET /app.css` and `GET /app.js`. The UI is
  plain HTML plus CSS plus vanilla JavaScript: no npm, no framework, no build
  step, and no external CDN, keeping the static-musl pure-Rust posture. The three
  assets are embedded in the binary with `include_str!` (a new `assets` module)
  and served off the same bounded responder the probes and the `/api/*` surface
  use (the whole-request deadline, the size cap, and the concurrency permit still
  apply). CSS and JS are SEPARATE files (never inline) so the served pages run
  under a strict `Content-Security-Policy: default-src 'self'` with NO
  `unsafe-inline`; the HTML, CSS, and JS responses also carry
  `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and
  `Referrer-Policy: no-referrer`. The dashboard polls `/api/cluster`,
  `/api/nodes`, `/api/slowlog`, `/api/clients`, `/api/keyspace`, and `/api/health`
  on load and every 5 seconds, rendering the cluster totals, a per-node table, a
  slowlog table, a clients table, and a keyspace panel, plus a header with the
  deployment mode, nodes reachable / total, the last-poll age (computed from
  `last_poll_unixtime` against the browser clock), and the console version. It
  handles the pre-first-poll 503 gracefully (a "waiting for the first node poll"
  state that keeps retrying) and a fetch error (a banner while keeping the last
  good data on screen). Every server-supplied string (the slowlog argv and the
  client fields are attacker-influenceable via a compromised node) reaches the
  DOM only through `textContent` / `createTextNode`, never `innerHTML`, so there
  is no XSS sink. An inline SECURITY note marks that the UI is unauthenticated
  today behind the loopback default bind and must move behind the auth/RBAC tier
  (#360) and VPN-locked exposure (#369) before exposure.
- IronCache Console dashboard UI auth (the UI follow-up to #360 / #359). The
  dashboard is now auth-aware: it reads an operator token from `sessionStorage`
  (NOT `localStorage`, so it clears when the tab closes) and, when present, sends
  it as `Authorization: Bearer <token>` on EVERY `/api/*` fetch. The OPEN routes
  (`/api/health`, `/api/cluster`) need no token, so the header and the cluster
  overview always render even when signed out. When a PRIVILEGED_READ route
  (`/api/nodes`, `/api/slowlog`, `/api/clients`, `/api/keyspace`) returns 401 the
  UI reveals a hidden sign-in panel and renders those panels as "sign in to view"
  instead of an error banner; a 403 (a token of an insufficient tier) renders
  "insufficient privileges". The sign-in panel is static markup (a password input
  plus Sign in / Sign out buttons) wired with `addEventListener` (no inline
  `onclick`, so the strict `Content-Security-Policy: default-src 'self'` still
  needs no `unsafe-inline`); the same-origin `/api/*` fetch is allowed by the
  policy's `default-src` fallback. The token is sent ONLY as a request header: it
  is never written to the DOM/markup, never placed in a URL or query string, and
  never logged. On the loopback dev default (no token configured) the privileged
  routes still return 200 with no token, so every panel renders without signing
  in. Served-bytes tests assert the login element ids and the password field are
  present and that `app.js` references `Authorization` / `Bearer` /
  `sessionStorage` / `addEventListener` while still carrying no `innerHTML` sink,
  no inline `onclick`, and no `localStorage`.
- Keyspace notifications (PROD-8, Redis `notify-keyspace-events`). On a successful
  mutation (and on a TTL expiry / a maxmemory eviction) the server PUBLISHes the
  Redis keyspace + keyevent events to `__keyspace@<db>__:<key>` (payload = the
  event name, e.g. `set`/`del`/`lpush`/`expire`/`expired`/`evicted`) and
  `__keyevent@<db>__:<event>` (payload = the key), through the EXISTING Pub/Sub
  fan-out, so SUBSCRIBE / PSUBSCRIBE (and cross-shard subscribers) receive them
  exactly like a client PUBLISH. Gated by the `notify-keyspace-events` flag string
  (`K` keyspace, `E` keyevent, the event-class letters `g$lshzxe...`, and `A` =
  `g$lshzxet`), parsed to a compact bitset with the canonical Redis parse/render;
  `CONFIG GET`/`SET notify-keyspace-events` round-trips the canonical flag string,
  and TOML (`notify_keyspace_events`) / `IRONCACHE_NOTIFY_KEYSPACE_EVENTS` seed it
  at boot. DISABLED by default (the empty flag string, the Redis default): the
  emit helper short-circuits on the disabled set BEFORE any work, so the write hot
  path is byte-identical and pays no cost until a non-empty flag is set. The
  `expired`/`evicted` events are wired into the active + lazy TTL reap paths and
  the maxmemory eviction paths. Stream (`t`) and module (`d`) classes are
  recognized for parity but never fire (IronCache has no streams/modules); the
  new-key (`n`) and key-miss (`m`) events are recognized in the flag string but
  not emitted this pass.
- The WRITE-SIDE replication guardrail (`min-replicas-to-write` /
  `min-replicas-max-lag`, ADR-0026): an owner REJECTS a write to a slot it owns
  with `-NOREPLICAS Not enough good replicas to write.` when fewer than
  `min_replicas_to_write` replicas are currently in sync (lag within
  `min_replicas_max_lag`), so an acknowledged write is known to be on at least
  that many replicas, bounding the failover loss window (the read side was
  already bounded by `replica_max_lag`). The primary's per-replica serve tasks
  maintain a node-level in-sync count as a single lock-free `AtomicUsize` (one
  relaxed load on the write path); the check is owned-write-only,
  cluster/raft-mode-only, and DISABLED by default (`min_replicas_to_write = 0`,
  the Redis default), so the write hot path is byte-unchanged at the default.
  Configurable via TOML / `IRONCACHE_MIN_REPLICAS_TO_WRITE` /
  `IRONCACHE_MIN_REPLICAS_MAX_LAG`.
- Fully automated versioning and releases, in two channels (RELEASING.md). A new
  `rolling-release` workflow publishes a calendar-versioned (`YYYY.MMDD.N`)
  GitHub Release on every push to `main`: four reproducible `cargo-zigbuild`
  tarballs (x86_64/aarch64, musl/glibc-2.17), a consolidated `SHA256SUMS`, and a
  keyless Sigstore build-provenance attestation, as a normal release so
  `releases/latest` tracks the newest build (`[skip release]` opts out). The
  published version is stamped into the binary via `IRONCACHE_BUILD_VERSION`
  (read by `option_env!` in `cli::BUILD_VERSION`, with a `build.rs`
  `rerun-if-env-changed` so a warm target re-stamps), so `ironcache --version`
  reports the build without touching `Cargo.lock` (pinned at `0.0.0`).
- The formal `v*` `release` workflow is now a working pipeline rather than a
  scaffold: a changelog gate (`scripts/ci/changelog-unreleased.sh`) that fails
  an empty-changelog release before building, a real CycloneDX SBOM export from
  the embedded `cargo-auditable` data (`auditable2cdx`, #123), a secret-gated
  minisign signature over `SHA256SUMS` (ADR-0020), a keyless Sigstore
  attestation, and `v0.*` prerelease marking. Fixed a `SHA256SUMS` bug where a
  `merge-multiple` artifact-download filename collision left three of the four
  tarballs unchecksummed; the consolidated file is now rebuilt from the tarballs
  and self-checked.
- First engine code (PR-1 "Boot + wire"): a Cargo virtual workspace and a
  minimal-but-real server that accepts RESP connections and answers the Tier-0
  connection commands. Seven crates: `ironcache-env` (the determinism Env seam,
  ADR-0003), `ironcache-protocol` (RESP2/RESP3 codec and the verbatim error
  catalog, PROTOCOL.md/ERRORS.md/ADR-0019), `ironcache-runtime` (the swappable
  Runtime trait and a shared-nothing tokio current-thread, per-core-pinned
  bootstrap with SO_REUSEPORT per-shard accept, RUNTIME.md/ADR-0002),
  `ironcache-config` (layered TOML config with human-size parsing, CONFIG.md),
  `ironcache-observe` (INFO sections and per-shard rollup counters,
  OBSERVABILITY.md), `ironcache-server` (the HELLO-driven connection state
  machine and Tier-0 dispatch: PING/HELLO/AUTH/SELECT/QUIT/RESET/CLIENT/COMMAND/
  INFO/ECHO), and the `ironcache` binary (clap subcommands server|cli|bench|
  check|config|upgrade, the redis-cli argv[0] alias, jemalloc global allocator
  per ADR-0006, graceful SIGINT/SIGTERM shutdown).
- Rust CI workflow (`.github/workflows/rust.yml`) with the docs-only guard idiom:
  fmt, clippy (pedantic, -D warnings), test (ubuntu + macos), MSRV 1.85, a musl
  static build, and grep-based invariant lints
  (`scripts/ci/check-rust-invariants.sh`) enforcing no-fork, the determinism
  Env-seam boundary, shared-nothing locks, and the SPDX header on every source.
- `deny.toml` (cargo-deny license allowlist, advisories, sources),
  `rust-toolchain.toml` (pinned stable channel), and a committed `Cargo.lock`.
- Project scaffolding: dual `MIT OR Apache-2.0` license, Code of Conduct,
  Contributing guide, Governance, and Security policy.
- The vision EPIC and the research and specification issue tree.
- Prior-art research corpus under `docs/research/`, the version-pinned
  `docs/prior-art/claims.yaml`, and the `docs/PRIOR_ART.md` survey.
- Pre-implementation audit (`docs/AUDIT.md`): every issue audited and given a
  verdict comment, 5 prior-art claims re-verified and corrected, 27 split
  sub-issues filed from 9 decomposed parents, and 36 coverage-gap issues filed.

### Security

- In-memory zeroization of plaintext secrets, defense-in-depth (#145, the last
  production-readiness follow-up). The long-lived `cluster_secret` (the one secret
  that cannot be reduced to a hash, since the peer handshake compares its literal
  bytes) is now held in a `Zeroizing<Vec<u8>>` inside `ClusterSecurity`, so it is
  scrubbed from the heap when the node tears down; and the transient plaintext copy
  a `CONFIG SET requirepass` materializes is a `Zeroizing<String>`, scrubbed the
  instant it is hashed to a digest at rest. TLS private keys are already zeroized by
  rustls itself (not double-handled). The `AUTH`/`HELLO AUTH`/`ACL SETUSER >pass`
  transient plaintext is documented as an accepted residual (it lives only in the
  shared/immutable decoded argument and the reused codec read buffer, which is
  `drain`-ed forward to preserve pipelined bytes; scrubbing it risks pipelining for
  marginal gain). The scope decision (what is and is not protected, and why) is in
  `SECURITY.md`, `docs/design/SECRETS.md`, and `docs/THREAT_MODEL.md`. Off the hot
  data path; the auth logic, the wire protocol, and the non-auth hot path are
  byte-unchanged. The `zeroize` crate was already in the lock transitively (rustls),
  so no new crate enters the supply chain.

### Changed

- Corrected 5 prior-art claims in `docs/prior-art/claims.yaml` after
  re-verification (provenance preserved via `verification.reaudited`).

### Fixed

- Flaky `ironcache-bench` open-loop unit test on contended CI runners: the
  `open_loop_no_delay_has_small_latency_and_right_count` test asserted `!res.saturated`,
  which inherits the strict 0.95 production `SATURATION_FRACTION`, so a shared/heavily
  contended runner that starved the load generator to right around 95% (a real macOS CI
  run hit 4742.9/5000 = 94.86%) tripped the flag by ~7 ops/s with no code regression.
  The test now asserts a generous achieved-rate floor (>= 80% of target), the same
  CI-noise tolerance its p99 assertion already documents; the production `saturated`
  flag and its loud CLI warning keep the strict 0.95 cutoff unchanged.
- Cross-shard atomicity for spanning multi-key + move commands (PROD-9): a SILENT
  partial-apply safety bug. On a multi-shard node (the default; shards == cores) a
  2-key src/dst command (RENAME/RENAMENX/COPY/SMOVE/LMOVE/RPOPLPUSH) or a strided
  multi-key command (MSETNX/LMPOP/ZMPOP) whose keys hashed to DIFFERENT internal
  shards used to fall through to the HOME shard and operate on ONLY the home-owned
  subset of the keys, applying a PARTIAL result SILENTLY (a spanning RENAME saw a
  sibling-shard `src` as absent and errored, or wrote `dst` onto the wrong shard --
  a silent lost write; a spanning MSETNX checked + set only the home keys and
  misreported its 1/0). The fix ends every silent partial: SMOVE / LMOVE /
  RPOPLPUSH and MSETNX now apply ATOMICALLY across the owner shards (a home-core
  gather + validate-then-commit, each sub-op a single deadlock-free deterministic
  hop -- the element/member is held on the home core between the source read and
  the dest write so it can never be lost, and MSETNX scans every key's existence
  before any write); RENAME / RENAMENX / COPY / LMPOP / ZMPOP / SORT...STORE (which
  need a value-object cross-shard transfer the engine does not expose yet) now
  FAIL-LOUD with a clear error naming the hash-tag co-location remedy instead of
  silently partial-applying. Co-located (same-shard) and `shards == 1` invocations
  are byte-identical to the single-shard handler. Cross-shard MULTI/EXEC + WATCH
  were already fail-loud (the existing in-MULTI cross-shard + WATCH guards), so no
  silent transaction partial remained. Documented residual divergences from
  single-node Redis (no data loss, narrower than the silent partial they replace):
  a spanning move has a brief transient-visibility window (SMOVE: member momentarily
  in both sets; LMOVE/RPOPLPUSH: element momentarily in neither) but never loses an
  element; if the source-remove hop fails after the dest-add committed, SMOVE now
  compensates (removes from dest) and surfaces the error rather than reporting a
  clean move; and spanning MSETNX has a check-then-write window (a key created
  concurrently between the existence scan and the writes is overwritten) -- use a
  hash tag to co-locate keys for strict single-shard atomicity.
- Removed or relinked broken citations in issue bodies (#83, #88, #97).
