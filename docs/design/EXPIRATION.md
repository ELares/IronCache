# Design: TTL expiration (per-shard timing wheel, lazy backstop)

Issue: #51. Decisions: ADR-0002/0005 (shared-nothing per-shard), ADR-0003
(determinism), ADR-0014 (no fork), ADR-0034 (what counts towards `maxmemory`).
Related: #34 (storage hooks), #111 (TTL bits), #48 (volatile-* eviction), #60
(replica DEL propagation).

## Goal and scope

The TTL subsystem must bound the memory held by expired-but-not-reclaimed keys and
fields of hashes, expire deterministically (so a seeded replay and a replica agree),
and never hold up commands for long, however many of them expire at once. This
specifies a per-shard hierarchical timing wheel with a lazy-on-access backstop.

## Why not Redis's model

Redis expires lazily on access plus a periodic active-expire cycle driven by `hz`
[redis-hz-default] that samples random keys probabilistically rather than tracking
expiries exactly [redis-active-expire-keys-per-loop] [redis-active-expire-fast-duration],
so under churn it leaves expired keys resident and can burn CPU when many keys
share a deadline [redis-active-expire-slow-cpu]. It also runs on the master only,
so a replica's logical memory drifts until a `DEL` propagates. IronCache tracks
expiries exactly per shard instead.

## Design

### Lazy backstop

- On `Read`/`RMW` (the storage hooks, #34), a key whose deadline has passed is
  removed and treated as absent, even if the wheel has not come to it yet. This is
  the correctness backstop that guarantees an expired key is never observed. The
  wheel is only there to free the memory of keys that nobody asks for.

### Per-shard hierarchical timing wheel

- The store of each shard owns a timing wheel, and starts a timer for every deadline
  that a key gets, wherever the deadline comes from: a command, `RENAME`, `COPY` and
  `RESTORE`, a snapshot, a primary that this node replicates, another node that hands
  over a slot. Only two functions of the store give a key a deadline, and both of
  them start the timer. No command has to think of it.
- The wheel has four levels of 64 slots each. A slot of the first level is for 100
  ms, and a slot of every other level for as long as the whole level below it. A
  timer goes into the lowest level that reaches its deadline, and moves down when the
  time of its slot comes. Beyond 19 days it goes round the last level until it is near
  enough. So there is no random sampling, nothing is sorted, and no other keys are
  looked at: O(due keys), not O(keyspace).
- The owning core advances the wheel on its own clock (through the Env seam, ADR-0003,
  so a seeded replay fires the same expiries). It goes from one filled slot to the
  next, so an idle shard has nothing to do.
- A timer takes 16 bytes, however long the key is: it names the key by its table and
  its hash, by which the store finds it as fast as any key. What the wheel takes
  counts towards `maxmemory` (ADR-0034).
- The wheel is shard-local (no cross-core sharing, ADR-0005); there is no global
  expiry structure and no lock.

### Fields of a hash

- A field of a hash can have a deadline, too (`HEXPIRE`; the same idea as `EXPIREMEMBER`
  in KeyDB [keydb-subkey-expire]). The hash has these in order (COLLECTIONS.md), so it
  only needs one timer, for whatever is over first: the key, or one of its fields.
- When the timer comes out, the store removes the fields whose time is up, and starts
  the timer again for the next one. With its last field, the hash goes, too.
- After every edit of a hash where it is, the store looks at its first deadline. If that
  comes earlier than before, the hash gets another timer. So no command has to think of
  this either.
- One step may remove as many fields as keys. If that is not enough for a hash, it waits in
  a queue until the others had their turn. So a hash with a million such fields goes in
  ten thousand steps, and keys do not wait for it. And if there are many hashes with a few
  fields each, they go one after the other, and not a field of each at a time: that is
  less work, and makes fewer events.

### Old timers

- The object does not know where in the wheel its timer is, so a timer stays when its
  key is deleted or gets another deadline. It can do no harm, because the store looks
  at the key before it removes it.
- If the new deadline is later than the old one, the key keeps its timer. That comes
  out too early, and the store starts it again for the deadline that the key has by
  then. So a session that lasts an hour longer with each request has one timer, and
  the shard looks at it about once an hour. With a million sessions, to renew one takes
  about a fifth less processor time than with a new timer each time.
- Only an earlier deadline needs another timer, and then the old one takes memory for
  nothing, as do those of deleted keys. When there are more than one and a half times
  as many timers as there are keys with a deadline and hashes that have a field with one,
  and 64 more, the shard goes through the wheel and drops the old ones: four looks for
  each timer that it starts, and up to 2,000 every 100 ms.
- Every timer has a number, one byte, and the object keeps the number of its own
  (OBJECT_LAYOUT #111). So the shard can tell which timer is the current one also when
  a key is written again all day and always ends at midnight.

### A little at a time

- Millions of keys can get the same deadline, for example when a cache is filled at
  once. A command removes 20 expired keys at most before it runs. The background task of
  the shard goes on for a quarter of a millisecond. While there are more, it comes back
  after a millisecond, and clients get their turn in between.
- It is the same with the fields of a hash. A command on it removes 20 at most whose time is
  up, and those that it names. The others are still there, but the client does not see
  them: `HGET` looks at the deadline of its field, `HLEN` does not count them, and `HSCAN`
  leaves them out. They go in the background. When a command still removed all of them, it
  took 150 ms after a million fields had expired together.
- Commands that go through all fields of the hash do remove all of these first: `HGETALL`,
  `HKEYS`, `HVALS`, `HRANDFIELD` and `DUMP`. To leave them out takes almost as long, and
  the next such command would have to do it again.
- If there are no other fields in the hash, its key goes with the next command, and all of it
  at once. If the fields are short, that is about 30 times as fast as to take out one after
  the other.
- The same goes for the timers that move down a level. The clock of the wheel stands
  still until all of them have arrived. With 5 million keys that have the same TTL, the
  longest single step took 7 ms. It was 428 ms when a slot moved down in one go.
- When the clock of the computer is set back, or ahead by years, all timers have to
  find their slots again. They do so in the same way. If it is set back by less than a
  minute, the wheel just waits for it.

### Who removes keys, and who does not

- With `notify-keyspace-events`, each removal makes an `expired` event, whether a
  command found the key or nobody asked for it. For the fields of a hash that go in one
  step there is one `hexpired`, and a `del` if the hash goes with them. As in Redis, such
  a hash does not count in `expired_keys`.
- On a replica, expiry follows the propagated effect rather than firing independently
  (the master is authoritative for the expiry `DEL`, #60), so a replica never
  removes a key the master still holds, avoiding the master/replica logical-memory
  drift Redis has. It does not show an expired key to its clients.
- A master that was started again has left the expired keys out when it loaded its
  data, so it cannot name them. But with every unit that it sends (REPLICATION.md), it
  says up to which time its wheel has come. All keys with an earlier deadline are gone
  there. The wheel of the replica goes on to the same time and finds those that are
  still here. This is not counted in `expired_keys`, and makes no event. After the clock
  of the master was set back, a key can get a deadline that the wheel has passed
  already. Until such keys are gone, the master says nothing.
- The same goes for the fields of hashes, and for these the master says nothing else. So
  it costs a replica nothing when one field goes after the other. Clients of the replica
  do not see a field any more whose time is up.
- A shard that is being handed over to a new process removes nothing either: its data
  must not change any more.
- After `DEBUG SET-ACTIVE-EXPIRE 0`, for tests, only the lazy backstop works.

## Not built

- A large value is freed at once when its key expires, as in Redis without
  `lazyfree-lazy-expire`, and other commands wait for that. The idea is a bounded queue
  for each shard that the owning core works off between commands, never `fork()`
  (invariant 4, ADR-0014).
- If a command goes through all fields of a hash, and very many have expired that the shard
  has not come to yet, other commands wait until these are gone. `HRANDFIELD` could look for
  a field that is still valid instead.

## Open questions

- Wheel granularity and level count (slot resolution vs memory for the wheel),
  tuned on the harness (#8); finer resolution narrows the lazy-backstop window.
- Reclamation batch size (latency vs how fast freed memory returns), and how it
  composes with the allocator's background purge (ADR-0006).

## Acceptance and test hooks

- An expired key is never observed by a client (lazy backstop), and resident
  memory for expired keys stays bounded under a heavy-expiry workload (a memory
  test), unlike Redis's sampled cycle [redis-active-expire-slow-cpu].
- After any sequence of commands, each key with a deadline has a timer, and so has each
  hash with such fields. All of them go when nobody asks for them (random tests on the
  store and on the commands).
- A seeded replay fires identical expiries (DST #160); a replica never expires a
  key the master still holds (#60).

## References

- ADR-0002, ADR-0003, ADR-0005, ADR-0006, ADR-0014, ADR-0034; issues #34, #111,
  #48, #60, #8, #95, #160.
- Claims: [redis-hz-default], [redis-active-expire-keys-per-loop],
  [redis-active-expire-fast-duration], [redis-active-expire-slow-cpu],
  [keydb-subkey-expire].
