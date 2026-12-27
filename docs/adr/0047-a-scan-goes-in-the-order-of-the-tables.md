# ADR-0047: A scan goes through the keys in the order of the tables

Status: Accepted
Issue: #129

## Context

`SCAN` gives a client all keys in steps. The server remembers nothing between them. All it gets is the cursor that the
client sends back, while keys come and go and tables grow and shrink in the meantime. A key that is there all the time
must not be missed.

So far the order was that of a hash which is the same in every process. The tables do not know this order. So every step
went through all keys of the shard, worked out this hash for each, sorted them, and took the next few. With 400,000 keys
on four shards, that took 4 ms for each step. The shard did nothing else meanwhile. `KEYS`, `RANDOMKEY`, `CLUSTER
COUNTKEYSINSLOT` and `CLUSTER GETKEYSINSLOT` were made of such steps, so the time that a `KEYS` took grew with the
square of the number of keys: 2 seconds with these 400,000.

## Decision

**A scan goes through one table of the database after the other, and in each of them through the keys in the order that
the table itself has: by what their hashes begin with.**

- A segment of a table holds all keys whose hashes begin with the same bits. This stays so when segments are split and
  merged. So the cursor says how the hashes begin that come next, and the segment for that is found without a search.
- A step takes whole segments until it has looked at `COUNT` keys or more. So it can return up to 63 keys more than
  that.
- If a shard has no more keys, the same step goes on with the next shard until it has looked at `COUNT` keys.
- The cursor has a mark of the hash function, because each process has another one. A step with the mark of another
  process returns the whole table that the cursor is about, and the scan goes on with the next one. Which table a key is
  in is the same everywhere.
- What needs all keys (`KEYS`, `CLUSTER COUNTKEYSINSLOT`) goes through them once.

## Rejected Alternatives

- **The tables use the hash that is the same everywhere.** Then the cursor would mean the same in every process. But
  anybody could work out keys that all end up in the same segment, and make the server slow with them.
- **A second index, sorted by that hash.** It takes at least 8 bytes per key, and time for every write.
- **The cursor is the whole hash of the next key.** Then a step could end after any key, so it would return exactly
  `COUNT` keys. But it has no room next to the shard and the table, and it would tell clients the hashes of keys, which
  are a secret.
- **The order of Redis** (reverse binary iteration [redis-dict-two-table-rehash]). It is made for tables that are chosen
  by the last bits of a hash and double as a whole. Segments are chosen by the first bits, so going through them in
  their order does the same.
- **The server remembers where each scan is.** Then clients that never finish a scan cost memory, and somebody has to
  decide when to forget them.

## Consequences

- What a step costs does not depend on the number of keys. With 400,000 keys on four shards it takes 0.06 ms instead of
  4 (a step has about 45 keys then), and a `KEYS` 0.2 seconds instead of 2.
- The keys come in another order after each start of the server.
- If a scan goes on after a restart, or if its calls go to several replicas in turn, one reply can be as large as a
  table: a 256th of the keys of a shard. Those of them that the client has already seen come again.
- One time in 4,096 two processes have the same mark. If a scan goes on after a restart then, keys of one table can be
  missed.
- A scan that is going on while the server is upgraded from an older version has to begin again.
- Whoever may run `SCAN` sees which keys come together, and so a little of what the secret hash function does with them.
  The order of `HGETALL` and `SMEMBERS` shows the same.
- With the fallback index (`hashbrown-index`), which has no segments, a step goes through a whole table.
- `HSCAN`, `SSCAN` and `ZSCAN` still sort all members of a large collection for every step.

## Amendment (2026-12-27): the members of a collection are scanned in the same way

`HSCAN`, `SSCAN` and `ZSCAN` went through the members in the order of a hash that is the same everywhere, which no table
knows. So every step copied all members of a large collection and sorted them. With a million of them, that took 70 to
130 ms.

**Now they go through the table of the collection (ADR-0048) as `SCAN` goes through the tables of the keys:** in the
order of the hashes, in steps of whole segments. What is said above is true for them as well. A step costs the same with
any number of members, it can return up to 63 more than `COUNT`, and nobody is missed who is there all the time.

- **All large collections of a shard have the same hash function.** While somebody scans a collection, a command can put
  another one in its place (`SUNIONSTORE s s t`, `RESTORE`). A replica does that with every change of a large
  collection. If each had a hash function of its own, as it was so far, a cursor would mean nothing after that.
- The cursor has 20 bits for the place, 32 for a mark of the hash function, and one that says whether the scan has begun
  once more. So it is less than 2^53, for clients that read it as a floating-point number.
- **After a restart, or at another replica, the scan begins once more**, in small steps. The keys have tables that are
  the same everywhere, and a collection has nothing like that. If it happens to the same scan again, the step returns
  all members at once. Otherwise a client whose calls go to two replicas in turn would never come to an end.
- A small collection is returned as a whole, whatever the cursor is, as in Redis. So nobody is missed if a collection
  gets small while it is scanned. Before, such a step returned nothing.
- `SRANDMEMBER`, `SPOP` and `HRANDFIELD` pick their members by their numbers in the array, as `ZRANDMEMBER` did already.

Rejected:

- **The cursor is a number in the array of the members.** Then each step could return exactly `COUNT` of them. But if a
  member goes, the last one gets its number, so a scan would have to go backwards. And a collection that comes in the
  place of another one has its members in another order.

Consequences:

- With a million members, a step takes 0.13 to 0.17 ms, with about 45 members in it. `SRANDMEMBER`, `SPOP` and
  `HRANDFIELD` take 0.1 ms instead of 42 to 87.
- A client that copies a set in the order of its scan fills the copy in the order of the hashes. In many hash tables
  that takes a time that grows with the square of the size. Here a segment is split when it is full, and the copy takes
  no longer than one in any other order.
- If a client changes to another replica in the middle of a scan, members come twice.
