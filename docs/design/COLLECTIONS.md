# Design: Hashes, sets and sorted sets: a list of members, or a table

Issue: #113 (split from #35). Decisions: ADR-0048 (the table of members), ADR-0018
(encoding thresholds), ADR-0034 (memory is counted by its real cost), ADR-0009
(behavioral equivalence). Related: #134 (the order of a large sorted set,
ZSET_LARGE.md),
#135 (lists, LIST_LARGE.md), #40 (`OBJECT ENCODING`), #408 (deadlines of hash fields).

## Goal and scope

Most hashes, sets and sorted sets have a few members, and some have millions. A small
one should take little memory. In a large one, a command about one member should not
have to look at the others, and no command should have to wait while the collection
grows. This describes how both are done. How a large sorted set keeps its members in
order is described in ZSET_LARGE.md, and what a list is made of in LIST_LARGE.md.

The code is in the crate `ironcache-store`: `set.rs`, `fields.rs` (a hash) and `zset.rs`
are the three types. `rows.rs` is a list or a table of members, for sets and hashes,
`members.rs` is the table, and `name.rs` a name.

## Design

### A name

- The name of a member takes 24 bytes. If it has up to 22 bytes, it is in there itself,
  and two of them are compared with three comparisons of machine words. A longer name
  has an allocation of its own.
- The value of a hash field is kept in the same way.

### A list of members

- A small collection is an array of its members: 24 bytes for a member of a set, 48 for
  a field of a hash and its value, 32 for a member of a sorted set and its score. As
  long as the names and values are short, the whole collection is one allocation.
- The members of a set and the fields of a hash are in the order in which they were
  added, as in the listpack of Redis. Those of a sorted set are in its order.
- To find a member, all of them are looked at, one after the other.
- The array starts with the room that its first members need. The room doubles when it
  is full, and three quarters that are not used any more are given back.
- A listpack of Redis is a string of bytes in which each entry follows the one before
  [redis-listpack-header-6-bytes]. It takes less memory for short names, but whoever
  looks for an entry has to decode those before it, and each change moves all bytes that
  follow.

### Whole numbers

- As long as all members of a set are whole numbers, it is an array of these numbers in
  order, with 8 bytes for each. (Redis takes 2, 4 or 8 bytes, whatever the largest one
  needs [redis-intset-layout].) A binary search finds one.
- "7" is a whole number, and "07" is none: only what comes back as the same bytes. With
  the first member that is none, the numbers become names, in the same order.

### A table of members

- The members are in an array without gaps, in no order. When one goes, the last one
  gets its place. So each number below the count stands for one member, and a random
  number is a random member (`SRANDMEMBER`, `SPOP`, `HRANDFIELD`, `ZRANDMEMBER`).
- The array consists of parts with 512 members, so it grows without copying anything.
- An index says at which place a name is. It is the same kind of table as those for keys
  (DASHTABLE.md), with 4 bytes for each entry. It grows by one segment at a time, so
  nobody has to wait for it either. `HSCAN`, `SSCAN` and `ZSCAN` go through it segment
  by segment (KEYSPACE.md).
- The table keeps the sum of what the array and the index cost, and only works it out
  again if one of them has got another size. The store asks for it with every command.

### Which form, and which name

- `OBJECT ENCODING` has the names of Redis for what a collection is, with the thresholds
  of Redis (ADR-0018) [valkey-assert-encoding-vocab]:
  - A hash is a `listpack` until it has more than `hash-max-listpack-entries` fields, or
    a field or a value that is longer than `hash-max-listpack-value`
    [redis-hash-max-listpack-entries-512]. Then it is a `hashtable`. A `listpack` in
    which a field has a deadline is a `listpackex`.
  - A set of whole numbers is an `intset`, until it has more than
    `set-max-intset-entries` of them. Another one is a `listpack` until it has more than
    `set-max-listpack-entries` members or one that is longer than
    `set-max-listpack-value`. Then it is a `hashtable` [redis-set-encodings-thresholds].
  - A sorted set is a `listpack` or a `skiplist` [redis-zset-max-listpack-entries-128].
- An `intset`, a `hashtable` and a `skiplist` never become what they were before, also if
  members are removed. (A `listpackex` without deadlines is a `listpack` again. In Redis it
  stays a `listpackex`.) The thresholds count when a member is added, or a field gets
  another value.
- What it says of itself and what it is are two things. A `hashtable` or a `skiplist`
  with up to 32 members is still a list, because going through 32 of them takes no
  longer than finding one in a table. It gets its table with the 33rd, and gives it up
  again when only 16 are left. So a hash with a few fields does not become larger
  because one of its values is long.

### Deadlines of fields

- The fields of a hash that have a deadline are in a sorted set, with the deadline as the
  score. A hash without deadlines has no such set. A name of up to 22 bytes with its
  deadline takes 32 bytes in there, and about 56 if there are very many.
- So the hash always knows its first deadline, and until then no command has to look at
  any of them. After it, the shard removes the fields whose time is up (EXPIRATION.md), and
  each command on the hash helps a little. They find them without a look at the others.
- On a replica they stay until the primary has removed them. A command there leaves them
  out, and knows how many they are without counting them.
- A field has no deadline after the year 10889, as in Redis, so a score has each of them
  exactly.

### Memory

- With names of 10 bytes, each of a million members of a set takes about 35 bytes, and
  each field of a hash with a value of 10 bytes about 59.
- A collection knows what it costs at any time, without counting its members (ADR-0034).

## Open questions

- Whether the deadlines of fields should be in an array in the order of the places, with
  only the tree of a sorted set over it. That would take about 25 bytes for each of them
  instead of 56, without a second copy of the name.
- Whether very small collections should be a string of bytes after all. That would save
  about half of the memory that a hash with a few short fields takes.

## Acceptance and test hooks

- Random changes of every kind, compared with a simple list after each of them, for each
  type and for the table (`set.rs`, `fields.rs`, `zset.rs`, `members.rs`).
- What a collection says it costs is what the allocator has handed out, to the byte
  (`tests/memory_count.rs`).
- `OBJECT ENCODING` is that of a real Redis on both sides of every threshold
  (`tests/differential.rs`, #97/#98).

## References

- ADR-0009, ADR-0018, ADR-0034, ADR-0048; issues #35, #40, #97, #98, #113, #134, #135,
  #408.
- Claims: [redis-listpack-header-6-bytes], [redis-intset-layout],
  [redis-set-encodings-thresholds], [redis-hash-max-listpack-entries-512],
  [redis-zset-max-listpack-entries-128], [valkey-assert-encoding-vocab].
