# ADR-0048: A large sorted set is a table and a tree that counts its members

Status: Accepted
Issue: #134

## Context

A sorted set with more than 128 members was a B-tree of (score, name) and a hash table from the name to the score, both
from the standard library or close to it. Each of the two had its own copy of every name.

Neither of them knows how many members come before one, and the B-tree cannot go to the member with a certain rank. So
`ZRANK`, `ZRANGE`, `ZRANGEBYSCORE`, `ZCOUNT`, `ZLEXCOUNT`, `ZPOPMIN`, `ZREMRANGEBYRANK` and the others went through the
members from the start. That took 2 ms with 40,000 members and 80 ms with a million, also if only one of them was
wanted. Nobody else on the shard is served in that time. Redis takes 0.1 ms for all of these, round trip included,
because the pointers of its skip list know how many members they pass over [redis-zset-skiplist-plus-ht].

The design left open which structure is best (#136): a skip list, a B-tree or an ART.

## Decision

**The members of a large sorted set are rows of an array without gaps. An index finds one by its name. A B+ tree has
their order, and each of its nodes knows how many members are below each child.**

- A row has the name and the score. Names of up to 22 bytes are in the row itself. When a member goes, the last row
  takes its place.
- The index is the same as that of the tables for keys (`DashIndex`), with the number of the row as its entry. It grows
  one segment at a time, and so does the array.
- The tree has for each member the score and the number of the row, no name. Whoever goes down the tree looks at a name
  only where several members have the same score.
- Every question about a range is one about two ranks. Then only the members in the range are looked at.
- A node has its scores side by side in an array of a fixed size. It is compared with all of them at once.
- A set that is a `skiplist` for clients, but has few members, is a sorted list. It is one as long as it has at most 32.

## Rejected Alternatives

- **A skip list with counts**, as in Redis. Every member is an allocation of its own there, and every step to another
  member is a look at another place in memory [skiplist-vs-btree-cache]. With names of 10 bytes, Redis takes 110 to 124
  bytes for each member, this takes 61.
- **An ART** [art-adaptive-radix-tree-icde13]. It would have the names in the order of (score, name) a second time, or a
  look at a row at the end of each search, and it does not count. It has not been built or measured. The tree answers
  every question in a time that a client cannot tell from that of the network, so there was nothing left to win.
- **The B-tree of the standard library with counts next to it.** It does not let anybody see its nodes, so the counts
  would be a second structure with the same keys.
- **A search in each node.** The processor has to guess its way at every step, and is wrong half of the time. The first
  version did this, and adding, moving or removing a member took 30 to 130 % more time than before.
- **The first bytes of the names in the tree**, to tell members with the same score apart without a look at their rows.
  It takes 8 bytes more for every member of every set, and only sets with very many equal scores have something from it.

## Consequences

- Questions about ranks, scores and ranges take 0.07 to 0.13 ms with a million members, round trip included, instead of
  78 to 83. With 40,000 members it was 2 ms.
- A set takes half of the memory: 61 bytes for each of a million members with names of 10 bytes instead of 134.
- To add a member or to give one another score takes as long as before. To remove one takes 20 to 50 % more time (0.94
  instead of 0.80 microseconds with a million members), because the last row gets another place and the tree has to know
  it.
- If many members have the same score, a change takes up to 2.7 times as long as before, because it needs the names of
  the members around it. With a million members and eight different scores it takes 0.45 instead of 0.25 microseconds to
  add one, and 2.1 instead of 1.1 to remove one.
- `ZRANDMEMBER` picks a row, so it does not look at the other ones any more: 0.08 ms instead of 77.
- Whoever goes through the whole set in order finds the names all over the memory. `ZRANGE 0 -1` takes as long as
  before. `ZSCAN` and `ZINTERCARD`, which still copy all members of a large set, take 10 to 20 % longer than before with
  a million members.
- 0 and -0 are the same score now. Members with them are in the order of their names, as in Redis.
- The memory that a sorted set takes is counted exactly. It was an estimate that could be wrong by a tenth.
- A sorted set can have at most 4,294,967,295 members.

## Amendment (2026-12-27): sets and hashes have the same table

Issue: #113. A large set or hash was a hash table of the usual kind, and each name and each value had an allocation of
its own. When such a table is full, all of its entries move to one of twice the size at once. On the way to two million
members, a hundred at a time, the longest command took 28 ms for a set and 42 ms for a hash, and nobody else on the
shard was served meanwhile. With names and values of 10 bytes, each member of the set took 58 bytes and each field of
the hash 116. Redis takes 30 to 45 and 72 to 87, depending on how full its table is.

**Now they are the same array with the same index, without a tree.** The row of a set is a name. That of a hash is a
name and a value, which is in the row itself if it has up to 22 bytes. With up to 32 members there is no index here,
either.

- The longest of those commands takes 1.6 ms. Each member of the set takes 35 bytes, and each field of the hash 59.
- To look for one member, to add, to change or to remove one takes about as long as before. With a million members it is
  between 14 % less and 19 % more, everything included that the server does for a command.
- The members are in no particular order, as in Redis, and no command sorts them any more. A reply with all of them
  takes about 20 to 35 % less time.
- Rejected: hashbrown's table with the rows in it. That saves the allocations of the names, but not the pauses.
