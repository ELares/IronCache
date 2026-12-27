# Design: Sorted-set large representation (a table of members and a tree that counts)

Issue: #134. Decisions: ADR-0048 (the structure), ADR-0018 (encoding thresholds),
ADR-0009 (behavioral equivalence). Related: #113 (small listpack zset), #40 (OBJECT
ENCODING name), #136 (the bake-off), #128 (zset command semantics).

## Goal and scope

A sorted set answers three kinds of questions: what score a member has, which rank it
has, and which members are in a range of ranks, scores or names. This describes the form
for sets with many members, which answers each of them without going through the others.

The code is in the crate `ironcache-store`: `zset.rs` is the sorted set, `ranked.rs` its
large form, `members.rs` the table of members, `order.rs` the tree, `name.rs` a name.

## Design

### Three forms, two names

- A set that OBJECT ENCODING calls `listpack` is a list of its members in order. With
  more than `zset-max-listpack-entries` members, or with a name that is longer than
  `zset-max-listpack-value` [redis-zset-max-listpack-entries-128], it is a `skiplist`
  from then on, and it never gets back, as in Redis [valkey-assert-encoding-vocab].
- What it says of itself and what it is are two things. A `skiplist` with up to 32
  members is still a list, because going through 32 of them takes no longer than finding
  one in a table. It gets its table and its tree with the 33rd, and gives them up again
  when only 16 are left.

### The members are in a table

- Each member has one row with its name and its score, 32 bytes. A name of up to 22
  bytes is in the row itself. A longer one has an allocation of its own.
- The rows are in an array without gaps, in no order. When a member goes, the last one
  gets its place. So each number below ZCARD stands for one member, and ZRANDMEMBER only
  has to pick a number.
- The array consists of parts with 512 rows, so it grows without copying anything.
- An index says at which place a name is. It is the same kind of table as those for keys
  (DASHTABLE.md), with 4 bytes for each entry, so it grows without a pause as well.

### The order is in a tree that counts

- The tree is a B+ tree. A leaf has up to 63 members, each with its score and its place
  in the array. An inner node has up to 35 children. Of each it knows how many members
  are below it and which one is the first.
- So one way down the tree says how many members come before a score or a member. Every
  question about a range becomes one about two ranks, for its start and for its end:
  - ZRANK is the number of members before a member.
  - ZCOUNT and ZLEXCOUNT are the difference of the two.
  - ZRANGE, ZRANGEBYSCORE, ZRANGEBYLEX, ZPOPMIN, ZPOPMAX and the ZREMRANGEBY commands go
    to the first rank, and then look only at the members in the range. LIMIT makes the
    range smaller before anybody looks at it.
- A node has its scores side by side, and room for a fixed number of them. To find the
  way, a processor compares all of them at once, a few with each instruction. The rest
  of the room has NaN as its score, which is not less than anything.
- The names are only in the array. The tree asks for them if several members have the
  same score, because then their names make the order. This is a binary search among
  those.
- When a node is full, half of it goes into a new one. If the new member is at one end
  of the whole set, the full node stays as it is and the new one begins with that
  member. So a set to which members are added with rising scores, such as times, has
  full nodes. When members go, a node takes its neighbor in once the two fill less than
  three quarters of a node.

### The table and the tree agree

- Each member is in both of them, with the same score, or in neither. A command never
  sees anything in between, because a change of a set runs without a pause on the thread
  that owns it (ADR-0005).
- When the last row of the array gets another place, the tree has to know that. It finds
  the member by its score and its name, and writes down the new place.

### The order of the members

- By score, and those with the same score by their names, byte by byte. That is the
  order of Redis [redis-zset-skiplist-plus-ht]. 0 and -0 are the same score.
- ZRANGEBYLEX expects all members to have the same score. If they do not, it is not said
  which members it returns, but the command ends as fast as with any other set.

### Memory

- For each member 32 bytes for the row, about 10 for the index, and 13 to 25 for the
  tree, plus its name if that is longer than 22 bytes. A skip list and a hash table with
  an allocation for each member take 110 to 124 bytes for the same (Redis, ADR-0048).
- The set knows what it costs at any time, without counting its members (ADR-0034).

## Open questions

- Whether a set with many members of the same score should have the first bytes of the
  names in the tree. That would save most of the looks into the array, for 8 bytes per
  member.

## Acceptance and test hooks

- Random changes of every kind, compared with a simple list after each of them:
  `zset.rs` for the whole trait, `ranked.rs`, `members.rs` and `order.rs` for the parts.
  The tests of the tree also check every node: its counts, its first members, and its
  unused room.
- What a set says it costs is what the allocator has handed out, to the byte
  (`tests/memory_count.rs`).
- The commands are compared with a real Redis (`tests/differential.rs`, #97/#98).
- OBJECT ENCODING reports `skiplist` whatever the structure is (#40).

## References

- ADR-0005, ADR-0009, ADR-0018, ADR-0034, ADR-0048; issues #113, #40, #136, #128, #97,
  #98.
- Claims: [redis-zset-skiplist-plus-ht], [redis-zset-max-listpack-entries-128],
  [valkey-assert-encoding-vocab].
