# Design: Lists

Issue: #135. Decisions: ADR-0018 (encoding thresholds), ADR-0009 (behavioral equivalence). Related:
#40 (`OBJECT ENCODING`), #128 (list command semantics), COLLECTIONS.md (the other collections).

A list of any size is a ring buffer of its elements (`VecDeque` in `ListVal`,
`crates/ironcache-store/src/kvobj.rs`), and each element has an allocation of its own.

- `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LMOVE` and `LINDEX` take the same time however long the list is. When the
  buffer is full, the next push moves the elements (not what they consist of) into one of twice the size.
- `LSET` finds its element at once. `LINSERT`, `LREM` and `LPOS` look for a value, so they go through the
  list. `LINSERT` and `LREM` then move the elements on the shorter side.
- `OBJECT ENCODING` says `listpack`, and `quicklist` from the moment when the elements take more than
  `list-max-listpack-size` allows, for good. That is only the name: nothing is stored in another way.
- `DEBUG OBJECT` has no `ql_nodes` or `ql_avg_node`, because there are no nodes.

## Not chosen

The first version of this document described a chain of blocks of 8 KB, as in Redis
[redis-list-max-listpack-size-neg2] [redis-quicklist-node-32-bytes]. It takes less memory for short elements,
because these need no allocations of their own [redis-listpack-header-6-bytes]. In return each write in the middle
moves bytes, and `LINDEX` has to walk along the chain. It was never built. For lists of many short elements it
would still be worth it.
