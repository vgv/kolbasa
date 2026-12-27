# Message IDs

Every kolbasa message has an `id` — a 64-bit `bigint` assigned automatically when the message is stored. This document
explains how that `id` is structured so that it stays **unique within its queue across every node**, even though no node
coordinates with any other when minting one. That single property is what lets a row keep its `id` when it is relocated between
nodes, and what lets a standalone database grow into a cluster with no id migration at all.

An `id` belongs to its queue. Every queue table has a counter of its own, so two messages of different queues can have the same
`id`.

It applies to both deployment modes. On a single node the structure below is still present — a standalone database is simply a
cluster of one — so the same id layout is in force from day one. For the cluster-level routing that *uses* these ids, see
[Cluster architecture.md](Cluster%20architecture.md).

## Anatomy of an `id`

The `id` column is a 64-bit `bigint` with a deliberate internal structure:

```
 bit 63        bits 62..53                       bits 52..0
┌──────┬───────────────────────────┬────────────────────────────────────────────┐
│ sign │      bucket (10 bits)      │               value (53 bits)               │
│  = 0 │   node-of-origin: 0..1023  │    counter of one queue table on the node   │
└──────┴───────────────────────────┴────────────────────────────────────────────┘
   1 bit          10 bits                              53 bits
```

- The **sign bit** is always `0` — ids are non-negative.
- The **bucket** (high 10 bits) identifies the node that minted the id. Each node is assigned a bucket `0..1023`, and its `id`
  identity column is bounded to that bucket's range: `[bucket << 53, (bucket << 53) | (2^53 − 1)]`. Those bounds are the
  `minvalue`/`maxvalue` you see on the `id` column in the generated DDL.
- The **value** (low 53 bits) is a counter within that bucket. Every queue table on the node has its own. The counter grows, but
  the ids don't show the order of the sends: every database connection takes 1000 ids at a time, so a message sent later through
  another connection can have a smaller `id`.

Because every node draws ids from a **disjoint** range, **each id is unique within its queue, on all nodes** — no cross-node
coordination is needed to avoid collisions. For example:

| `id` (decimal) | bucket (`id >> 53`) | value (`id & (2^53−1)`) |
|---|---|---|
| `1` | 0 | 1 |
| `9007199254740992` | 1 | 0 |
| `9007199254740993` | 1 | 1 |

The first row is bucket 0 (a standalone node, or node 0 of a cluster); the next two are the first ids minted by bucket 1.

> **Bucket is not shard.** This is the one easy confusion in a cluster. The **bucket** (these high `id` bits) records *which node
> minted the message*; the **shard** (the separate `shard` column — see [Cluster architecture.md → Shards](Cluster%20architecture.md#shards))
> records *which node the message is routed to*. They are numbered over the same `0..1023` range and share nothing else — they are
> chosen independently, at different times, for different reasons. A message minted by node-bucket 5 can carry shard 900. Routing
> is purely a matter of the **shard**; the bucket only governs id uniqueness.
>
> In practice the bucket is an internal detail — neither operators nor application developers need to reason about it. The only
> placement decision that is yours to make is how to spread data across **shards**; the bucket takes care of itself.

## How buckets are assigned

**Buckets are assigned automatically, once.** A cluster node's bucket lives in its `q__node` table (the same internal table that
holds the node's identity), and you never set it by hand. It is written when the node's `q__node` table is created, and it never
changes after that:

- **A standalone database** has no `q__node` and uses bucket `0`. One used by an older kolbasa has a `q__node` with bucket `0`:
  older versions created it along with the queues.
- **A cluster node** gets its bucket when butcher sets it up (see [Butcher.md → Node ids](Butcher.md#node-ids)): the lowest
  bucket that no other node uses and that no message in the cluster has an id from. A removed node's messages live on in the
  other nodes with their ids, and keep its bucket taken while any of them is left.
- **A node that already has a `q__node` table** keeps whatever bucket it was first given. A standalone database of an older
  kolbasa that joins a cluster keeps bucket `0`. One without `q__node` gets its bucket like any new node: its own messages keep
  bucket `0` taken.

The application's `Cluster` gives no node a bucket and changes none: it refuses a node without an id, so every node of a
cluster has been set up by butcher.

**Two nodes with one bucket.** This doesn't happen on its own, only by hand: a copied database, for example. The cluster keeps
working: a message is found by its id *and* its shard, so a delete or an update never hits a message of the other node. But
`move-data` between those two nodes finds messages whose id the target already has:

- **The other message has another shard.** The moved message gets a new id on the target, and butcher prints the old and the new
  one, see [Butcher.md → move-data](Butcher.md#move-data).
- **The other message has the same shard.** `move-data` can't tell it from a message that it has already copied, so the message is
  deleted from the source and **lost**.

To fix it, give one of the nodes a bucket that no node uses and no message has an id from: change `identifiers_bucket` in its
`q__node`, then run schema generation on it, which repoints the `id` identity at the new range with an `ALTER SEQUENCE`
(`minvalue`/`maxvalue` and a `restart`). Its old messages keep their ids, so wait until they are processed before you move shards
between the two nodes.

**Uniform with standalone mode.** This layout is identical in standalone and cluster deployments — a standalone database simply
occupies **one bucket** (`0` by default, so all its ids share the same high bits). This is what lets a standalone queue become
a cluster member with no id migration: the ids it minted on day one already have their bucket, and no other node uses it.

> **Caution — this is "grow," not "merge."** If you try to **merge two databases that were each previously run standalone**,
> both have rows in bucket `0` (each minted ids `0, 1, 2, …` in its own isolated counters), so their ids collide: two nodes with
> one bucket, as above, and a new bucket for one of them fixes only its future ids. The "grow into a cluster with no id
> migration" guarantee applies to taking **one** standalone database and adding fresh nodes around it — not to stitching
> multiple pre-existing standalone deployments together. The steps of growing one are in
> [Cluster architecture.md](Cluster%20architecture.md#from-a-standalone-database-to-a-cluster).
