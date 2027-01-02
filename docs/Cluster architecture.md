# Cluster architecture

This document describes what changes when you run kolbasa across **multiple PostgreSQL nodes** — the shard model, how produce and
consume are routed, where the cluster topology lives, and how shards migrate between nodes.

It assumes you've read [Architecture.md](Architecture.md) for the single-node model. The single-node concepts — queues, tables,
meta-fields, the message lifecycle, deduplication, DLQ/archive, sweep — are **not** re-explained here; a cluster is many
single-node databases with a thin routing layer on top. This doc covers only that layer. For operating a cluster (the `butcher`
CLI), see [Butcher.md](Butcher.md).

## Table of Contents

1. [From single node to cluster](#from-single-node-to-cluster)
2. [Enabling cluster mode in code](#enabling-cluster-mode-in-code)
3. [Shards](#shards)
4. [Cluster topology](#cluster-topology)
5. [Message routing](#message-routing)
6. [The cluster roles](#the-cluster-roles)
7. [Shard migration](#shard-migration)
8. [Schema consistency](#schema-consistency)
9. [Failure modes](#failure-modes)
10. [Expansion and shrinking](#expansion-and-shrinking)

---

## From single node to cluster

A single PostgreSQL node gives you the entire kolbasa feature set. Clustering exists for one reason: to scale write/read
throughput beyond what one database can handle, by **partitioning messages across several independent PostgreSQL nodes**.

The design goal is that clustering is *layered cleanly on top of* the single-node model, not woven into it:

- Each node is an ordinary kolbasa database — the same tables, the same schema, the same behavior described in
  [Architecture.md](Architecture.md). All it has on top is its own id and a copy of the shard map. It keeps them for the clients
  and does no routing itself.
- The cluster layer is a small amount of routing logic — pick a node to write to, read from the nodes that own data — plus one
  small table, the shard map. It records which node currently owns which partition, and every node keeps a copy of it.
- A standalone database is just a cluster of size one. The message-`id` layout (see [Message IDs.md](Message%20IDs.md)), the
  `shard` column, all of it is present from day one, so **a standalone queue can grow into a cluster without rewriting any rows or
  reshaping any table**. (The only schema change is an instant `ALTER SEQUENCE` that narrows the `id` identity to the node's own
  unique id range; existing rows are untouched and stay valid. It is applied automatically by kolbasa's schema update — no manual
  step.)

```
   Single node                Cluster (3 nodes)
   ───────────                ─────────────────

   ┌───────────────┐          ┌────────────────────┐   ┌────────────────────┐   ┌────────────────────┐
   │  PostgreSQL   │          │      node-01       │   │      node-02       │   │      node-03       │
   │               │          │      q_orders      │   │      q_orders      │   │      q_orders      │
   │   q_orders    │          │                    │   │                    │   │                    │
   │  (all rows)   │          │     342 shards     │   │     341 shards     │   │     341 shards     │
   │               │          │  0, 3, 6, 9, ...   │   │  1, 4, 7, 10, ...  │   │  2, 5, 8, 11, ...  │
   └───────────────┘          └────────────────────┘   └────────────────────┘   └────────────────────┘
                                         └───────────────────────┼───────────────────────┘
                                                  one logical "orders" queue
```

Everything below describes the right-hand side.

There is **no broker and no coordinator process** in front of those nodes. kolbasa is a library embedded in each of your
services, and that library *is* the routing layer. The client side barely changes between the two modes — the same services
embed the same library; only the number of databases they connect to grows.

**Before — standalone.** Every service embeds kolbasa and talks to a single database:

```
   ┌─────────────────┐   ┌─────────────────┐   ┌─────────────────┐
   │ orders-service  │   │ billing-service │   │ worker-service  │
   │                 │   │                 │   │                 │
   │   ┌─────────┐   │   │   ┌─────────┐   │   │   ┌─────────┐   │
   │   │ kolbasa │   │   │   │ kolbasa │   │   │   │ kolbasa │   │
   └───┴────┬────┴───┘   └───┴────┬────┴───┘   └───┴────┬────┴───┘
            │                     │                     │
            └──────────┬──────────┴──────────┬──────────┘
                                  │   all services talk to
                                  ▼   the one database
                         ┌─────────────────┐
                         │   PostgreSQL    │
                         │  (single node)  │
                         └─────────────────┘
```

**After — cluster.** The same services, but now each service's kolbasa connects directly to every node and routes each message
itself:

```
   ┌─────────────────┐   ┌─────────────────┐   ┌─────────────────┐
   │ orders-service  │   │ billing-service │   │ worker-service  │
   │                 │   │                 │   │                 │
   │   ┌─────────┐   │   │   ┌─────────┐   │   │   ┌─────────┐   │
   │   │ kolbasa │   │   │   │ kolbasa │   │   │   │ kolbasa │   │
   └───┴────┬────┴───┘   └───┴────┬────┴───┘   └───┴────┬────┴───┘
            │                     │                     │
            └──────────┬──────────┴──────────┬──────────┘
                       │  every service's kolbasa
                       │  connects to every database node
            ┌──────────┴──────────┬──────────┴──────────┐
            │                     │                     │
   ┌────────┴────────┐   ┌────────┴────────┐   ┌────────┴────────┐
   │     node-01     │   │     node-02     │   │     node-03     │
   │   PostgreSQL    │   │   PostgreSQL    │   │   PostgreSQL    │
   └─────────────────┘   └─────────────────┘   └─────────────────┘
```

## Enabling cluster mode in code

Going from standalone to cluster is a **construction-time change only**. Each of the four
[operational roles](Architecture.md#operational-roles) is an **interface** with two implementations — a `Database*` one backed by
a single `DataSource`, and a `Cluster*` one backed by a `Cluster`. Your application code holds the *interface* type, so once the
object is built, every call is identical in both modes:

```
                     ┌──────────────┐
   your code  ──►    │   Producer   │   (the interface)
   holds this        └──────┬───────┘
                 ┌──────────┴─────────┐
                 ▼                    ▼
        ┌──────────────────┐ ┌─────────────────┐
        │ DatabaseProducer │ │ ClusterProducer │
        │   (standalone)   │ │    (cluster)    │
        └──────────────────┘ └─────────────────┘
```

`Consumer`, `Mutator`, and `Inspector` follow the identical shape — each is an interface with a `Database…` and a `Cluster…`
implementation (`DatabaseConsumer`/`ClusterConsumer`, `DatabaseMutator`/`ClusterMutator`, `DatabaseInspector`/`ClusterInspector`).

So the only thing that changes between modes is which implementation you construct.

**Standalone** wires a role to a single `DataSource`:

```kotlin
val producer: Producer = DatabaseProducer(dataSource)
val consumer: Consumer = DatabaseConsumer(dataSource)

producer.send(orders, message)
val messages = consumer.receive(orders, limit = 100)
```

**Cluster** introduces one new object — a `Cluster` — built from the **list** of per-node `DataSource`s and the list of your
queues, and then builds the roles from that `Cluster` instead of from a raw `DataSource`:

```kotlin
// One DataSource per node — the cluster connects to all of them — and the queues it creates on every node.
val cluster = Cluster(listOf(nodeA, nodeB, nodeC), listOf(orders))

// Start the background poll that keeps each client's view of the
// shard-ownership map fresh (see "Cluster topology").
val updater = ClusterTopologyUpdater(cluster)
updater.start()

val producer: Producer = ClusterProducer(cluster)
val consumer: Consumer = ClusterConsumer(cluster)

// Identical from here on — same interfaces, same calls.
producer.send(orders, message)
val messages = consumer.receive(orders, limit = 100)
```

That is the whole migration of application code: build a `Cluster`, start a `ClusterTopologyUpdater` on it, and replace
`DatabaseProducer`/`DatabaseConsumer` with `ClusterProducer`/`ClusterConsumer`. The `Mutator` and `Inspector` roles have the same
treatment (`ClusterMutator`, `ClusterInspector`) — see [The cluster roles](#the-cluster-roles). Everything else in this document
explains what that `Cluster` object does on your behalf.

**Set the cluster up first.** Before the first start, every node needs its id and the cluster needs its shard map.
`butcher init-cluster` does it (see [Butcher.md](Butcher.md#init-cluster)), and so does the same call from code:

```kotlin
val admin = ClusterAdmin(mapOf(NodeId("node-01") to nodeA, NodeId("node-02") to nodeB, NodeId("node-03") to nodeC))
admin.initCluster()
```

On a cluster that is set up it does nothing, so the code can run it on every start. Without it, `updater.start()` throws: a
`Cluster` refuses a node without an id, and a cluster without a shard map. Unlike butcher, `initCluster()` asks nothing about a
node that already holds messages: read `planInitCluster()` first, see
[Butcher.md → The same thing from code](Butcher.md#the-same-thing-from-code).

If the ids don't matter to you, give only the data sources:

```kotlin
ClusterAdmin.initCluster(listOf(nodeA, nodeB, nodeC))
```

A node that has its id keeps it. A new node gets `node-0001`, `node-0002` and so on: the lowest number no id has, the new nodes
in the order of the list. Another prefix goes in the second argument, `ClusterAdmin.initCluster(nodes, "db-")`, and
`ClusterAdmin.planInitCluster(nodes)` reports the same thing without writing it.

### One `Cluster` object per kolbasa cluster

A `Cluster` object represents exactly one kolbasa cluster — the set of PostgreSQL nodes you pass into it. It is a long-lived
object that holds a connection (`DataSource`) to **every** one of those nodes and a copy of the
[shard-ownership map](#cluster-topology), which a `ClusterTopologyUpdater` keeps fresh, so it is **not** something to build per
request, per queue, or per operation:

- **One object covers the whole cluster.** A `Cluster` is not scoped to a queue (queues are passed to each `send`/`receive` call,
  not to the `Cluster`) and not scoped to a node (it holds them all). The same instance serves every queue across the entire node
  set, however many there are.
- **Create it once, at startup, and share it.** Build the `Cluster` and start a `ClusterTopologyUpdater` on it during application
  bootstrap — usually registered as a singleton in your dependency-injection container (Spring, Guice, Koin, …) — then inject it
  wherever roles are built. The `ClusterProducer` / `ClusterConsumer` / `ClusterMutator` / `ClusterInspector` wrappers are cheap,
  so creating one is never a problem — but in practice they are best treated the same way: build each once and keep it for the
  life of the application, since a single role instance already handles every queue and every node. You would keep more than one
  of the same role only to pin different defaults — e.g. two `ClusterProducer`s carrying different `ProducerOptions` — since those
  options are fixed when the wrapper is built. The heavyweight, shared thing they all point at is the one `Cluster`.
- **Close the updater when you are done with it.** `ClusterTopologyUpdater.close()` stops the background refresh. It matters
  when the updater lives shorter than the JVM, in tests for example. Spring, for example, calls it on its own when the context
  closes, since the updater is `AutoCloseable`. The `Cluster` itself has nothing to close: the roles keep working on the last
  map read, and the `DataSource`s are yours.

You only need more than one `Cluster` object if your application genuinely talks to more than one *separate* kolbasa cluster — one
object per cluster. That is uncommon in practice: because a single cluster scales out to 1024 nodes, most applications grow their
one cluster rather than run several side by side.

## Shards

A **shard** is a logical partition of a queue, numbered `0..1023` (10 bits → up to 1024 nodes' worth of partitioning). Every
message carries a `shard` value in its `shard` column. Shards are the unit of distribution and of migration.

> **Shards are a cluster concern, but adopt them from day one.** A shard selects *which node* a message lands on, so on a single
> node there is nothing to route and the selection has no effect yet — every row is stored with shard `0`. That is exactly why
> it's worth writing shard-aware code now anyway: choose a `ShardStrategy`, and pin shards where
> [co-location](#how-a-messages-shard-is-chosen) will matter. It costs nothing on one node, and when you later add nodes that same
> code immediately starts routing — no rewrite, no change to how you send.

A few properties:

- **Shards have no physical existence.** There is no table per shard. "The data of shard N" simply means "rows whose `shard`
  column equals N," spread across whatever queue tables exist. A shard is a label, not a container.
- **There are always exactly 1024 shards**, fixed. You do not create or destroy them; you only change *which node owns* each one.
  Growing the cluster moves shards between nodes; it never changes their number.
- **Each shard is owned by exactly one node** in the steady state — that node both stores new messages for the shard and is read
  from for it. (During [migration](#shard-migration) ownership is split transiently between two nodes; see below.)

### How a message's shard is chosen

The shard follows the same **override hierarchy** as every other producer setting (see
[Architecture.md → The override hierarchy](Architecture.md#the-override-hierarchy)): a broad default, narrowed where you need it,
where the **most specific layer that sets a value wins**.

```
ClusterProducer(shardStrategy = …)   this producer's default
  │
  └─ SendOptions.shard               this send() call (applies to its whole batch)
```

The lower layer *pins* a shard — you set it explicitly in `SendOptions`. The top layer, the producer's `ShardStrategy` (a
`ClusterProducer` constructor parameter), is the default that chooses a shard for any message you don't pin. To pin every
message of one producer, give it `Fixed(n)`:

| Strategy | Behavior |
|---|---|
| `Random` | A fresh random shard per `send()` call, the same for all its messages — spreads load evenly. |
| `Fixed(n)` | Always shard `n`. |
| `ThreadLocal` | A stable random shard per thread. |
| `ThreadLocalWithInterval(d)` | A per-thread shard that rotates every interval `d` (default 5 min). **This is the default.** |

Whichever layer supplies the value, any `Int` is accepted and normalized into the `0..1023` range.

Why would you reach for the overrides at all? Because a shard is the unit of **co-location**, and two single-node guarantees only
hold *within* one node:

- **Deduplication.** Unique indexes are per-table, so messages that must be deduplicated against each other must land on the same
  node — i.e. carry the same shard.
- **Ordering.** Ordered processing of related messages requires them on one node — again, one shard.

In both cases you derive the shard from whatever **business key** groups the related messages — for example `merchant_id`,
`sale_number`, `user_id`, or `tenant_id` — usually `SendOptions(shard = key.hashCode())`, so every message for the same entity
deterministically lands on the same shard, and therefore the same node.

These co-location concerns are why the `shard` column and the strategies exist even though they lie dormant on a single node (per
the note above). Writing shard-aware code up front costs nothing and means **no code changes** when you later cluster — only that
the shard you choose starts taking effect.

## Cluster topology

We now know there are 1024 shards and that each is owned by one node — but *which* node owns *which* shard is not fixed by any
rule. The assignment is arbitrary (it starts as an even spread) and changes over the cluster's life as shards migrate, so it
cannot be computed; it has to be written down somewhere every client can read. That record is the one piece of genuinely shared
state in a cluster.

It is the **shard ownership map**: for each of the 1024 shards, which node produces it and which node consumes it. It lives in an
internal table, `q__shard`, and every node keeps a copy of it:

```sql
create table q__shard(
    shard              int not null primary key,          -- 0..1023
    producer_node      varchar(100) not null,             -- node new messages are written to
    consumer_node      varchar(100),                      -- node read from for this shard (null while migrating)
    next_consumer_node varchar(100),                      -- migration destination (null while stable)
    revision           timestamptz not null,              -- hybrid logical clock: when the content last changed
    check (
        (producer_node = consumer_node      and next_consumer_node is null) or  -- stable
        (producer_node = next_consumer_node and consumer_node      is null)      -- migrating
    )
);
```

The `check` constraint encodes the only two legal states a shard can be in; it is impossible to store an illegal one. We come
back to those two states in [Shard migration](#shard-migration).

Every row also has a **revision**: when its content last changed. It is a simple kind of hybrid logical clock. It follows the
server's clock, but never goes back: a new revision is the current time or the latest revision in the table plus one
microsecond, whichever is later. So a new revision is always later than every revision already there, even when the server's
clock is behind. A trigger on the table, `q__shard_set_revision`, sets it, so an `update` made by hand gets one too. An `update`
that changes nothing keeps the old revision.

The revision is what keeps the copies in agreement: where two copies differ, the row with the later revision is the right one,
see below.

When butcher creates a new shard map (`init-cluster` or `init-shards`), every row gets the initial revision,
`1970-01-01 00:00:00+00`: the very first one, before any change. A shard that `init-shards` adds later, because no node had a
row for it, gets the same initial revision.

**A snapshot, for concreteness.** In a healthy three-node cluster every shard is in the stable state — `producer_node` and
`consumer_node` are equal and `next_consumer_node` is empty — with the 1024 shards scattered across the nodes:

```
 shard | producer_node | consumer_node | next_consumer_node | revision
-------+---------------+---------------+--------------------+-------------------------------
     0 | node-01       | node-01       | (null)             | 1970-01-01 00:00:00+00
     1 | node-03       | node-03       | (null)             | 2026-11-21 14:05:12.483021+00
     2 | node-03       | node-03       | (null)             | 1970-01-01 00:00:00+00
   ... | ...           | ...           | ...                | ...
  1023 | node-01       | node-01       | (null)             | 1970-01-01 00:00:00+00
```

Shard 1 was on `node-02` when butcher created the map, and was moved to `node-03` later, so its revision is the time of that
move. The other rows still have the initial revision.

The `*_node` columns hold **node ids**. Every node keeps its own id in its `q__node` table. A node that butcher sets up gets the
id from its config line (see [Butcher.md → Node ids](Butcher.md#node-ids)); a node of an older cluster, or a database used
standalone by an older kolbasa, has a random 16-character id. A row mid-migration looks different: `consumer_node` is null and
`next_consumer_node` names the destination — see [Shard migration](#shard-migration).

Every client process holds a **`Cluster`** object (`kolbasa.cluster.Cluster`) — it keeps a `DataSource` for every node and a
cached snapshot of this table, which all the routing below consults. A few things are worth knowing about how that snapshot is
managed:

- **Every node keeps a copy, and the newest row wins.** A `Cluster` reads the copies of all nodes and merges them row by row:
  for every shard, the row with the latest revision. If several copies have that revision but different nodes in it, the row
  of the node with the smallest id wins. So the choice is always deterministic: every client that reads the same copies picks
  the same row. The database is the only source: the map a client has in memory never wins over it.
- **The client brings the copies up to date.** After the merge every node gets the rows its copy lacks, or holds an older or
  another version of. A node without the table gets one. So a node that was down, restored from an old backup, or added a minute
  ago catches up by itself. If two copies have different rows with the same revision, the winning row gets a new revision, and
  every copy takes it.
- **A new cluster gets its map from butcher.** `init-cluster` gives every shard a node, in a stable state: the nodes take turns
  in the order of their ids, so the map starts out even, and every node gets a copy. A client never makes a map: with no map,
  or with a shard that no node has a row for, its refresh fails, see [Butcher.md → `init-shards`](Butcher.md#init-shards).
- **A refresh is cheap when nothing has changed.** It takes an md5 of every copy, computed by the node, and reads the rows only
  of a node whose md5 differs from the map it already has. If a node's `q__shard` can't be read, the refresh fails: a failed
  read is never taken for a missing table.
- **Clients discover the topology by polling.** That cached snapshot is refreshed on a timer — every
  `ClusterTopologyUpdaterOptions.interval` (default **1 minute**). There is no push or live subscription. The practical
  consequence: after an operator changes ownership (a migration step), it takes up to one refresh interval for every client to
  notice. During a migration nothing is lost because of this lag, but it is the reason for the check before the last step, see
  [Shard migration](#shard-migration).
- **A refresh also checks identity and updates the schema.** Every refresh reads the id of every node and refuses a node without
  one, see [Butcher.md → Node ids](Butcher.md#node-ids). The first refresh, at startup, also runs
  [schema generation](#schema-consistency) on every node, so all nodes share one schema before traffic flows. Later refreshes
  run it again only when the list of nodes or queues has changed, or when a statement failed the last time.

**Editing the map by hand.** The usual way to change the map is [butcher](Butcher.md), the cluster operator CLI, or the same
operations from code through `kolbasa.cluster.admin.ClusterAdmin` (see
[Butcher.md → The same thing from code](Butcher.md#the-same-thing-from-code)). In an emergency the map can also be edited by
hand, on any node. Run an `update` on its `q__shard`, for example to give shard 17 to `node-02`:

```sql
update q__shard set producer_node = 'node-02', consumer_node = 'node-02', next_consumer_node = null where shard = 17;
```

The trigger gives the row a new revision, so the clients take it on their next refresh and copy it to the other nodes. There is
nothing else to run. Two things to keep in mind:

- **Change rows with `update` only.** A row deleted on one node comes back from the other copies. A row deleted on all of them
  stops the refresh of every client, until `butcher init-shards` gives the shard a node again. A row of a shard outside
  0..1023 is never read.
- **An edit changes routing, not data.** The messages of shard 17 stay where they are. To move a shard that has messages, use the
  migration protocol, see [Shard migration](#shard-migration).

`butcher check-cluster --checks=shard-map` shows how the copies differ, see [Butcher.md](Butcher.md).

> **If a node is down.** Because the map is *cached* in every client, routing keeps working off the last snapshot — a brief
> outage of a node does not by itself stall producers or consumers. What stops is the *refresh*: each refresh reads from **all**
> nodes (it checks identity and updates the schema too), so if any node is unreachable, the whole refresh fails and the cached
> map is simply kept as-is. A failed refresh does not stop the updates: the `ClusterTopologyUpdater` schedules the next one
> anyway, and the map catches up as soon as every node answers again. No node is special: every one of them has the map. While
> any node is down, no client sees a migration.
>
> **If a node takes no writes**, a read-only one for example, the refresh still reads the map and the clients use it. Only the
> copy of that node can't be brought up to date. Once it lags behind, after any change, the refresh ends with an error, a warning
> in the log by default, and every next refresh tries again.

## Message routing

With shards and the ownership map in hand, routing is straightforward. Both directions consult the cached cluster topology.

### Produce path

```
producer.send(orders, msg)
        │
        ▼
  pick shard  ── most specific wins:
        │          SendOptions.shard      (this send() call, whole batch)
        │            else the producer's ShardStrategy  (its default)
        ▼
  shardMap[shard] → producer_node   (in-memory; the cached q__shard snapshot, not a query)
        │
        ▼
  INSERT the rows on that node
```

That INSERT is the whole produce path. The node assigns the row its `id` locally, with no round-trip or consensus with the other
nodes, yet the value is still unique within the queue across the cluster — so clustering adds nothing to the cost of an insert
(see [Message IDs.md](Message%20IDs.md) for how a node mints a cluster-unique id on its own).

If the shard's `producer_node` is **not a current member of the cluster** — for example the cached map still points at a node
that has since been removed — the producer does **not** fail. Rather than drop the message, it stores it on another node instead,
preferring one that currently has an active producer (and falling back to any node if somehow none do). The reasoning is "better
to store the message on the wrong node than to lose it". The cost is that no consumer receives it there: a consumer reads only
the shards its node owns. `butcher check-cluster --checks=misplaced-messages` finds such messages. To get them back, migrate
their shard to a node of the cluster: [move](#step-2--move) collects the messages of a shard from all nodes.

(This fallback is about the target node being *absent from the cluster topology*, not about a live connection failing. If the target
node is a known cluster member but its database is momentarily unreachable, the `send` surfaces that error normally — it is not
silently rerouted.)

### Consume path

```
consumer.receive(orders, limit)
        │
        ▼
  pick ONE node at random among the active-consumer nodes   (in-memory; the cached q__shard snapshot, not a query)
        │
        ▼
  receive from that node, restricted to the shards IT owns
        │
        ▼
  return those messages

consumer.delete(orders, ids)            ── acknowledgement
        │
        ▼
  shardMap[id.shard] → owning node, delete there   (in-memory; the cached q__shard snapshot, not a query)
        │
        ▼
  any ids still not deleted?  ── yes ──▶ retry the delete on ALL nodes
        │                                 (safety net for a shard that moved mid-flight)
        ▼
  return total deleted
```

Each `receive()` call talks to a **single** node and reads only the shards that node consumes; spreading calls over time spreads
consumption across the cluster. `delete()` (acknowledgement) is routed by the message's `shard` to its owning node; as a safety
net, any ids not deleted there (e.g. because a shard moved mid-flight) are retried against **all** nodes, so an ack is never lost
to a routing race.

## The cluster roles

The four [operational roles](Architecture.md#operational-roles) each have a cluster-aware implementation that wraps the
single-node roles and applies the routing above:

| Role | Cluster type | How it spans nodes |
|---|---|---|
| **Producer** | `ClusterProducer` | Routes each send to one node — the shard's `producer_node`. |
| **Consumer** | `ClusterConsumer` | Each `receive()` reads one node (its owned shards); `delete()` is shard-routed with an all-node fallback. |
| **Mutator** | `ClusterMutator` | By message id: shard-routed to the owning nodes, without the all-node fallback of `delete()`. A message that is not on the node of its shard is not changed, and comes back as `NotFound`. A message whose shard is migrating is not changed either, and the `MutateResult` doesn't have it at all. By filter: fans out across all nodes, since a filter can match anywhere. |
| **Inspector** | `ClusterInspector` | Fans out across **all** nodes and merges the per-node results — how depends on the method (see below). |

**How the Inspector merges.** Every `Inspector` method queries all nodes and combines the answers; the combine rule fits the
question:

| Method | Returns | Merge across nodes |
|---|---|---|
| `count` | `Messages` (per-state counts) | **Sum** each state (scheduled, ready, in-flight, retry, dead). |
| `size` | `Long` | **Sum**. |
| `distinctValues` | `Map<value, count>` | **Sum** counts for the same key, then re-sort and re-apply the `limit` to the merged map. |
| `isEmpty` | `Boolean` | **AND** — empty only if **every** node reports empty. |
| `isDeadOrEmpty` | `Boolean` | **AND** — same, for dead-or-empty. |
| `messageAge` | `MessageAge` | Field-wise: **max** `oldest` and `oldestReady` (the longest age wins), **min** `newest` (the most recent wins). |

The mental model — three routing patterns cover every operation:

- **Address by id → the owning node(s).** A `delete()`, or a `Mutator` call that names message ids, routes by each id's shard to
  the node that owns it.
- **Scan → fan out to all nodes, then aggregate.** A filter-based mutate or any `Inspector` query can match anywhere, so it hits
  every node and combines the results.
- **Produce, and each `receive()` → a single node.** A send goes to the shard's `producer_node`; a `receive()` reads one
  randomly-picked consumer node.

Everything each node does locally is exactly the single-node behavior from [Architecture.md](Architecture.md).

## Shard migration

Over a cluster's life you periodically need to change which node owns which shards. Perhaps you are **adding nodes** and want to
hand some shards to them; perhaps you need to **drain a node** — emptying it of all shards so you can reboot, upgrade, or retire
it; or perhaps load has drifted **unevenly** and you simply want to rebalance. All three reduce to the same primitive: moving
shards from one node to another. That primitive is **migration**.

Migration is the heart of cluster operations and the reason the `q__shard` columns are shaped the way they are. The whole protocol
is built on the two legal shard states from the `check` constraint [above](#cluster-topology):

```
STABLE                                   MIGRATING (node-01 → node-02)
──────                                   ─────────────────────────────
producer_node      = node-01             producer_node      = node-02   (already the destination!)
consumer_node      = node-01             consumer_node      = null
next_consumer_node = null                next_consumer_node = node-02
```

Read that carefully, because the migrating state is not the obvious one: **while a shard is migrating, new messages already go
to the destination, `node-02`, and the shard has no consumer at all.** Migration is a three-step operator workflow
(driven by [`butcher`](Butcher.md); here we describe only what each step does to the data model).

For example, shard #42 is located on `node-01`. Let's look at the data flows — produce and consume:

```
STABLE — shard #42 owned by node-01

            ┌────────────┐
            │   client   │
            │  producer  │
            │  consumer  │
            └──┬─────────┘
        produce│      ▲ consume
               ▼      │
          ┌───────────┴─┐        ┌─────────────┐
          │   node-01   │        │             │
          │  produce ✓  │        │   node-02   │
          │  consume ✓  │        │             │
          └─────────────┘        └─────────────┘

     Produce writes to node-01; consume reads from node-01.
     node-02 is part of the cluster but doesn't handle shard #42.
```

Now suppose we start migrating shard #42 from `node-01` to `node-02`. The data flows change:

```
MIGRATING — shard #42 moving node-01 → node-02  (after `prepare`, before `finalize`)

            ┌────────────┐
            │   client   │
            │  producer  │
            │  consumer  │
            └─┬────────┬─┘
      consume │        │ produce
              ✗        └──────────────┐
        (no consumer)                 ▼
          ┌──────────────┐   move  ┌──────────────┐
          │   node-01    │ ──────▶ │   node-02    │
          │  produce  ✗  │ (drain  │  produce  ✓  │
          │  consume  ✗  │  rows)  │  consume  ✗  │
          │  (old rows)  │         │              │
          └──────────────┘         └──────────────┘

     Produce already writes to node-02; nobody consumes the shard until `finalize`.
     `move` drains #42's old rows from node-01 to node-02.
```

Once `finalize` completes, the shard is stable again — but now owned by `node-02`. The picture mirrors the first one, with
`node-02` in the old role of `node-01`:

```
STABLE (after migration) — shard #42 now owned by node-02

                                   ┌────────────┐
                                   │   client   │
                                   │  producer  │
                                   │  consumer  │
                                   └──┬─────────┘
                               produce│      ▲ consume
                                      ▼      │
          ┌─────────────┐        ┌───────────┴─┐
          │             │        │   node-02   │
          │   node-01   │        │  produce ✓  │
          │             │        │  consume ✓  │
          └─────────────┘        └─────────────┘

     Produce writes to node-02; consume reads from node-02.
     node-01 is part of the cluster but no longer handles shard #42.
```

### Step 1 — prepare

Flip the shard from stable to migrating: set `producer_node = node-02`, `consumer_node = null`, `next_consumer_node = node-02`.

After prepare:
- **New messages for the shard go to `node-02`.** Production has cut over.
- **The shard is consumed by no one.** Because `consumer_node` is `null`, no node lists this shard among the ones it reads.
- **The old rows still sit on `node-01`**, not yet moved.

A client notices all this with its next refresh, within a minute by default. Until then it works by the old map: it still sends
the messages of the shard to `node-01` and receives them from there.

What does "consumed by no one" feel like to a running consumer? Not an error and not a stall — a `ClusterConsumer.receive()` keeps
working normally; this shard simply contributes no rows, exactly as if it were an empty queue. All the messages of the shard wait
until the migration finishes and consumption resumes on `node-02`. (This is why you don't leave a shard in the migrating state
indefinitely — see [Failure modes](#failure-modes).)

### Step 2 — move

**Move** the shard's existing rows from `node-01` to `node-02` — it genuinely relocates them: each batch is copied to `node-02`
and then **deleted from `node-01`**, so the rows end up on `node-02` alone, not duplicated. Move looks for rows of the shard on
**all** the other nodes, not only on the old owner. This is the long-running step. It is **safe to re-run**: rows are inserted
with `ON CONFLICT DO NOTHING` and deleted from the source only after they are safely on the target, so an interrupted move can
simply be run again — already-moved rows are skipped and nothing is lost. One run repeats its passes until no rows of the
migrating shards are left on the source, so you don't have to repeat it yourself.

Two kinds of messages don't move as they are. butcher prints every one of them:

- **A message with a new id.** If a different message on `node-02` already has its id, the moved message gets a new one. Normally
  this doesn't happen: every node has its own range of ids. It happens when two nodes have one range, see
  [Message IDs.md](Message%20IDs.md#how-buckets-are-assigned).
- **A duplicate.** If `node-02` already has a live message with the same value of a unique meta field, that message stays and the
  one from `node-01` is dropped.

Move does not change `q__shard`. Producers are still writing to `node-02`; this step just brings the old messages of the shard
there from `node-01`.

### Step 3 — finalize

Return the shard to a stable state on the destination: set `consumer_node = next_consumer_node` (i.e. `node-02`) and
`next_consumer_node = null`. Now `producer_node = consumer_node = node-02` — the shard is fully owned by `node-02`, and
consumption of it resumes there.

### Where prepare and finalize write

Both of them change rows of `q__shard`, and they write the new rows to the copy of **every** node, all with one revision, newer
than any revision already there. Only those rows: the rest of a copy stays as it is, even if it lags behind.

They need a complete map: every node must have the table, and every shard must have a row in at least one copy. Otherwise they
refuse before changing anything. A copy that lags behind is fine, the newest rows are known from the other copies.

If a node doesn't take the rows, the other nodes do, and the change is in effect: the clients merge the copies, and the new rows
are the newest. The copy of that node catches up with the next refresh of an application, or with
`butcher sync-shards`.

### Multi-shard migrations

Each shard migrates independently — its row in `q__shard` is flipped on its own. An operator can therefore have many shards
mid-migration at once (e.g. moving a third of the cluster's shards to a new node). The steps above apply per shard; `move`
naturally copies every shard currently in the migrating state, and `finalize` returns every migrating shard to stable.

> **Caution — finalize is global and does not verify the move.** Finalize promotes *every* shard that is currently in the
> migrating state, and it does not check that `move` actually finished copying. If you finalize before the data has fully moved,
> consumption resumes on the destination while un-moved rows are still on the source — and those rows are now owned by no one, so
> they sit unconsumed until you migrate that shard once more, to any other node. The safe sequence is always: prepare → move →
> check → finalize. Treat finalize as the point of commitment. The check is `butcher check-cluster --checks=misplaced-messages`,
> it shows what is still on the source. A client with an old map can send a message there even after the move: then run move
> again.

## Schema consistency

Because a consumer may read from any node and a shard's data may be moved between nodes, **every node must carry the same kolbasa
schema** — the same queue tables, with the same columns and indexes. If `node-01` has a `meta_priority` column and `node-02`
doesn't, a message moved or routed between them can't be stored consistently.

kolbasa keeps schemas aligned for you: when a `Cluster` starts up, and later when its list of nodes or queues changes, it runs
the normal [schema generation](Architecture.md#schema-generation-and-migration) against every node, so the queues you declare are
created everywhere with the same shape. Divergence generally arises only from out-of-band changes (a node restored from an old backup, a
manual `ALTER`, a node that missed a deploy).

A statement of that schema can fail on a node: say, the node already has a table with the queue's name that isn't a queue
table, or the database user lacks a permission. That doesn't stop the topology update. The new map is in use anyway, and
`Cluster.updateTopology()` returns a `ClusterSchemaResult` with what the schema did on every node. The next update runs the schema
again, until every statement goes through, so once you fix the cause, the tables appear on their own. A
`ClusterTopologyUpdater` reports every such failure to its `TopologyUpdateErrorHandler`, a warning in the log by default.

Two consistency notions matter operationally, both surfaced by [`butcher`](Butcher.md)'s checks:

- **Cross-node schema divergence.** Every kolbasa table that exists anywhere should exist on every node with the same shape. The
  check compares columns, indexes, and the *presence* of the `id` identity — but **not** the identity's value range, which is
  deliberately different on each node (that's the per-node [bucket](Message%20IDs.md)). A node missing a table, or one
  whose table has different columns/indexes, is reported as a divergence.
- **Orphan tables.** A companion table (`_dlq` or `_arc`) whose **main queue table is missing on the same node**. This usually
  means a queue was dropped or only partially created on that node. Orphans are detected per node.

What happens at runtime if schemas *do* diverge: before it copies anything, `move` compares every table on the nodes that have
it, but only the **number** of columns and the **number** of indexes. If they differ, it fails, because copying would risk silent
data loss. It doesn't notice a column with another name or type, or a table that is missing on a node. The schema-consistency
check does, so run it before a migration. Ordinary produce/consume against a node simply use whatever schema that node has —
which is why a missing column on one node manifests as errors or missing data rather than a clean failure, and why the
schema-consistency check is the right place to catch it early.

## Failure modes

| Situation | What happens |
|---|---|
| A node is **unreachable during produce** | Routing is by the cached map, not by live probing, so a *known* node that is simply down is still chosen and the `send` fails (the caller can retry). Redirection happens only when the shard's `producer_node` is **absent from the cluster map** (e.g. a removed node) — then the message is stored on another node instead of lost, and waits there until its shard is migrated, see [Produce path](#produce-path). |
| A node is **unreachable during consume** | Each `receive()` picks one consumer node from the map at random, without checking reachability first; if that node happens to be down, that call fails. A subsequent `receive()` re-rolls and may land on a healthy node. Messages on the down node are not lost — they wait until it returns. |
| A node is **unreachable during `move`** | The move can't drain that node's rows; re-run it once the node is back. Because move is re-runnable, an interruption is harmless. |
| A node is **unreachable during a topology refresh** | The whole refresh fails, and the client keeps its old map until the next refresh. The error goes to the `TopologyUpdateErrorHandler`, a warning in the log by default. The first refresh, at startup, throws instead: without a map the cluster can't work. |
| A node **takes no writes** (read-only, disk full) | The refresh reads the map and the new topology is in use. Bringing that node's copy of the map up to date fails, so the refresh ends with an error — a warning in the log by default — and every next refresh tries again. `prepare` and `finalize` write the other nodes and report the failed one. |
| **Copies of the shard map differ** | Normal for up to one refresh after a change by hand or by butcher. The clients use the newest rows of all copies and bring the copies up to date. With no application running, `butcher sync-shards` does the same. |
| A **schema statement fails** on a node | The refresh goes on: the new map is in use. The failure goes to the `TopologyUpdateErrorHandler`, a warning in the log by default, also on the first refresh at startup. Every next refresh runs the schema again until it goes through. A direct `cluster.updateTopology()` returns them in its `ClusterSchemaResult` instead. |
| **Stale cluster topology** (between refreshes) | A client may briefly route by an old map after an operator changes ownership. The protocol tolerates the common cases: produce falls back when the map names a node that no longer exists, `delete()` broadcasts to all nodes for any ids its shard-routing missed, and a migrating shard reads as empty rather than wrong. One case is left to you: a message sent to the old node after the move, see *Messages on a wrong node* below. |
| **Schema divergence** between nodes | Detected by the schema-consistency check. `move` refuses to copy a table only if the number of its columns or indexes differs. Fix by re-running schema generation (or restoring the missing objects) on the lagging node. |
| Messages **on a wrong node**, not on the node of their shard | No consumer receives them, but they are not lost. Finalize ran before all the data was moved, a client with an old map sent a message to the old node after the move, or the owner of the shard was not in the cluster when the message was sent. `butcher check-cluster --checks=misplaced-messages` finds them. To get them back, migrate their shard to any other node: `move` collects the messages of a shard from all nodes. |
| Shard **left in migrating state** too long | None of its messages are consumed until finalize: neither the old ones on the source node nor the new ones on the destination. Not data loss, but a growing backlog — finish the migration. |

## Expansion and shrinking

Both cluster-resize operations are just migrations, framed differently. (The operator commands live in [Butcher.md](Butcher.md);
here is the architectural shape.)

**Expansion — add a node.**

1. Stand up a new PostgreSQL database, add its line to the butcher config and run `butcher init-cluster`: the node gets its id,
   its bucket and a copy of the shard map, see [Butcher.md](Butcher.md#init-cluster). Then add it to the cluster's node list. It
   owns no shards yet. (Do it in this order: a `Cluster` refuses a node without an id, and its topology updates fail until the
   node has one.)
2. Create the kolbasa schema (all your queue tables) on the new node, so it can hold data once shards migrate in. Any of three
   ways works — pick whichever fits how your application is wired:
   - **Do nothing — let the `Cluster` do it.** The easiest option *if you supplied the node list as a dynamic supplier*
     (a `Supplier<List<DataSource>>`) that already returns the new node. The `Cluster` re-reads the supplier on every refresh (every
     minute by default), so within one interval it picks up the new node and runs schema generation against it — the whole schema
     appears on the new node with no action from you. (You can force it immediately with `cluster.updateTopology()` instead of
     waiting for the tick.) This only creates queues if the `Cluster` was given a non-empty list of queues; an empty list means
     it manages routing only and leaves schema to you, via one of the next two options.
   - **Generate it directly.** Call `SchemaHelpers.createOrUpdateQueues(newDataSource, queues)` against the new node's
     `DataSource` — the same call kolbasa makes internally.
   - **Just restart.** If your application creates its queues at startup (the common pattern), restarting it against the enlarged
     node list creates the schema on the new node as a side effect of normal bootstrap.
3. Move a part of the shards to it. `butcher rebalance-cluster` does it in rounds, until the 1024 shards are spread evenly over
   the now-larger set of nodes. Or choose the shards yourself and run the steps by hand: prepare → move → check → finalize.
4. After a `rebalance-cluster`, wait for one refresh of the clients and run `butcher check-cluster --checks=misplaced-messages`:
   a client with an old map could send a message to the old node after the move. [Failure modes](#failure-modes) says how to get
   such messages back.

```
   before (2 nodes)            after expansion (3 nodes)
   node-01: 512 shards         node-01: 342 shards
   node-02: 512 shards         node-02: 341 shards
                               node-03: 341 shards   ← migrated in
```

**Shrinking — remove a node.**

1. Move **all** of the node's shards onto the remaining nodes. `butcher drain-nodes` does it in rounds. By hand it is the same
   prepare → move → check → finalize, with a target among the nodes that stay.
2. Wait for one refresh of the clients, then make sure that the node owns no shards and holds no messages:
   `butcher check-cluster --checks=shard-balance,misplaced-messages`.
3. Remove the node from the node list of every application. Only then remove it from the butcher config and decommission the
   database: a client that still has the node in its list can't refresh the shard map without it.

```
   before (3 nodes)            after shrinking (2 nodes)
   node-01: 342 shards         node-01: 512 shards
   node-02: 341 shards         node-02: 512 shards
   node-03: 341 shards   ──►   (drained, then removed)
```

Nothing rebalances a cluster on its own: an operator decides when shards move. `butcher rebalance-cluster` and
`butcher drain-nodes` carry out a whole plan in one command, and `butcher check-cluster --checks=shard-balance` only shows it.
[Butcher.md](Butcher.md#worked-examples) has both operations step by step.

### From a standalone database to a cluster

A database that a standalone application has used holds messages already, all of them in shard `0`: a standalone producer uses no
other shard. Their ids come from bucket `0`, see [Message IDs.md](Message%20IDs.md). Such a database can become the first node of
a cluster, and new nodes join it the usual way. The order of the steps keeps every message readable:

1. **Find the database's id.** Run `select id from q__node` on it.
   - If the table is there, the database has an id already: an older kolbasa gave it a random one. Put that id on its
     line of the butcher config. Or rename it first, with `update q__node set id = 'node-01'`: nothing refers to the id while the
     database has never been part of a cluster.
   - If there is no table, the database has no id yet. Put any id on its line, and `init-cluster` gives it that id.
2. **Make it a cluster of one node.** Run `butcher init-cluster` with a config of that one line. The node gets every shard, so
   every message it holds is now in a shard it owns. A database that had an id keeps its bucket, `0`. One without an id gets the
   lowest bucket its messages don't use, `1`: the ids of its messages stay as they are, and no other node gets bucket `0` while
   any of them is left.
3. **Switch every application to `Cluster`**, with this one node. Do it before the first shard moves: a standalone producer
   writes every message to shard `0` of this database, and once shard `0` has moved, consumers read it on the other node only.
4. **Add the new databases.** Add their lines to the config and run `butcher init-cluster` again. They get their ids, the next
   free buckets and a copy of the shard map. Then add them to the node list of the applications.
5. **Move shards to them** with `butcher rebalance-cluster`. A migration moves the messages of a shard together with the shard,
   see [Shard migration](#shard-migration). Shard `0` moves in the first round, with all the messages that are left from the
   standalone time, and nobody reads them until that round ends. If there are many of them, wait until they are processed, and
   then start. The messages sent through `Cluster` are spread over all the shards already.

What doesn't work:

- **Setting the database up together with the new nodes in one go.** The shards are spread over all the nodes at once, and shard
  `0` goes to the node with the smallest id. If that is another node, the messages of this database are never read. butcher warns
  about this before it asks, see [Butcher.md](Butcher.md#init-cluster).
- **Merging two standalone databases.** Both hold messages in bucket `0`, so their ids collide, see
  [Message IDs.md](Message%20IDs.md).
- **Adding a database with messages to a running cluster.** Its messages are in shard `0`, and that shard belongs to another node
  already, so they are never read.

A standalone database without messages is the same as a new one: set it up together with the others.

From code, step 2 is `ClusterAdmin(mapOf(NodeId("node-01") to dataSource)).initCluster()`, and step 4 is the same call with every
node.

---

*See [Butcher.md](Butcher.md) — the operator CLI for running the checks and migrations described here.*
