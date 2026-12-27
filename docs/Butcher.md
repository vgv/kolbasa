# Butcher — the cluster operator CLI

`butcher` is the command-line tool for operating a kolbasa **cluster**: checking its health, and moving
shards between nodes to expand, shrink, or rebalance it. It is not part of the library API you call from
application code — it is a standalone tool an operator runs by hand (or from a runbook).

This guide assumes you understand the cluster model. If a term here is unfamiliar, read these first:

- [Architecture.md](Architecture.md) — the single-node model (queues, tables, meta-fields, DLQ/archive, sweep).
- [Cluster architecture.md](Cluster%20architecture.md) — what changes across multiple nodes (shards, the
  `q__shard` ownership map, routing, and the prepare → move → finalize migration protocol). **Butcher is the
  tool that drives that protocol**, so this guide and that doc are companions: the *why* lives there, the
  *how* lives here.

## Table of Contents

1. [Install](#install)
2. [The cluster config file](#the-cluster-config-file)
3. [The commands](#the-commands)
4. [Command reference](#command-reference)
5. [Worked examples](#worked-examples)
6. [Troubleshooting](#troubleshooting)
7. [The same thing from code](#the-same-thing-from-code)
8. [Limitations](#limitations)

---

## Install

butcher ships two ways. Both accept **identical** arguments, so every command in this guide works verbatim
whichever you choose.

### Docker (recommended)

```sh
docker pull ghcr.io/vgv/butcher:latest
```

The image's working directory is `/work`, so mount your current directory there and config-file paths behave
exactly as they would for a local jar. The full invocation — mount the current directory, run a command — is:

```sh
docker run --rm -v "$(pwd)":/work -w /work \
  ghcr.io/vgv/butcher:latest -c cluster.conf check-cluster
```

For **migrations** (anything that writes — prepare, move, finalize), pin a version instead of `:latest`. A
specific tag like `:1.2.3` always resolves to the same image, so it is the stable, reproducible choice. Since
`:latest` can be reassigned to a new build at any moment, pinning is worth it whenever a run actually matters —
it's exactly the "it worked yesterday" failure mode you don't want mid-migration:

```sh
docker run --rm -v "$(pwd)":/work -w /work \
  ghcr.io/vgv/butcher:1.2.3 -c cluster.conf prepare-migration --target=node-03 --shards=0,1,2
```

That `docker run …` prefix is a lot to type every time, so wrap it in a small script on your `PATH` that
forwards its arguments to the container:

```sh
#!/bin/sh
# /usr/local/bin/butcher
# Pin the tag (e.g. :1.2.3) for migrations; :latest is fine for read-only checks.
exec docker run --rm -v "$(pwd)":/work -w /work \
  ghcr.io/vgv/butcher:1.2.3 "$@"
```

```sh
chmod +x /usr/local/bin/butcher
```

After that, `butcher -c cluster.conf check-cluster` and friends just work — exactly the form used everywhere in
this guide.

### Fat jar (no Docker)

Download `butcher.jar` from the [latest release](https://github.com/vgv/kolbasa/releases/latest) and run it
with a JRE 17+:

```sh
java -jar butcher.jar -c cluster.conf check-cluster
```

Everywhere this guide writes `butcher <command>`, the jar equivalent is `java -jar butcher.jar <command>`.

### Verify the install

```sh
butcher --version        # or: java -jar butcher.jar --version
```

This prints the build version, so you can confirm which butcher you're running before a migration.

> **A note on connectivity.** butcher connects **directly to every PostgreSQL node** listed in your config
> file. Run it from somewhere that can reach all of them. It does not talk to your application; it talks to
> the databases.

## The cluster config file

Every command needs one or more **config files** describing the cluster's nodes. Each is given with `-c` (or
`--config`), **before** the command: `butcher -c cluster.conf check-cluster`. The format is a plain text file,
one node per line:

```
<node-id>  host=<host> port=<port> user=<user> password=<pwd> dbname=<db> [schema=<schema>]
```

A complete two-node example (`cluster.conf`):

```
# orders cluster
node-01  host=db01.internal port=5432 user=app password=secret dbname=orders schema=public
node-02  host=db02.internal port=5432 user=app password=secret dbname=orders schema=public
```

### Keys

| Key | Required | Default | Notes |
|---|---|---|---|
| `host` | **yes** | — | PostgreSQL host. |
| `dbname` | **yes** | — | Database name. |
| `port` | no | `5432` | — |
| `user` | no | driver default | — |
| `password` | no | driver default | — |
| `schema` | no | driver default | butcher-specific (not a libpq key); sets the connection's `currentSchema`. |

Other rules:

- The **node id** is the first whitespace-separated token on the line. It must match `[a-zA-Z0-9_.-]` and be
  at most 100 characters long. It is the node's own id, see [Node ids](#node-ids) below.
- Unknown keys are silently ignored (so you can keep extra annotations in the file).
- Values may be single-quoted to include whitespace or special characters: `password='p a s s'`.
- Lines starting with `#` and blank lines are ignored.

### Node ids

Every node has an id of its own. kolbasa keeps it in the node's `q__node` table, and it never changes. The id
on a line must be that id.

Every command checks this before it does anything else. If a node has another id than its line, the command
stops and changes nothing. The error shows the node's real id next to each wrong line.

[`init-cluster`](#init-cluster) gives a node with no id yet the one from its line, and so does
[`init-nodes`](#init-nodes). That is how a new node joins: add its line, then run `init-cluster`. It prints
`Initialized node <id>`, and gives the node its copy of the shard map. Every other command refuses a node
without an id.

Do this **before** the application's `Cluster` sees the new node. `Cluster` refuses a node with no id: every
topology update fails until the node has one.

A cluster that already runs has its ids already. To find them, run `select id from q__node` on each node, or
run `check-cluster` with any ids and read the error.

### Multiple files merge by node id

You can pass several config files, each with its own `-c`; butcher **merges them by node id** (union of keys,
and on a key collision the later file wins). The intended use is splitting **topology** from **secrets**:

`topology.conf` (commit to your repo):

```
node-01  host=db01.internal port=5432 dbname=orders schema=public
node-02  host=db02.internal port=5432 dbname=orders schema=public
```

`secrets.conf` (kept out of version control):

```
node-01  user=app password=s3cr3t-01
node-02  user=app password=s3cr3t-02
```

```sh
butcher -c topology.conf -c secrets.conf check-cluster
```

A shell alias saves typing them every time:

```sh
alias orders-butcher='butcher -c topology.conf -c secrets.conf'
orders-butcher check-cluster
```

## The commands

butcher has ten commands. `butcher --help` lists them in five groups, and so does this guide:

- **Diagnostics.** `check-cluster` reads the cluster and reports. It changes nothing.
- **Setup.** `init-cluster` sets up a new cluster, or a new node of one, with one question: it is `init-nodes`,
  `init-shards` and `sync-shards` in a row. `init-nodes` gives the new nodes their ids. `init-shards` gives a
  node to every shard that has none, and on a new cluster that creates the shard map. None of them moves
  anything.
- **Maintenance.** `sync-shards` brings the copies of the shard map on the nodes up to date. It moves nothing
  either.
- **Moving shards.** `rebalance-cluster` evens the shards out, `drain-nodes` empties nodes before they leave.
  These are the **high-level** commands: a loop over the three below, over a plan butcher works out itself.
- **Moving shards, step by step.** `prepare-migration`, `move-data` and `finalize-migration`: the single steps
  of a migration, run in order. These are the **low-level** commands.

| Command | Writes? | Safe to re-run? | Typical duration | When |
|---|---|---|---|---|
| `check-cluster` | no | yes | seconds | anytime — diagnostics |
| `init-cluster` | yes (only `q__node` of a new node, and `q__shard`) | yes — a cluster that is set up is left alone | seconds | a new cluster before the first application starts, or a new node before the application's `Cluster` sees it |
| `init-nodes` | yes (only `q__node` of a new node) | yes — a node with an id is left alone | seconds | a new node, before the application's `Cluster` sees it |
| `init-shards` | yes (only `q__shard`) | yes — a shard that has a row is left alone | seconds | a new cluster before the first application starts, or shards that lost their row on every node |
| `sync-shards` | yes (only `q__shard`) | yes — it writes only what is still missing | seconds | copies of the map that differ, with no application running |
| `rebalance-cluster` | yes (whole rounds) | yes — it reads the plan again and does what is left | minutes to hours | to even out a cluster |
| `drain-nodes` | yes (whole rounds) | yes — same | minutes to hours | to take nodes out of a cluster |
| `prepare-migration` | yes (only `q__shard`) | yes — re-run is a no-op if state is already set | seconds | start of a migration driven by hand |
| `move-data` | yes (source + target rows) | yes — `INSERT ... ON CONFLICT DO NOTHING`, deletes only rows it just copied | minutes to hours | after prepare, before finalize |
| `finalize-migration` | yes (only `q__shard`) | yes | seconds | once the data is fully moved |

**The five commands that move shards need a complete shard map.** Every node must have its `q__shard`
table, and every shard must have a row in at least one of them. Otherwise they refuse before they change
anything. With no shard map on any node the refusal is `There is no shard map on any node. Initialize the
cluster first`, and with gaps in the map it is `The shard map is not complete …`. A copy that lags behind the
others is fine: the newest rows are known from the other copies, see
[Cluster architecture.md](Cluster%20architecture.md#cluster-topology).

**A high-level command can do nothing the low-level ones cannot.** It works out the same plan that
`check-cluster --checks=shard-balance` reports. Then it takes a batch of shards off the plan and runs
prepare → move → finalize on them. Then it works the plan out again and takes the next batch, until there is nothing
left to move. That is all of it: no new operation on the data, no state of its own, nothing to clean up afterwards.

How the high-level commands are built:

```
                        ┌────────────────┐
                        │ check-cluster  │   reports, run anytime
                        └───────┬────────┘
                                │ both of these work out that same plan themselves
                ┌───────────────┴───────────────┐
                ▼                               ▼
      ┌───────────────────┐            ┌────────────────┐
      │ rebalance-cluster │            │  drain-nodes   │   high level: a loop of rounds
      └─────────┬─────────┘            └────────┬───────┘
                └───────────────┬───────────────┘
                                │ one round is exactly these three low-level commands, in order
                                ▼
    ┌────────────────────┐   ┌────────────┐   ┌─────────────────────┐
    │ prepare-migration  │──▶│ move-data  │──▶│ finalize-migration  │
    │  (flip metadata)   │   │ (move rows)│   │  (cut over routing) │
    └────────────────────┘   └────────────┘   └─────────────────────┘
        small write op         long-running        small write op
                               safe to re-run      point of no return
```

Two things make a high-level command worth using anyway. The plan for a big cluster is hundreds of shards
long, which is a long evening of copying flags by hand. And every round reads the plan afresh, so the loop never
works from a stale picture of the cluster.

Use the low-level commands for what the high-level ones deliberately do not do: choosing the shards
yourself, restricting which tables move (`move-data --include-tables`), stopping between rounds for hours,
or finishing a migration somebody else started.

Run `butcher <command> --help` to see that command's built-in help, or `butcher --help` for the list of
commands, grouped by what they are for, and for `-c` and the config file format. Neither needs `-c`. `butcher`
with no arguments prints that list and exits `0`: it is a question, not a failure.

> **Confirmation.** Every command that writes anything asks before it does, describing what is about to
> happen. `--yes` (or `-y`) skips the question. With no terminal to read an answer from — a pipe, a CI job —
> a command without `--yes` **fails** rather than assuming consent, so an unattended run has to say out loud
> that it means it.
>
> A high-level command asks **once**, before the first round, and prints the plan above the question. So
> answering no is also how you preview a plan: nothing has been touched yet.
>
> **Outcome and exit code.** Success ends with a green **"Completed successfully."** and exit `0`. Any
> failure prints `Error: <what went wrong>` (a usage error also prints the command's usage) and exits `1`.
> That holds for every failure, including the migration-specific ones — nothing reports itself as a stack
> trace. `check-cluster` has a third outcome: it ran and found something. It ends with a summary line of its
> own and exits `2` then, see [`check-cluster`](#check-cluster).

## Command reference

### `check-cluster`

```
butcher -c <file> check-cluster [--checks=<check,check,...>]
```

Inspection of the cluster. Safe to run at any time, it changes nothing. It is the one command that has no
`--yes` to forget. If `--checks` is omitted, every check runs; name several to run just those.

Like every command, it starts by confirming it can connect to **every** node in the config: one `select 1`
per node, before anything else happens. If any node is unreachable it stops and names each one by its id, with
the reason: the connection pool's own words first, and what the driver said under them.

Then, again like every command, it checks that every node has the id on its line (see [Node ids](#node-ids)).

The available checks:

| `--checks` value | What it reports |
|---|---|
| `shard-balance` | How the 1024 shards are spread across nodes, and a **proposed** minimum-movement rebalance if they are uneven. "Uneven" means by shard **count**: butcher does not look at how much data or traffic a shard carries. Proposes only — it does not move anything. |
| `schema-consistency` | Whether every kolbasa table exists on every node with the same shape (columns + indexes + identity *presence*). The per-node identity *value range* is meant to differ, so it is not compared. |
| `orphan-tables` | Companion `_dlq` / `_arc` tables whose main queue table is missing on the same node. |
| `migration-state` | Which shards are currently mid-migration (between `prepare` and `finalize`), grouped by destination node. |
| `shard-map` | How the copies of the shard map on the nodes differ from the newest rows: rows a copy lacks, older rows, rows with the same revision and other nodes, a node with no `q__shard` at all. Also shards that have no row on any node, rows of shard numbers outside `0..1023`, and shards given to a node that is not in the config. |
| `misplaced-messages` | Messages that are not on the node of their shard, so no consumer receives them: how many, by node and table. Counting stops at 1,000 messages per table. Messages that `move-data` has not moved yet are listed separately. |

Omitting `--checks` runs all of them, which is the default.

The report ends with one line that sums it up: `All checks passed.` in green, or, in yellow, the checks that
found something: `2 of 6 check(s) found something: shard-balance, shard-map.` The exit code says the same, so a
cron job or a CI step can act on it without reading the text:

| Exit code | Meaning |
|---|---|
| `0` | Every check passed. |
| `1` | The checks could not run: bad input, a node that can't be reached, ids that don't match, a node without an id, no shard map on any node. |
| `2` | The checks ran, and at least one found something. |

A check finds something whenever its first line is yellow. That includes states that are normal for a while:
copies of the shard map right after a change, shards in the middle of a migration, a new node that owns nothing
yet. To watch only what matters to you, name the checks: `check-cluster --checks=schema-consistency,orphan-tables`.

A new cluster has neither node ids nor a shard map, and `check-cluster` refuses it with exit code `1`, whichever
checks you name: there is nothing to check yet. [`init-cluster`](#init-cluster) sets it up.

The concepts behind each check — what "balanced" means, why schemas must match, what an orphan is — are
explained in [Cluster architecture.md](Cluster%20architecture.md#schema-consistency). This guide focuses on
reading the output, shown under [Worked examples](#worked-examples).

### `rebalance-cluster`

```
butcher -c <file> rebalance-cluster [--shards-per-round=<n>] [--yes]
```

Carries out the `shard-balance` plan. While the plan has anything in it: prepare a batch of at most
`--shards-per-round` shards, move their rows, finalize them, read the plan again. It ends when there is
nothing left to move, and prints the distribution the cluster ended up with.

`--shards-per-round` is the one real decision here. Between prepare and finalize the
shards of a round are consumed by **no** node, so their messages wait for the rows to arrive. A round of
ten leaves 1% of the queue unread at a time; a round of a thousand leaves all of it. Small rounds also fail
smaller: if something looks wrong you have moved ten shards, not three hundred. On the other hand, every
round costs its own prepare and finalize, so the whole rebalance takes longer. The default is 1: the
smallest pause and the slowest rebalance.

What it will not do:

- **It will not start while any shard is already migrating.** `move-data` and `finalize-migration` act on
  every migrating shard, not only on the ones the loop prepared. A rebalance would finalize somebody
  else's migration as a side effect, so it refuses instead. Finish that migration first (`move-data`, then
  `finalize-migration`) and run the rebalance again.
- **It has no `--include-tables` / `--exclude-tables`.** Skipping a table leaves its rows on the old node,
  and the finalize of the same round would hand the shard over without them. Those rows would never be read
  again. A filtered move is safe only when you decide yourself when to finalize, which means driving the
  low-level commands.

**Interrupting it is safe.** The rounds that finished are done, and the round that was running is
mid-migration. `check-cluster --checks=migration-state` shows which shards those are. `move-data` and then
`finalize-migration` complete that round, after which `rebalance-cluster` starts again and carries on.

The plan is the one `shard-balance` prints, so everything said about it there applies (see
[What trouble looks like](#what-trouble-looks-like)): it counts shards and nothing else. When the shards
carry very different amounts of data, look at the real numbers first and choose `--shards` yourself.

### `drain-nodes`

```
butcher -c <file> drain-nodes --nodes=<node-id,node-id,...> [--shards-per-round=<n>] [--yes]
```

Moves everything the listed nodes own onto the other nodes, in rounds, until they own nothing. That is the
state a node has to be in before it can leave the cluster. `--nodes` is required. It is a comma-separated
list, and a single node is fine. `--shards-per-round` means the same thing it means for `rebalance-cluster`,
with the same trade-off and the same default.

`--nodes` takes node ids, the same ids as in the config file.

**Only the shards of those nodes move.** The nodes that stay are left as they are, even if they are uneven
between themselves. A command asked to free some nodes has no business moving shards that have nothing to do
with them. So a drain can leave a lopsided cluster, with fewer nodes to spread over; `rebalance-cluster`
evens it out afterwards.

To remove several nodes, drain them in one run. Then every shard moves once. Draining them one after
another can move a shard twice: off the first node onto the second, then off the second.

It refuses a node that is not a member of the cluster, and refuses to drain every node (those shards would
have nowhere to go). Like `rebalance-cluster`, it will not start on top of a migration already in
flight, it has no table filters, and interrupting it is safe. See just above for all three.

To see the plan and do nothing, run it and answer `n`: the plan is printed above the question.

Draining is not removing. Afterwards the nodes are still in both config files, still reachable, still carrying
their now-unused tables. [Cluster shrinking](#cluster-shrinking--remove-a-node) has the rest of the
procedure, which is yours rather than butcher's.

### `prepare-migration`

```
butcher -c <file> prepare-migration --target=<node-id> --shards=<0,1,2,...> [--yes]
```

Marks the listed shards for migration to `--target`. Both flags are required. `--shards` is a comma-separated
list of shard numbers (0–1023).

`--target` is the destination node's id, as in the config file. You normally don't type it by hand —
`check-cluster --checks=shard-balance` proposes the moves and prints the exact `--target=…` to copy.

This updates **shard metadata only** — no data is copied. After it runs, for each listed shard:

- new messages are produced to the **target** node, and
- the shard is consumed by **no** node until you finalize (it reads as an empty queue in the meantime).

That is the **migrating** state described in
[Cluster architecture.md](Cluster%20architecture.md#shard-migration). Producers and consumers keep working
throughout; nothing blocks. Re-running with the same arguments is a no-op (the state is already set); re-running
with a *different* `--shards` list simply prepares those shards too.

butcher refuses two nonsensical requests up front:

- migrating a shard to the node that **already owns it** (`MoveToTheSameShardException`), and
- a `--target` that **isn't a known node id in the cluster** (`MoveToNonExistingNodeException`).

### `move-data`

```
butcher -c <file> move-data [--include-tables=<t1,t2,...>] [--exclude-tables=<t1,t2,...>] [--yes]
```

Moves the rows of every shard currently in the migrating state from their source nodes to the target. This is
the long-running step. It works table by table, in batches of 1000 rows: copy a batch into the target with
`INSERT ... ON CONFLICT DO NOTHING`, then delete those same rows from the source, and repeat until the source
holds no more rows for the migrating shards. It goes over the source nodes again and again until a pass moves nothing,
then takes the next table. At the end it looks at all the tables once more, and returns to those that still have rows.
So you don't have to repeat it yourself.

Two properties matter operationally:

- **It is safe to re-run.** The insert is idempotent (already-copied rows are skipped), and the delete only
  removes rows it just successfully copied. If a `move-data` is interrupted — crash, network blip, `Ctrl-C` —
  just run it again. It picks up where it left off. It has finished when it prints `Completed successfully.`
  The one exception is a message that gets a new id (see below): interrupted at the wrong moment, it can end up
  on the target twice, under two new ids.
- **It validates schemas first, but only roughly.** Before moving anything, butcher checks that every table to be
  moved has the same number of columns and the same number of indexes on all nodes that have it. On a mismatch
  it stops with `InconsistentSchemaException` rather than risk copying rows into a differently-shaped table. It
  doesn't notice a column with another name or type, or a table that is missing on a node. For that, run
  `check-cluster --checks=schema-consistency` before the migration.

Almost every message moves as it is, with its id. Two kinds of messages don't, and butcher prints a yellow line
for every one of them and a summary for the table:

```
Move table 'q_orders' from node-01 to node-02
q_orders: message 1052/16 from node-01 got a new id on node-02: 9007199254740992/16
q_orders: message 1077/16 from node-01 dropped as a duplicate of a message on node-02
Move table 'q_orders' from node-01 to node-02 finished, migrated rows: 2,499
q_orders: 1 message(s) got a new id, 1 duplicate(s) dropped
Move table 'q_orders' from node-01 to node-02
Move table 'q_orders' from node-01 to node-02 finished, migrated rows: 0
Completed successfully.
```

The last `migrated rows: 0` is the pass that found nothing more. In a terminal, a line at the bottom shows the progress
of the current table and disappears when the table is done. Without a terminal, in a pipe or a CI job, every batch prints
a line of its own instead.

- **A new id.** A different message on the target already has this id. It happens only if two nodes have one
  bucket, see [Message IDs.md](Message%20IDs.md#how-buckets-are-assigned). The id is printed as `id/shard`.
- **A duplicate.** The target already has a live message with the same value of a unique meta field. That message
  stays, the one from the source is dropped.

butcher doesn't save these ids anywhere. If your application stores message ids, keep the output:

```sh
butcher -c cluster.conf move-data --yes | tee move-data.log
```

`--include-tables` / `--exclude-tables` restrict which queue tables are moved (by table name). A cluster often
accumulates tables that aren't part of live traffic — abandoned queues, scratch/experimental ones, or tables
being investigated — and there's no point spending a long migration relocating their rows. These flags let you
skip such tables and move only the queues that actually matter:

```sh
# Move only the live queues, here `orders` with its DLQ and archive, and `payments` …
butcher -c cluster.conf move-data --include-tables=q_orders,q_orders_dlq,q_orders_arc,q_payments
# … or move everything except a scratch/abandoned table.
butcher -c cluster.conf move-data --exclude-tables=q_experiment_tmp
```

These are names of tables, not of queues. A queue's DLQ (`_dlq`) and archive (`_arc`) are tables of their own, so name
them too. The rows of a skipped table stay on the source node, and after `finalize-migration` nobody reads them there.

`move-data` does not touch `q__shard`. Routing is unchanged by it — production is already going to the target
(that happened at `prepare`); this step only drains the source's backlog across.

### `finalize-migration`

```
butcher -c <file> finalize-migration [--yes]
```

Returns every migrating shard to a stable state owned by its destination: it sets `consumer_node` to the
pending `next_consumer_node` and clears the latter. After this, the destination both produces and consumes
each migrated shard — the migration is complete and consumption resumes there.

Two things to internalize about finalize:

- **It is global.** It promotes *every* shard currently in the migrating state, not a selected subset. There
  is no `--shards` flag.
- **It does not verify the move.** It does not check that `move-data` actually finished. If you finalize while
  rows are still on a source node, those rows become owned by no one and sit unconsumed until you migrate that
  shard once more, to any other node. So finalize is the **point of commitment** — run it only after `move-data`
  has completed successfully.

The safe sequence is always: **prepare → move → check → finalize.** The check is
`check-cluster --checks=misplaced-messages`, it shows what is still on the source nodes. Even after a complete
`move-data` it can find something: an application learns about `prepare-migration` with its next topology refresh, and
until then it sends messages to the old node. So run the check at least one refresh after `prepare-migration`, which is
a minute by default. If it finds any messages, run `move-data` again.

### `init-cluster`

```
butcher -c <file> init-cluster [--yes]
```

Sets up a new cluster, or a new node of one. It is three commands in a row, with one question:
[`init-nodes`](#init-nodes) gives the nodes without an id their ids, [`init-shards`](#init-shards) gives a node
to every shard that has none, and [`sync-shards`](#sync-shards) brings every copy of the shard map up to date. It
has no options: for `--target` and `--shards`, run `init-shards` itself.

On a new cluster every node gets its id and the whole shard map, spread evenly. A new node of a running cluster
gets its id and a copy of the map. On a cluster that is set up already it prints `The cluster is initialized
already` and the report of `check-cluster --checks=shard-map`, and asks nothing, so the command is safe to run
again.

Before the question it prints what each step will do. On a two-node cluster that gets `node-03`:

```
node-03: gets its id, with bucket 2
1 of 3 copies of the shard map will be brought up to date
1 node(s) will get an id, 1 of 3 copies of the shard map will be brought up to date. Continue? [y/N]: y
Completed successfully.
Initialized node node-03
node-03: 1024 row(s) of the shard map changed
Shard map: all 3 copies are the same
```

A node that is not empty gets a warning before the question. On a cluster without a shard map:

```
node-03 is not empty: its queues hold messages. The cluster has no shard map yet, and the new map will give some
of the shards to other nodes. The messages of those shards on node-03 will never be read. Initialize the cluster
with this node alone first, then add the other nodes, see "From a standalone database to a cluster" in
https://github.com/vgv/kolbasa/blob/main/docs/Cluster%20architecture.md#from-a-standalone-database-to-a-cluster
```

That is how a database used without a cluster grows into one. `init-cluster` with a config of its line alone
gives it every shard. Then `init-cluster` with the full config gives the other nodes their ids and a copy of the
map, and `rebalance-cluster` moves shards to them together with their messages. A node that is not empty and has
no id yet gets a warning of its own when it joins a cluster with a map: the shards belong to other nodes already,
so its messages will never be read. The whole procedure is in
[Cluster architecture.md](Cluster%20architecture.md#from-a-standalone-database-to-a-cluster).

If a step fails, the steps after it don't run. Fix the cause and run the command again: it does only what is
still missing.

### `init-nodes`

```
butcher -c <file> init-nodes [--yes]
```

Gives every node that has no id yet the id from its line, see [Node ids](#node-ids). Run it for a new node,
before the application's `Cluster` sees it. A node that has its id already is left alone, so the command is safe
to run again.

A new node also gets its bucket: the lowest one that no other node uses and that no message in the cluster has an
id from. The bucket is the top bits of every message id the node creates, so that no two nodes create the same id,
see [Message IDs.md](Message%20IDs.md). The messages of a removed node live on in the other nodes with their ids,
so its bucket stays taken while any of them is left. If every bucket is taken, the command refuses before it
changes anything.

Before the question it prints what will happen:

```
node-03: gets its id, with bucket 2
node-01: has its id already
node-02: has its id already
1 node(s) will get an id. Continue? [y/N]: y
Completed successfully.
Initialized node node-03
```

If every node has its id already, it says so and asks nothing.

A node that is not empty and has no id yet gets a warning before the question:

```
node-03 is not empty: its queues hold messages. Other nodes will own some or all of the shards: a new cluster
spreads them over all its nodes, and in a working cluster they belong to the other nodes already. The messages of
those shards on node-03 will never be read, see "From a standalone database to a cluster" in
https://github.com/vgv/kolbasa/blob/main/docs/Cluster%20architecture.md#from-a-standalone-database-to-a-cluster
```

Such a node was used without a cluster, or has lost its `q__node`. Consumers read a shard only on the node that owns
it, so its messages of the shards that other nodes own will never be read. Its message ids are no risk: the node
doesn't get the bucket they come from, and neither does any other. Alone, with a config of one line, the node becomes
a cluster of one node, and that is safe, see
[Cluster architecture.md](Cluster%20architecture.md#from-a-standalone-database-to-a-cluster). The warning is not
a refusal: answer no to stop.

If a node has another id than its line, or a `q__node` table without its row, no node gets an id, see
[Node ids don't match](#node-ids-dont-match).

### `init-shards`

```
butcher -c <file> init-shards [--target=<node-id> [--shards=<0,1,2,...>]] [--yes]
```

Gives a node to every shard that has no row on any node. Without options, a shard goes to the node with the
fewest shards at that moment, the one with the smallest id on a tie. On a new cluster that is every shard: the
nodes take turns, so the map starts out even. This is how a new shard map is made.

Every node gets a `q__shard` if it has none, and the new rows. The rows have the oldest revision there is, so any
real row wins over them, see [Cluster architecture.md](Cluster%20architecture.md#cluster-topology). A shard that
has a row on some node is left alone, and so are copies that differ: that is [`sync-shards`](#sync-shards).
Applications don't do it: they refuse a map with a shard that has no row on any node, and their topology updates
fail until the shard has one. So the command is for a new cluster before the first application starts, and for
rows lost on every node.

Before the question it prints how many shards every node gets:

```
node-01: gets 342 shard(s)
node-02: gets 341 shard(s)
node-03: gets 341 shard(s)
1024 shard(s) will get a node. Continue? [y/N]: y
Completed successfully.
node-01: got 342 shard(s)
node-02: got 341 shard(s)
node-03: got 341 shard(s)
Shard map: all 3 copies are the same
```

If every shard has a row already, it prints `Every shard has a node already` and the report of
`check-cluster --checks=shard-map`, and asks nothing.

With `--target` the node is the one you name: it gets every shard that has no row on any node. With `--shards`
as well, it gets only those shards, and the other shards stay as they are. `--shards` needs `--target`. Every
listed shard must have no row on any node. A shard that has one has a node already, and changing it is a
migration, see [`prepare-migration`](#prepare-migration). If one of them has a row, the command refuses before
the question, and no shard gets a node:

```
Error: Shard(s) 700 have a node already. Initializing gives a node only to a shard that has none: to change the
node of a shard, migrate it
```

Use the options when you know where the messages of such shards are: rows lost on every node in a cluster that
works, for example. A shard whose messages are on `node-02` goes back to `node-02`.

A node that is not empty gets a warning before the question, when the cluster has no shard map yet and has
other nodes as well:

```
node-03 is not empty: its queues hold messages. The cluster has no shard map yet, and the new map will give some
of the shards to other nodes. The messages of those shards on node-03 will never be read. To grow a standalone node
into a cluster, give it every shard with --target=node-03, then rebalance the cluster, see "From a standalone
database to a cluster" in
https://github.com/vgv/kolbasa/blob/main/docs/Cluster%20architecture.md#from-a-standalone-database-to-a-cluster
```

Such a node was used without a cluster, so all its messages are in shard `0`. The new map gives shard `0` to the node
with the smallest id. Consumers read a shard only on the node that owns it, so if that is another node, those messages
will never be read.
With `--target=node-03` the node gets every shard, and its messages stay readable. `rebalance-cluster` then moves
shards to the other nodes together with their messages. The node that gets every shard is never warned about,
and neither is a node alone in its config. The warning is not a refusal: answer no to stop. On a cluster that
has a map already, every working node is not empty, and there is no warning.

A node that takes no rows doesn't stop the others. The command then fails with the name of that node. The new
rows are in effect once one node has them: once the node is back, run `sync-shards`.

### `sync-shards`

```
butcher -c <file> sync-shards [--yes]
```

Every node keeps a copy of the shard map, see
[Cluster architecture.md](Cluster%20architecture.md#cluster-topology). Applications bring the copies up to date
on every topology update, so while they run this command is rarely needed. It is for the times they don't:

- copies that differ while no application runs, a node restored from a backup during maintenance for example;
- a `prepare-migration`, `finalize-migration` or `init-shards` that a node did not take.

It does what an application does with the copies on a topology update:

- a node with no `q__shard` gets one;
- every copy gets the newest row of every shard. If copies hold different rows with the same revision, the row
  of the node with the smallest id wins, with a new revision.

It never gives a shard a node: a shard that has no row on any node stays without one, see
[`init-shards`](#init-shards). On a cluster with no shard map at all there is nothing to copy, and it refuses:

```
Error: There is no shard map on any node. Initialize the cluster first
```

Before the question it prints the same report as `check-cluster --checks=shard-map`, and the question says how
many copies change:

```
1 of 3 copies will be brought up to date. Continue?
```

If the copies are all the same already, it says so and asks nothing. Afterwards it prints how many rows changed
on every node, and the report read back.

Two things it leaves alone, because only you know what they should be: rows of shard numbers outside
`0..1023`, and shards given to a node that is not in the config. `check-cluster --checks=shard-map` lists both.

A node that takes no rows doesn't stop the others. The command then fails with the name of that node. Run it
again once the node is back: it writes only what is still missing.

## Worked examples

The cluster in these examples is the `orders` cluster from
[Architecture.md](Architecture.md) — a single `orders` queue (table `q_orders`), now spread across PostgreSQL
nodes. Output is shown as butcher prints it, minus the ANSI colours. Long lists are cut with `...`, and the low-level
commands are shown without the question they ask first.

### Health check on a running cluster

Run all checks against a healthy two-node cluster:

```sh
butcher -c cluster.conf check-cluster
```

```
Shard balance: 1024 shard(s) evenly spread across 2 node(s)
┌─────────┬────────┐
│ Node    │ Shards │
├─────────┼────────┤
│ node-01 │    512 │
├─────────┼────────┤
│ node-02 │    512 │
└─────────┴────────┘
────────────────────────────────────────────────────────────────────────────────
Schema consistency: all tables consistent across cluster
────────────────────────────────────────────────────────────────────────────────
Orphan tables: no orphan queue tables
────────────────────────────────────────────────────────────────────────────────
Migration state: no shards in migration
────────────────────────────────────────────────────────────────────────────────
Shard map: all 2 copies are the same
────────────────────────────────────────────────────────────────────────────────
Misplaced messages: every message is on the node of its shard
All checks passed.
```

Each section's first line is green when there is nothing to do and yellow when there is, so a clean cluster
is green all the way down. The last line sums it up, and the command exits `0`.

One check, or a few:

```sh
butcher -c cluster.conf check-cluster --checks=schema-consistency
butcher -c cluster.conf check-cluster --checks=shard-balance,migration-state
```

### A new cluster, before the first application

Goal: three empty databases become a cluster, and its shard map exists before any application starts.

1. Write the config file with three lines, `node-01` to `node-03`, and set the cluster up:

   ```sh
   butcher -c cluster.conf init-cluster
   ```

   ```
   node-01: gets its id, with bucket 0
   node-02: gets its id, with bucket 1
   node-03: gets its id, with bucket 2
   node-01: gets 342 shard(s)
   node-02: gets 341 shard(s)
   node-03: gets 341 shard(s)
   3 node(s) will get an id, 1024 shard(s) will get a node. Continue? [y/N]: y
   Completed successfully.
   Initialized node node-01
   Initialized node node-02
   Initialized node node-03
   node-01: got 342 shard(s)
   node-02: got 341 shard(s)
   node-03: got 341 shard(s)
   Shard map: all 3 copies are the same
   ```

2. Run `check-cluster`. Every check passes.

The nodes took turns: `node-01` got shards 0, 3, 6 and so on, 342 of them, the other two 341 each. That is as even
as 1024 shards over three nodes can be, so `check-cluster --checks=shard-balance` has nothing to propose. The same
can be done a step at a time, with `init-nodes` and then `init-shards`.

### What trouble looks like

The checks above all came back clean. Here is what each one reports when something is actually wrong.
Whenever a check finds something, the report ends with a yellow summary line that names it, and `check-cluster`
exits `2`.

**An unbalanced cluster** — e.g. just after adding `node-03`, which owns no shards yet. `shard-balance` shows
the skew and proposes a minimum-movement rebalance:

```
Shard balance: 1024 shard(s) across 3 node(s), 341 should move
┌─────────┬────────┬────────┐
│ Node    │ Shards │ Change │
├─────────┼────────┼────────┤
│ node-01 │    512 │   -170 │
├─────────┼────────┼────────┤
│ node-02 │    512 │   -171 │
├─────────┼────────┼────────┤
│ node-03 │      0 │   +341 │
└─────────┴────────┴────────┘
Proposed moves (341):
  node-03 receives 341 shard(s):
    --target=node-03 --shards=0,1,2,3, ... ,339,341
```

`Change` is what the plan would do to each node: how many shards it takes over (`+`) or hands away (`-`).
The three columns say the same thing three ways — where the shards are now, how the plan moves them, and
(by addition) where they end up.

The shard-balance proposal is **advice**, not an action: the check changes nothing. There are two ways to
act on it. Hand it to `rebalance-cluster`, which walks the whole plan in rounds of the size you name:

```sh
butcher -c cluster.conf rebalance-cluster --shards-per-round=50
```

Or carry it out yourself: the last line is printed as the flags themselves, so the first step is a copy and
a paste:

```sh
butcher -c cluster.conf prepare-migration --target=node-03 --shards=0,1,2,3, ... ,339,341
```

> **The plan is a target state, not a single operation.** Those 341 shards do not have to move in one go.
> The three migration commands act on whatever shards are prepared at that moment, so you can take the whole
> plan in one round — or walk through it one shard at a time, ten at a time, fifty at a time — repeating
> prepare → move → finalize for each batch. `rebalance-cluster --shards-per-round=N` is that walk, done for
> you: every round is a prepare, a move and a finalize of at most N shards, and the next round reads the
> plan again.
>
> The size of a batch is a trade-off about *pause*, not about speed. Between `prepare-migration` and
> `finalize-migration` the shards being moved are consumed by **no** node, so the messages sitting in them
> wait. Preparing all 341 at once leaves a third of the queue unread for however long `move-data` takes;
> preparing ten leaves 1% of it unread, and for much less time. Small batches also fail smaller: if
> something looks wrong, you have moved ten shards rather than three hundred. Against that, each round costs
> its own prepare and finalize, and the whole rebalance takes longer in wall-clock time.
>
> Nothing has to be planned ahead. After each round `check-cluster --checks=shard-balance` looks at the new
> distribution and proposes whatever is still left to do, so you can stop between batches for as long as you
> like — a cluster with some shards moved and some not is a perfectly ordinary cluster, not a half-finished
> migration.

> **The proposal counts shards and nothing else.** butcher does not look at how many messages a shard holds,
> how much traffic it takes, or how big its rows are — it only makes the *number* of shards per node as equal
> as it can. It treats all 1024 shards as interchangeable because, as far as the shard table is concerned,
> they are.
>
> They usually are not, in practice. Which shard a message lands on comes from
> [ShardStrategy](Cluster%20architecture.md#how-a-messages-shard-is-chosen), and some strategies concentrate
> traffic: `Fixed` sends everything to one shard, `ThreadLocal` pins a thread's whole output to one for the
> life of that thread, and a hand-picked `SendOptions.shard` goes wherever you put it. So an evenly numbered
> cluster can still be lopsided by rows, and a plan that looks fair by count can move the one shard that
> carries most of the queue.
>
> Two things follow. First, `move-data` takes as long as the *data* behind the shards you prepared, not as
> long as their count suggests. Second, when the shards are known to be uneven, it is worth looking at the
> real numbers before pasting the proposal — a plain query against the queue table answers it (ad-hoc reads
> of `q_*` tables are expected, see [Architecture.md](Architecture.md)):
>
> ```sql
> select shard, count(*) from q_orders group by shard order by count(*) desc limit 20;
> ```
>
> and then you choose `--shards` yourself instead of taking the proposal as given. The proposal is advice
> about counts; only you know what the counts are worth.

**A schema that has drifted** — here `node-03` received a deploy that added a meta-field while the others
lagged, so its `q_orders` carries an extra column and index the reference nodes don't have:

```
Schema consistency: 1 table(s) inconsistent across cluster
q_orders (reference: shape on [node-01, node-02])
┌─────────┬────────────────────────────────┐
│ Node    │ Difference                     │
├─────────┼────────────────────────────────┤
│ node-03 │ +column meta_priority INT NULL │
│         │ +index q_orders_priority_j     │
└─────────┴────────────────────────────────┘
```

The differences are read relative to the **reference** shape (the one most nodes agree on):

- `+column`, `+index`: the node has a column or an index the reference lacks.
- `-column`, `-index`: the node is missing one the reference has.
- `~column meta_merchant_id INT NULL -> BIGINT NULL`: both have the column, but with another type, `NULL` or default.
  The reference is on the left, the node on the right.
- `identity presence differs`: the `id` column is an identity on only one of them.
- `missing`: the node doesn't have the table at all.

**Copies of the shard map that differ** — here `node-03` was restored from yesterday's backup while the
applications were stopped, so its copy lacks today's changes, and `node-02` has a row of shard 5000 that
somebody inserted by hand:

```
Shard map: 1 of 3 copies differ, 1 row(s) of shards that don't exist
┌─────────┬─────────┬──────────┬─────────────┐
│ Node    │ Missing │ Outdated │ Conflicting │
├─────────┼─────────┼──────────┼─────────────┤
│ node-01 │       0 │        0 │           0 │
├─────────┼─────────┼──────────┼─────────────┤
│ node-02 │       0 │        0 │           0 │
├─────────┼─────────┼──────────┼─────────────┤
│ node-03 │       0 │       14 │           0 │
└─────────┴─────────┴──────────┴─────────────┘
Applications sync the copies on their next topology update. With no application running, use
'sync-shards'.
node-02: rows out of 0..1023: 5000
```

`Outdated` are rows older than the newest copy has. Once the applications start, they bring `node-03` up to
date by themselves; with them still stopped, `sync-shards` does it now. The row of shard 5000 is
read by nobody: delete it by hand.

Right after a change, by hand or by butcher, some copies lag behind for up to one topology refresh of the
applications. That is normal. A copy that stays behind is on a node that takes no writes, or no application is
running.

**An orphan** — a `_dlq` companion left behind on a node whose main `q_orders` table is gone (a half-dropped
or half-created queue):

```
Orphan tables: 1 orphan queue(s) across 1 node(s)
┌─────────┬──────────────┬────────────────────┐
│ Node    │ Orphan table │ Missing main queue │
├─────────┼──────────────┼────────────────────┤
│ node-02 │ q_orders_dlq │ q_orders           │
└─────────┴──────────────┴────────────────────┘
```

**Messages on a wrong node** — here shard 3 is migrating from `node-01` and `move-data` has not run yet, and
`node-02` has three messages of a shard that `node-03` owns:

```
Misplaced messages: some messages are not on the node of their shard
Not moved yet, move-data takes them to the new node:
┌─────────┬──────────┬──────────┐
│ Node    │ Table    │ Messages │
├─────────┼──────────┼──────────┤
│ node-01 │ q_orders │   1,000+ │
└─────────┴──────────┴──────────┘
On a wrong node, no consumer receives them:
┌─────────┬──────────┬──────────┐
│ Node    │ Table    │ Messages │
├─────────┼──────────┼──────────┤
│ node-02 │ q_orders │        3 │
└─────────┴──────────┴──────────┘
```

`1,000+` means a thousand or more: butcher stops counting there, so that a big queue doesn't make the check slow.

The first table is normal during a migration: run `move-data`. The second one is not. Either the migration was
finalized before all the data was moved, or an application with an old shard map sent a message to the old node
after the move. Nothing is lost, but nobody reads these messages. To get them back, migrate their shard to any
other node: `move-data` collects the messages of a shard from all nodes, not only from its owner. This query on
`node-02` shows the shards of the messages it has, and `select shard, producer_node from q__shard` shows the
node of every shard:

```sql
select shard, count(*) from q_orders group by shard order by shard;
```

### Cluster expansion — add a node

Goal: add a third node, `node-03`, to a two-node cluster and move a third of the shards onto it.

1. Bring the new node's database up and add a `node-03` line to the config file. Run `init-cluster`: it
   gives the node its id and its copy of the shard map, and prints `Initialized node node-03`. Only then add
   the node to the application's `Cluster`, see [Node ids](#node-ids) for why the order matters. A fresh node
   joins owning no shards, and its schema is created when the application's `Cluster` first sees it: at the next
   start, or within a minute if the application gives `Cluster` a function that returns the nodes. Run
   `check-cluster --checks=schema-consistency` to confirm it matches before migrating onto it.

2. Ask for a balanced plan and pick the shards to move:

   ```sh
   butcher -c cluster.conf check-cluster --checks=shard-balance
   # → proposes moving 341 shards to node-03
   ```

3. Carry the plan out. In one command, in rounds of fifty shards:

   ```sh
   butcher -c cluster.conf rebalance-cluster --shards-per-round=50
   ```

   ```
   Shard balance: 1024 shard(s) across 3 node(s), 341 should move
   ┌─────────┬────────┬────────┐
   │ Node    │ Shards │ Change │
   ├─────────┼────────┼────────┤
   │ node-01 │    512 │   -170 │
   ├─────────┼────────┼────────┤
   │ node-02 │    512 │   -171 │
   ├─────────┼────────┼────────┤
   │ node-03 │      0 │   +341 │
   └─────────┴────────┴────────┘
   Proposed moves (341):
     node-03 receives 341 shard(s):
       --target=node-03 --shards=0,1,2,3, ... ,339,341
   341 shard(s) will move, in rounds of 50: each round prepares its shards, copies their rows and hands
   them over before the next one starts, and the shards of a round are consumed by no node while their
   rows are copied. Continue? [y/N]: y

   Round 1: 50 to node-03 (341 shard(s) left to move)
   Prepared 50 shard(s) for node-03
   Move table 'q_orders' from node-01 to node-03
   Move table 'q_orders' from node-01 to node-03 finished, migrated rows: 12,267
   Move table 'q_orders' from node-02 to node-03
   Move table 'q_orders' from node-02 to node-03 finished, migrated rows: 12,453
   Move table 'q_orders' from node-01 to node-03
   Move table 'q_orders' from node-01 to node-03 finished, migrated rows: 0
   Move table 'q_orders' from node-02 to node-03
   Move table 'q_orders' from node-02 to node-03 finished, migrated rows: 0
   Finalized 50 shard(s)

   Round 2: 50 to node-03 (291 shard(s) left to move)
   ...

   Moved 341 shard(s) in 7 round(s)
   Completed successfully.
   Shard balance: 1024 shard(s) evenly spread across 3 node(s)
   ┌─────────┬────────┐
   │ Node    │ Shards │
   ├─────────┼────────┤
   │ node-01 │    342 │
   ├─────────┼────────┤
   │ node-02 │    341 │
   ├─────────┼────────┤
   │ node-03 │    341 │
   └─────────┴────────┘
   ```

   The plan goes on screen before the question, so `n` is a preview and `y` is the go-ahead. Inside a
   rebalance the three steps report by count: the round header has already said which shards are going
   where. Driven by hand they print a line per shard, as below.

**The same expansion, step by step.** Steps 1 and 2 stay the same, and the steps below take the place of step 3.
This is what one of those rounds did, here with all 341 shards at once. It is also how to do an expansion where
you pick the shards yourself:

3. Prepare those shards for `node-03`:

   ```sh
   butcher -c cluster.conf prepare-migration --target=node-03 --shards=0,1,2, ... ,339,341
   ```

   ```
   Prepare
   Shards: [0, 1, 2, ..., 339, 341]
   Target node: node-03
   Shards prepared to move (341):
       shard[0]: stable on node-01 => migrating to node-03
       ...
   Completed successfully.
   ```

4. Move the data, then check that nothing is left on the old nodes:

   ```sh
   butcher -c cluster.conf move-data
   butcher -c cluster.conf check-cluster --checks=misplaced-messages
   ```

   ```
   Move table 'q_orders' from node-01 to node-03
   Move table 'q_orders' from node-01 to node-03 finished, migrated rows: 82,921
   Move table 'q_orders' from node-02 to node-03
   Move table 'q_orders' from node-02 to node-03 finished, migrated rows: 84,281
   Move table 'q_orders' from node-01 to node-03
   Move table 'q_orders' from node-01 to node-03 finished, migrated rows: 0
   Move table 'q_orders' from node-02 to node-03
   Move table 'q_orders' from node-02 to node-03 finished, migrated rows: 0
   Completed successfully.
   Misplaced messages: every message is on the node of its shard
   All checks passed.
   ```

   If the check finds messages, run `move-data` again, see [`finalize-migration`](#finalize-migration).

5. Finalize:

   ```sh
   butcher -c cluster.conf finalize-migration
   ```

   ```
   Finalize
   Shards moved to stable state (341):
       shard[0]: migrating to node-03 => stable on node-03
       ...
   Completed successfully.
   ```

A `check-cluster --checks=shard-balance` now shows 342 / 341 / 341.

### Cluster shrinking — remove a node

Goal: drain `node-03` and decommission it. Shrinking is a migration whose target is one of the
**remaining** nodes, repeated until `node-03` owns nothing. Emptying nodes is what `drain-nodes` does, so
the migration part is one command.

1. Empty the node, in rounds of fifty shards:

   ```sh
   butcher -c cluster.conf drain-nodes --nodes=node-03 --shards-per-round=50
   ```

   ```
   Draining node-03: 341 shard(s) to move onto 2 node(s)
   ┌─────────┬────────┬────────┐
   │ Node    │ Shards │ Change │
   ├─────────┼────────┼────────┤
   │ node-01 │    342 │   +170 │
   ├─────────┼────────┼────────┤
   │ node-02 │    341 │   +171 │
   ├─────────┼────────┼────────┤
   │ node-03 │    341 │   -341 │
   └─────────┴────────┴────────┘
   341 shard(s) will move off node-03, in rounds of 50. They go to the other nodes, but no shards move
   between those nodes. If the other nodes are uneven now, they may stay uneven. 'rebalance-cluster'
   evens them out.
   Continue? [y/N]: y

   Round 1: 50 to node-02 (341 shard(s) left to move)
   Prepared 50 shard(s) for node-02
   Move table 'q_orders' from node-01 to node-02
   Move table 'q_orders' from node-01 to node-02 finished, migrated rows: 0
   Move table 'q_orders' from node-03 to node-02
   Move table 'q_orders' from node-03 to node-02 finished, migrated rows: 24,720
   ...
   Finalized 50 shard(s)

   Round 2: 50 to node-01 (291 shard(s) left to move)
   ...

   Moved 341 shard(s) in 7 round(s)
   Completed successfully.
   Node node-03 owns no shards: nothing is produced to it and nothing is consumed from it
   ┌─────────┬────────┐
   │ Node    │ Shards │
   ├─────────┼────────┤
   │ node-01 │    512 │
   ├─────────┼────────┤
   │ node-02 │    512 │
   ├─────────┼────────┤
   │ node-03 │      0 │
   └─────────┴────────┘
   ```

   A round fills the node that needs the most shards first, so the rounds go to `node-02` and `node-01` in turn. Every
   round looks for rows on all the other nodes, and `node-01` has none of these shards, hence its `migrated rows: 0`.

   The headline is about the node, not about the cluster. A drain spreads one node's shards over the rest
   and touches nothing else, so 512 / 512 / 0 is the honest outcome. Here the two remaining nodes happen to
   be even as well. Had they started out lopsided they would still be lopsided, and `rebalance-cluster`
   would be the next command.

   **By hand** it is the ordinary three steps, with a target among the nodes that stay.
   `shard-balance`'s current distribution lists the exact shard numbers next to each node's count, and
   `migration-state` confirms none are already in flight. You can send them all to one node and let a later
   rebalance even things out, or split them yourself:

   ```sh
   butcher -c cluster.conf prepare-migration --target=node-01 --shards=<node-03's shards>
   butcher -c cluster.conf move-data
   butcher -c cluster.conf check-cluster --checks=misplaced-messages   # nothing left on node-03
   butcher -c cluster.conf finalize-migration
   ```

2. Confirm that `node-03` owns no shards and holds no messages:

   ```sh
   butcher -c cluster.conf check-cluster --checks=shard-balance,misplaced-messages
   ```

   `shard-balance` shows `node-03` with 0 shards, and proposes to move shards back to it. Ignore the proposal and the
   exit code `2`: the node is still in the config file, so for butcher it is an empty node of the cluster.

3. **Remove the node from your application's `Cluster` configuration first**, and redeploy. That is the separate
   node list your services pass to `Cluster` (not this butcher config file). If a service still has the drained node
   in its list when the database goes away, every topology refresh of this service fails, and it doesn't see the
   next changes of the shard map.

4. Then remove the `node-03` line from butcher's config file and decommission the database.

### Single-shard migration — a minimal test

The smallest possible migration — useful for rehearsing the three steps in staging. Move just shard `5` from its
current owner to `node-02`:

```sh
butcher -c cluster.conf prepare-migration --target=node-02 --shards=5
butcher -c cluster.conf move-data
butcher -c cluster.conf finalize-migration
```

Between prepare and finalize, `butcher -c cluster.conf check-cluster --checks=migration-state` shows shard 5 in flight:

```
Migration state: 1 shard(s) in migration
┌───────────┬────────┐
│ Moving to │ Shards │
├───────────┼────────┤
│ node-02   │      1 │
└───────────┴────────┘
  node-02: 5
```

## Troubleshooting

Every failure prints `Error: <what went wrong>` and exits `1`. Exit code `2` is not a failure: `check-cluster` ran and
found something, see [`check-cluster`](#check-cluster). There are two kinds of failures, and they differ only in
whether butcher also prints the command's usage:

| Kind | What it looks like | What it means / how to fix |
|---|---|---|
| bad input | usage, then `Error: …` | Malformed command line or config file: a missing required option (`--target` / `--shards` / `--nodes`), an unknown option, a shard number outside `0..1023`, a `--shards-per-round` outside `1..1024`, no config file given (no `-c`), `-c` after the command instead of before it, a file that does not exist, a node missing `host`/`dbname`, a bad port, an invalid node id (other characters than `[a-zA-Z0-9_.-]`, or longer than 100), or a duplicate node id in one file. The message names the specific problem; fix it and re-run. |
| runtime | `Error: …` alone | Something went wrong reaching or operating the cluster. The three you'll actually hit: **a node is unreachable** (the message lists which nodes and the connection error), **a node has no id yet** (run `init-cluster`, see [Node ids](#node-ids)), or **node ids don't match** (see [below](#node-ids-dont-match)). A rarer one is `Can't read or update q__shard on node …`, with the database error under it: a query on the shard table of that node fails. Fix the node and run the command again. After a failed `prepare-migration` or `finalize-migration` the message also says whether the other nodes have the change. If they have, it is in effect, and running the command again doesn't bring it to the failed node: once that node is back, run `sync-shards`, or wait for an application to do it. |

Some migration-specific refusals are worth knowing by name, because the message states the rule rather than
the fix:

| Refusal | Cause | Fix |
|---|---|---|
| shard already belongs to the target | `prepare-migration --target=X` for a shard node X already owns. | Pick a different target, or drop that shard from `--shards`. |
| target is not a node of this cluster | `--target` isn't the id of any node in the cluster. | Re-run `check-cluster --checks=shard-balance` and copy the exact node id from the `--target=…` line it prints. |
| table schemas differ between nodes | `move-data` found a table with a different number of columns or indexes on different nodes. | Resolve the drift first — run `check-cluster --checks=schema-consistency` to see exactly what differs, then re-run schema generation (start a `Cluster` against the lagging node) or restore the missing objects. Then re-run `move-data`. |
| rows are locked by another transaction | `move-data` could not take some rows for a minute: another transaction on the source node holds them. It can be another `move-data`, or an application that receives messages and does its own long work in the same transaction. The message names the nodes and the tables. | Nothing is lost, and the shards are still migrating. Wait for that transaction or end it, then run `move-data` again. |
| no free id on the target node | `move-data` has to give new ids to some messages (see [`move-data`](#move-data)), but messages that are already on the target have the next ids of the table. | Nothing is lost, and the shards are still migrating. Usually it means that two nodes have one bucket: fix that first, see [Message IDs.md](Message%20IDs.md#how-buckets-are-assigned), then run `move-data` again. |
| shards are already migrating | `rebalance-cluster` or `drain-nodes` on a cluster where something is mid-migration: an interrupted run of either, or a hand-driven migration in progress. The message counts the shards and names the nodes they are going to. | Finish that migration: `move-data`, then `finalize-migration`. Then run the command again; it picks up from the distribution it finds. `check-cluster --checks=migration-state` is the same information in advance. |
| no shard map on any node | `check-cluster`, or a command that moves shards, on a cluster nobody has set up: a new cluster, or a config that points at the wrong databases. | Run `init-cluster`. If applications already work with this cluster, check first that the config points at the right databases. |
| the shard map is not complete | A command that moves shards, on a cluster where a node has no `q__shard` or some shard has no row on any node: a new node set up with `init-nodes` alone, or rows or a table deleted by hand. The message names the nodes and counts the shards. | If some shard has no row on any node, run `init-shards`: applications refuse such a map too. If only a node lacks its `q__shard`, run `sync-shards`, or start an application: it creates the missing table. Then run the command again. `check-cluster --checks=shard-map` shows the same in advance. |
| node is not a member of this cluster | `drain-nodes --nodes=X` where X is not a node id of the cluster. The message lists the ids that do exist. | Use an id from the config file. |
| draining would leave the cluster without a node | `drain-nodes` naming every node of the cluster. Their shards would have nowhere to go. | Add a node and let it join first, or drop the queues instead of draining them. |

Three questions that come up often:

- **"`move-data` got interrupted — did I corrupt anything?"** No. It is safe to re-run; copies are idempotent
  and it only deletes rows from the source after they're safely on the target. Just run it again, and wait for
  `Completed successfully.`
- **"`rebalance-cluster` / `drain-nodes` got interrupted — what now?"** The rounds that finished need
  nothing. The round that was running is a migration in flight, and the command will refuse to start again
  until it is closed: `move-data`, then `finalize-migration`. Then run it again. It
  works from the distribution as it is now, so it continues with what is left.
- **"I ran `prepare-migration` with the wrong shards."** Prepare only flips metadata; no data has moved yet.
  Re-run `prepare-migration` with the correct shards (you can prepare additional shards), and to undo a shard
  you flipped by mistake, prepare it back to its original owner. As long as you haven't run `move-data`, the
  rows never left their node.

### Node ids don't match

Every command checks that each node has the id on its line (see [Node ids](#node-ids)). If a node has another
id, or a `q__node` without its row, the command stops before it changes anything:

```
Error: Node ids don't match:
  node-01: this node's id is 3kq9x0w2m1z8c7ab
  node-03: q__node has no active row. If the node holds no data yet, drop q__node and run again. Otherwise, restore the row by hand
```

**"this node's id is …"** means the line and the node don't match. Either the id on the line is wrong, or the
connection keys point at another node's database. Fix the line and run again. This is also how to find the
ids of a cluster whose file has none yet: every wrong line gets the real id.

**"q__node has no active row"** means the node has a `q__node` table with no row in it. butcher never fills
the row in by itself. The row holds the node's bucket, and the bucket decides the node's message ids. A wrong
bucket can give two nodes the same ids.

- **The node holds no data yet.** Drop `q__node` and run `init-nodes`. The node gets the id from its line, like
  any new node.
- **The node holds data.** Put the old row back by hand. The old id is in `q__shard`, on any node:
  `select distinct producer_node from q__shard` lists every node that owns shards, and the old id is the
  one no other node has. The old bucket is in any queue's id sequence on this node:

  ```sql
  select seqmin >> 53 from pg_sequence where seqrelid = pg_get_serial_sequence('q_orders', 'id')::regclass;

  insert into q__node(status, id, identifiers_bucket) values ('active', '<old id>', <bucket>);
  ```

## The same thing from code

Every check, every migration step, both high-level commands, the setup of nodes and shards and the shard map
sync are methods on `kolbasa.cluster.admin.ClusterAdmin`, so a rebalance can be driven by a program instead of by hand.
The CLI is a frontend over this class, and uses nothing it does not offer — `butcher` is the name of the tool,
not of the API.

```kotlin
val nodes = mapOf(NodeId("node-01") to node01, NodeId("node-02") to node02, NodeId("node-03") to node03)

val admin = ClusterAdmin(nodes)   // the same DataSources a Cluster is given, by node id

// What init-cluster is: the plan first, then the setup. initNodes(), initShards() and syncShards() are its steps
if (admin.planInitCluster().nonEmptyNodes.isEmpty()) {
    admin.initCluster()
}

// What check-cluster is: all the checks, or only some of them, with checkCluster(setOf(ClusterCheck.SHARD_MAP))
val result = admin.checkCluster()
if (!result.isClean) {
    println("Found something: ${result.findings}")
}

// What the two high-level commands are, as one call each
admin.rebalanceCluster(shardsPerRound = 50)
admin.drainNodes(setOf(NodeId("node-03")), shardsPerRound = 50)
```

Each high-level command has a read-only report in front of it: `checkShardBalance()` for the first,
`planDrainNodes(nodes)` for the second. That report is what they work from, and the CLI shows you the same
thing before it asks for a yes. Both are a loop over the three low-level steps, which stay there to be driven
directly when the loop is not what you want:

```kotlin
val balance = admin.checkShardBalance()
if (!balance.isBalanced) {
    balance.proposedMoves.forEach { (target, shards) ->
        admin.prepareMigration(target, shards)
        admin.moveData()
        admin.finalizeMigration()
    }
}
```

Creating a `ClusterAdmin` touches no database: it only remembers the nodes. That matters because you reach for it
when a cluster is already in a bad state, and a tool that repaired the schema or seeded the shard table on
its way in would destroy the evidence it was asked to look at. (`Cluster` writes when it starts: it creates the
queues on every node and brings the copies of the shard map up to date. That is why it is the wrong thing to
diagnose a cluster with.)

Every call starts with two checks. First, every node must be reachable: if one isn't, the call fails with
`NodesUnreachableException`, which names every such node. A long `rebalanceCluster` or `drainNodes` checks this
again before every round. Then comes the [node id check](#node-ids). A node with another id fails with
`NodeIdMismatchException`. A node without an id fails with `NodesNotInitializedException`, in every
call but `planInitCluster()`, `initCluster()`, `planInitNodes()` and `initNodes()`. The two setups give such a
node the id you listed it under, and the two plans tell first which nodes get one, and which of them hold
messages.

The check results are plain data — `result.findings`, `balance.proposedMoves`, `balance.netChangeByNode`,
`migrationState.isClean`, `schemaConsistency.divergencesByTable`, `shardMap.isComplete`,
`misplacedMessages.onWrongNode` — so a program decides on the numbers rather than on parsed text. Progress during a
long `moveData` is reported through `ProgressCallback`; pass `ProgressCallback.Ignore` when nobody is watching. The
new ids and the dropped duplicates are in the `MoveBatchResult` of `tableMoveProgress`. A `rebalanceCluster` or a `drainNodes`
reports every round through the same callback (`rebalanceRoundStarted`, `rebalanceFinished`), and the three
steps of each round report themselves as usual.

## Limitations

- **butcher never rebalances on its own.** `rebalance-cluster` and `drain-nodes` carry a whole plan out in
  one command, but somebody has to run them, say how big a round is and answer the question they ask first.
  Nothing in butcher watches a cluster or reacts to one; `check-cluster` only ever proposes.
- **The high-level commands take no table filters, and do not pick shards selectively.** They move every
  table of the shards they move (see [`rebalance-cluster`](#rebalance-cluster) for why), and the shards
  come from the plan. Choosing shards yourself, or moving only some tables, means driving the low-level
  commands.
- **butcher does not edit cluster membership.** Adding or removing a node means editing the config file (and
  standing up or tearing down the database) yourself, around the migration commands — see the expansion and
  shrinking examples above.
- **All nodes must be reachable.** `check-cluster` refuses to run if any node is down, and `move-data` cannot
  drain a source it can't connect to. Bring offline nodes back before operating.
- **`finalize-migration` is global and unchecked.** It promotes every in-flight shard and does not verify the
  move completed. Always finalize last, only after `move-data` has completed successfully and
  `check-cluster --checks=misplaced-messages` finds nothing to move — see
  [Cluster architecture.md](Cluster%20architecture.md#shard-migration) for the full reasoning.

---

*Back to: [Cluster architecture.md](Cluster%20architecture.md) · [Architecture.md](Architecture.md)*
