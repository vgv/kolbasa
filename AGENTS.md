# AGENTS.md

Guidance for AI coding agents working in this repository.

## What this is

**kolbasa** is a reliable message & job queue for Java & Kotlin, built on PostgreSQL — no Kafka, no
RabbitMQ, just the database you already run. It is a pure Kotlin library (usable from any JVM language),
published to Maven Central as `io.github.vgv:kolbasa`. OpenTelemetry tracing is a separate, optional artifact,
`io.github.vgv:kolbasa-opentelemetry`, and so is the Spring Boot 4 starter,
`io.github.vgv:kolbasa-spring-boot-4-starter`. Requires PostgreSQL 10+ and JVM 17+.

## Mental model

- A `Queue<Data>` is a typed handle — just metadata, it holds no DB resources.
- Four roles act on queues: a **Producer** sends, a **Consumer** receives/acks, a **Mutator** modifies
  live messages in place, an **Inspector** reports (diagnostics, counts).
- Each role has a `Database*` flavor (manages its own JDBC connection + transaction) and a
  `ConnectionAware*` flavor (the caller passes a `java.sql.Connection`). Use `Database*` almost always;
  reach for `ConnectionAware*` only when a send/receive must share a transaction with your own business
  writes (the transactional-outbox case).
- Roles are **not bound to a queue** — pass the `queue` to every call.

## Build, test, run

This is a **Gradle** project (Kotlin DSL) with seven modules — `:kolbasa`, `:kolbasa-opentelemetry`,
`:kolbasa-spring-boot-4-starter`, `:butcher`, `:test-support`, `:examples` and `:performance` (see [Layout](#layout)). Use
the wrapper. A task name without a project prefix runs in every module that has it — `./gradlew test` runs the library's
suite, `./gradlew :kolbasa:test` is the explicit form:

- Build: `./gradlew build`
- Compile only: `./gradlew compileKotlin`
- Run tests: `./gradlew test`
- Run a single example: `./gradlew example -Pname=SimpleExample` (any file from
  `examples/src/main/kotlin/kolbasa/example`); add `-Plang=java` to run its Java twin instead
- Run the benchmarks: `test=producer-consumer ./gradlew performance` (the scenario name is required)

**Tests need Docker.** The test suite and the examples spin up PostgreSQL via Testcontainers, so a
running Docker daemon is required. Examples can also point at a real PostgreSQL instance via
`examples/src/main/kotlin/kolbasa/example/ExamplesDataSourceProvider.kt`.

**`./gradlew test` picks a random PostgreSQL major.** `AbstractPostgreSQLTest` chooses one image per
JVM out of `test-support/src/main/resources/postgresql-test-images.txt` (through `kolbasa.test.PostgreSQLImages`), so
two runs are not the same environment, and a run can stall for minutes pulling an image Docker hasn't cached yet. To
pin a version, use the per-image task — `./gradlew testPg_18_4`, one exists for every listed image. Setting
`-Dkolbasa.test.postgresql.image=…` on `test` does **not** work: Gradle puts it on the daemon, not on
the forked test JVM, and only the `testPg_*` tasks pass it through.

**Changing SQL or schema generation? Run `./gradlew testBoundaryPgVersions`** — the whole `@unit-db`
suite against the first and last patch of every supported major. kolbasa supports PostgreSQL 10
through 19, and the single random image a plain `test` run picks proves very little about that span.

Toolchain: JVM 17, Kotlin API/language level 2.1, JUnit 6.

## Layout

The build has seven Gradle modules — `:kolbasa`, `:kolbasa-opentelemetry` and `:kolbasa-spring-boot-4-starter` are
published — plus `gradle/build-logic`, an included build holding the shared build logic. The root project has no code.

- `kolbasa/src/main/kotlin/kolbasa/` — the library. Key packages: `producer`, `consumer`, `mutator`,
  `inspector` (the four roles), `worker` (the poll loop, a layer on top of the roles: `QueueWorker` runs any
  `BatchProcessor` in its own threads; `worker/processor` holds `QueueProcessor`, which handles one batch per
  `process()` call and fits any loop or scheduler; `worker/pipe` holds `QueuePipe`, which moves messages to another
  queue, usually on another server), `queue`
  (queue/options/meta-fields), `schema` (DDL generation),
  `cluster` (multi-node, incl. `cluster/admin` — the operator API: `ClusterAdmin`, the plans and check results,
  the progress callback, and the internal operations behind them: the setup of nodes and shards, the sync of the
  shard map, `prepare`/`move`/`finalize` and the `rebalance` loop over them), `telemetry`
  (metrics through Micrometer, SQL dumps, and the `Tracing` hook that a tracing system plugs into).
- `kolbasa-opentelemetry/src/main/kotlin/kolbasa/opentelemetry/` — OpenTelemetry tracing, published as
  `io.github.vgv:kolbasa-opentelemetry`. One public class, `OpenTelemetryTracing`, which implements the `Tracing`
  hook. It depends on `:kolbasa` the way a user would, so it can only use the **public** API. That makes it the
  proof that the hook is complete: if tracing needs something the hook doesn't give, it fails to compile here.
- `kolbasa-spring-boot-4-starter/src/main/kotlin/kolbasa/spring/boot/` — the Spring Boot 4 starter, published as
  `io.github.vgv:kolbasa-spring-boot-4-starter`. `KolbasaAutoConfiguration` is the entry point; Spring Boot finds it
  through `src/main/resources/META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`. It is
  built against the oldest Spring Boot 4, 4.0.0 (`spring-boot` in `gradle/libs.versions.toml`), so it works with any
  4.x. Like `kolbasa-opentelemetry`, it depends on `:kolbasa` the way a user would and can only use the **public** API.
- `test-support/src/main/kotlin/kolbasa/test/` — test infrastructure shared by the other modules: `PostgreSQLImages`,
  which reads `postgresql-test-images.txt` from this module's resources, and `AbstractPostgreSQLTest`, the base class
  for tests that need a database. Which PostgreSQL versions the repository is tested against is decided here, once,
  for the tests and the benchmarks alike. A module that depends on it gets JUnit and Testcontainers along with it
  (`api`), so it does not declare them again.
- `examples/src/main/kotlin/kolbasa/example/` — runnable, self-contained examples; the best on-ramp to the API.
  Most come in **pairs**: `SimpleExample.kt` and `SimpleExample.java` are the same program written
  twice, because kolbasa is meant to read well from Java too. Keep the pair in sync — if you change one,
  change the other. The `.java` files sit next to their Kotlin twins deliberately:
  `examples/build.gradle.kts` adds `sourceSets.main { java.srcDir("src/main/kotlin") }` so javac
  compiles them. The module depends on `:kolbasa` and `:kolbasa-opentelemetry` the way a user would, so an example
  can only use the **public** API — if it needs an `internal` declaration to compile, it is not an example anyone could
  copy.
- `performance/src/main/kotlin/kolbasa/performance/` — the benchmark suite, run with `./gradlew performance`. Which scenario
  runs, and against which database, comes from environment variables, not from Gradle — `test=producer-consumer
  ./gradlew performance`; `Env.kt` lists every variable it reads. Like the examples, it depends on `:kolbasa` the way a
  user would, so it measures through the public API only.
- `butcher/src/main/kotlin/kolbasa/butcher/` — `butcher`, the operator CLI, built with
  [Clikt](https://ajalt.github.io/clikt/): the ten commands, the cluster config-file parser and the
  renderers that turn a plan or a check result into text. `--help` lists the commands in five sections (see
  `HelpSection`): **Diagnostics** — `check-cluster`, which changes nothing; **Setup** — `init-cluster`, which is
  `init-nodes`, `init-shards` and `sync-shards` with one question, `init-nodes` and `init-shards`;
  **Maintenance** — `sync-shards`; **Moving shards** — `rebalance-cluster` and `drain-nodes`; **Moving shards,
  step by step** — `prepare-migration`, `move-data` and `finalize-migration`, one migration step each. The docs
  call the last two sections **high-level** and **low-level**: a high-level command is the three steps in a loop
  over a plan, with the loop itself in the library and not here. Every command is one `ClusterAdmin` method of
  the same name in camelCase (`init-cluster` → `initCluster()`, `rebalance-cluster` → `rebalanceCluster()`), with
  a read-only plan or check in front of the ones that write. Like the examples and the benchmarks it depends on
  `:kolbasa` the way a user would, so it can only use the **public** API — which makes the CLI the proof
  that `kolbasa.cluster.admin` is complete: a missing handle fails to compile here. The name `butcher` lives
  only here — it is what the tool is called, not what the API is called. Not published to Maven; it
  ships as the `butcherJar` fat jar and a container image. Anything that talks to the database belongs in
  the library, not here.
- `docs/` — architecture and operator documentation (see below); the site's Docs section is built from it. A new doc
  needs a line in `site/docs-nav.yml`, or the site's build fails.
- `site/` — the website: the landing page `index.html`, `butcher.html` for the CLI and `changelog.html`, each one
  self-contained, and the Docs section, `site/docs/`, which is built from `docs/*.md` and not committed.
  `.github/workflows/pages.yml` builds the site and publishes it to GitHub Pages on a change to `site/`, `docs/` or
  `CHANGELOG.md` and after every release; on a pull request it only builds. It puts the latest release version into the
  install snippet (the `const V = '…';` line), so don't bump that version by hand, and rewrites the releases array in
  `changelog.html` (between `REL:BEGIN` and `REL:END`) from `CHANGELOG.md` with `.github/scripts/changelog-to-site.py`,
  so don't edit that array either. Then `.github/scripts/docs-to-site.py` turns every doc listed in `site/docs-nav.yml` into
  a page from the template `.github/scripts/docs-page.html`, and checks every link of the site: a link to a missing
  file or heading, or a doc missing from `docs-nav.yml`, fails the build. [site/README.md](site/README.md) says how to add a
  doc and build the site locally. Code samples on the pages are copies of the public API: when an API a page shows
  changes, change the page too.

## Gotchas

Things that commonly trip people up:

- **Set up the schema once.** Call `SchemaHelpers.createOrUpdateQueues(dataSource, queue, …)` at startup,
  before any send/receive. It is idempotent and incremental — safe to run on every boot.
- **`receive` has two shapes.** `consumer.receive(queue)` returns a single nullable `Message<Data>?`;
  `consumer.receive(queue, limit = N)` returns a `List<Message<Data>>`.
- **Acknowledge by deleting.** After processing, call `consumer.delete(queue, message)`. A message not
  deleted before its visibility timeout reappears for another attempt.
- **Failed sends don't throw.** `producer.send(…)` returns a `SendResult`; check
  `result.failedMessages` (or call `result.throwExceptionIfAny()`) — a partial failure won't surface as
  an exception on its own.
- **Don't hand-roll a transaction.** For the `ConnectionAware*` case the library publishes the helper —
  `import kolbasa.utils.JdbcHelpers.inTransaction`, then `dataSource.inTransaction { connection -> … }`.
  It sets `autoCommit = false`, commits, and on a throw rolls back and rethrows the original exception.
  `withAutoCommit` is its counterpart — a connection on which every statement is committed on its own.
- **Don't hand-roll a poll loop.** To process a queue in the background, use `QueueWorker` over a `QueueProcessor`
  (`kolbasa.worker`, `kolbasa.worker.processor`): it deletes the handled messages, backs off on errors and stops
  cleanly. For your own loop or a scheduler, call `QueueProcessor.process()` — one batch per call.

## Conventions

- Follow the style of the surrounding code; match its naming, structure, and KDoc density. Public APIs
  carry KDoc.
- KDoc is always multi-line, even a single sentence: `/**` and `*/` go on their own lines. The one-line form
  `/** Text */` is not allowed, even where the surrounding code still uses it.
- Both a `DataSource`-backed (`Database*`) and a `Connection`-aware (`ConnectionAware*`) variant exist
  for each role — keep them in sync when changing one.
- `JdbcHelpers` is a **public object with an almost entirely `internal` body**: only `inTransaction` and
  `withAutoCommit` are API, the other 24 functions are plumbing. Adding a `public fun` there publishes it
  forever, so mark new helpers `internal` unless the intent is to extend the public API.
- kolbasa runs on **vanilla PostgreSQL** (no extensions, no superuser). Don't introduce SQL that needs
  either.
- Don't hand-edit a queue's generated DDL; schema generation owns table/index structure. Ad-hoc
  `SELECT`/`UPDATE` against `q_*` tables for diagnostics or ops is fine and even encouraged (see
  Architecture.md) — just don't change their *structure* by hand.
- Run `./gradlew test` after changes. Don't commit, stage, or push unless explicitly asked.

## Documentation

These explain how kolbasa works under the hood — read the relevant one before changing the area it
covers:

- [docs/Architecture.md](docs/Architecture.md) — single-node model: the queue model, meta-fields, the
  anatomy of a queue table, the message lifecycle, deduplication, DLQ and archive, sweep, schema
  generation.
- [docs/Patterns.md](docs/Patterns.md) — recipes built from the primitives: priority queue,
  time-to-live (TTL), at-most-once delivery, transactions, routing with pipes, compressing and encrypting the payload.
- [docs/Cluster architecture.md](<docs/Cluster architecture.md>) — multi-node: shards, routing, the
  shard-ownership map, and shard migration.
- [docs/Butcher.md](docs/Butcher.md) — operator guide for `butcher`, the cluster health-check and
  rebalancing CLI.
- [docs/Message IDs.md](<docs/Message IDs.md>) — how the 64-bit `id` is structured (per-node bucket) so
  ids stay globally unique across nodes.
- [docs/Message state transitions.md](<docs/Message state transitions.md>) — the message lifecycle
  deep-dive (states, transitions, uniqueness scopes).
- [docs/Metrics.md](docs/Metrics.md) — metrics through Micrometer: setup, per-role config, every metric and
  tag, how the queue state metrics are refreshed.
- [docs/SQL dump.md](<docs/SQL dump.md>) — SQL dump: setup, the record format, statement kinds.
- [docs/Spring Boot.md](<docs/Spring Boot.md>) — the Spring Boot 4 starter: standalone and cluster settings beans, the
  beans they create, `@KolbasaStandalone`/`@KolbasaCluster`, the schema and its Flyway recipes, workers, metrics and
  tracing.

The [README](README.md) has a feature overview and walkthroughs of the examples.

[CHANGELOG.md](CHANGELOG.md) lists what changed in each release, from 0.220.0. An entry is written only after the
release, from its tag, by the `changelog` skill (`.claude/skills/changelog/SKILL.md`). Don't touch CHANGELOG.md while
working on a feature: its version isn't known until the merge.
