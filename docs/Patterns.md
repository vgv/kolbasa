# Common queue patterns

This document is a set of **recipes**. The other docs explain how kolbasa works; this one shows how to *use* it to
build the patterns people reach for most often in a message broker:

1. [Priority queue](#priority-queue) — process the most important messages first.
2. [Time-to-live (TTL)](#time-to-live-ttl) — make a message stop being deliverable after some wall-clock deadline.
3. [At-most-once delivery](#at-most-once-delivery) — accept losing a message rather than ever processing it twice.
4. [Transactions](#transactions) — send or acknowledge a message in the same transaction as your own writes.
5. [Routing](#routing) — move every message to its own queue, on its own server, by a key in its metadata.
6. [Compressing and encrypting the payload](#compressing-and-encrypting-the-payload) — store the payload smaller, or
   unreadable without a key.

All six are genuinely useful and turn up as named, first-class features in plenty of other brokers. kolbasa has no
dedicated knob for any of them — not because they're unsupported, but because they fall out so naturally from primitives
it already has that a special-purpose feature would just be a thin wrapper over a few lines you can write yourself. Each
pattern below is a small **composition** of building blocks that [Architecture.md](Architecture.md) already documents —
meta-fields and ordering, `delay` / `attempts` / `scheduled_at`, the visibility timeout, and where you acknowledge a
message. That is the whole point of this doc: once you see how the primitives combine, you can build these patterns (and
variations of them) yourself.

Throughout, we reuse the running `orders` queue from [Architecture.md](Architecture.md#the-queue-model) and link back to
the mechanics rather than repeating them.

---

## Priority queue

**Problem.** Messages are not equally urgent. A paid-express order should be picked up before a free-shipping one, even
if the express order arrived later. A plain queue hands out messages oldest-first; you want *most-important*-first.

**Mechanism.** kolbasa orders the visible set however you ask, as long as you order by an **indexed meta-field**. So a
priority queue is just:

1. a `priority` meta-field with a `SEARCH` index, and
2. a consumer that passes `order = PRIORITY.desc()`.

The ordering is evaluated on the database side, inside the same atomic claim that `receive()` already does — there is no
client-side sorting and no separate "priority queue" type.

```kotlin
val PRIORITY = MetaField.ofInt("priority", FieldOption.SEARCH)   // indexed so we can order by it

val orders = Queue.of("orders", PredefinedDataTypes.ByteArray, Metadata.of(PRIORITY /*, … */))

// producer: stamp each message with its priority
producer.send(orders, SendMessage(payload, MetaValues.of(PRIORITY.value(10))))

// consumer: highest priority first
consumer.receive(
    orders,
    limit = 10,
    ReceiveOptions(order = PRIORITY.desc())
)
```

This is exactly the ordering shown in the README's [filtering-and-sorting example](../README.md#filtering-and-sorting) —
priority is just the most common thing to sort by.

**Tie-breaking.** Within one priority level you usually still want fairness (oldest-first). You don't need to do anything
for it: kolbasa always adds `scheduled_at` as the last sort key, after your own. So among messages of equal priority, the
one that became visible first comes first.

### Caveats

- **Give every message a priority.** PostgreSQL puts `NULL` first in a `desc` order, so a message without a priority comes
  before the most important ones. `descNullsLast()` puts it last, but PostgreSQL can't use the index for that order.
- **On a long queue the speed depends on the PostgreSQL version.** Since PostgreSQL 13, `PRIORITY.desc()` uses the index:
  it reads the messages level by level, from the highest priority, until it has enough. The fewer messages one level
  has, the faster it is. PostgreSQL 10–12, and `descNullsLast()` on any version, read and sort all visible messages on
  every receive.
- **The index isn't free.** A `SEARCH` field adds an index that every insert must maintain. That's the right trade for a
  field you order by on every receive — but don't make a field `SEARCH` unless you actually filter or sort on it. See
  [`FieldOption`](Architecture.md#fieldoption--indexing-and-uniqueness).
- **Starvation.** A strict priority order means that as long as high-priority messages keep arriving, low-priority ones
  are *never* served. If your high-priority stream can saturate your consumers, low-priority work starves indefinitely.
  Two common mitigations:
  - **Aging.** Periodically raise the priority of old, low-priority messages so they eventually rise to the top. The
    [Mutator](Architecture.md#mutator) can't do it: it changes only `remaining_attempts` and `scheduled_at`, never a
    meta-field. Use plain SQL, and in a cluster run it on every node:

    ```sql
    update q_orders set meta_priority = meta_priority + 1
    where created_at < now() - interval '1 hour' and meta_priority < 10;
    ```

  - **A reserved lane.** Run a separate consumer (or a separate queue) that always takes some low-priority work, so it
    can't be fully crowded out.
- **Priority is best-effort, not a hard guarantee.** Because consumers claim with `FOR UPDATE SKIP LOCKED` and messages
  can become visible at different times (delays, retries), you get *approximately* highest-first, not a strict global
  total order. For most workloads that is exactly what you want; if you need strict global ordering, a queue is the wrong
  tool.

---

## Time-to-live (TTL)

**Problem.** A message is only useful for a while. A "send the one-time login code" job is pointless ten minutes later;
a "refresh this cache entry" message is stale the moment a newer one is enqueued. You want a message to *stop being
deliverable* once its deadline passes, instead of being processed late.

**There is no built-in TTL.** kolbasa has no wall-clock expiry knob. (The word "expire" in the API refers to the
`attempts` countdown reaching zero — a *retry budget*, not elapsed time.) A message sits in the queue until it is
consumed or [swept](Architecture.md#sweep) as DEAD; nothing deletes a still-deliverable message just because it got old.

But TTL is straightforward to build from two primitives, one on each side. A TTL has two edges — "not before T" and "not
after T" — and kolbasa gives you one tool for each.

### "Not before" — `delay`

The lower edge is already a first-class feature: `delay` (a.k.a. `scheduled_at` in the future) hides a message until its
delay elapses. This is the [send-delay feature](../README.md#send-delay) — set it on the queue, producer, send, or
message:

```kotlin
producer.send(orders, SendMessage(payload, options = MessageOptions(delay = Duration.ofMinutes(5))))
```

### "Not after" — an `expires_at` meta-field + a receive filter

The upper edge is the part you build. The consumer-side [filter DSL](Architecture.md#querying-by-meta-field) can only
reference **meta-fields** — it can't see system columns like `created_at` — so to filter on a deadline you must store the
deadline *as a meta-field*. Add an indexed `instant` field and have the producer stamp it:

```kotlin
val EXPIRES_AT = MetaField.ofInstant("expires_at", FieldOption.SEARCH)

val orders = Queue.of("orders", PredefinedDataTypes.ByteArray, Metadata.of(EXPIRES_AT /*, … */))

// producer: this message is good for 10 minutes
producer.send(
    orders,
    SendMessage(payload, MetaValues.of(EXPIRES_AT.value(Instant.now().plus(Duration.ofMinutes(10)))))
)
```

Now make every consumer skip messages whose deadline has passed:

```kotlin
consumer.receive(
    orders,
    limit = 10,
    // only still-live messages, and the ones without a deadline
    ReceiveOptions(filter = (EXPIRES_AT greater Instant.now()) or isNull(EXPIRES_AT))
)
```

An expired message no longer matches the filter, so it is never handed to a consumer. That gives you the delivery
behaviour you wanted.

A message sent without `EXPIRES_AT` has `NULL` in this field, and in SQL a comparison with `NULL` is never true. So do one
of two things: set `EXPIRES_AT` on every message, or always add `isNull(EXPIRES_AT)` to the filter, as above. Otherwise
such a message is never received.

### Reaping expired rows

The filter *hides* expired messages; it does not *remove* them. They stay in the table — still costing storage, still
counted as live, never DEAD — so [sweep](Architecture.md#sweep) won't clean them up on its own (sweep only removes DEAD
messages). To actually clear them, drive them to DEAD with the [Mutator](Architecture.md#mutator), then let sweep collect
them:

```kotlin
// run this on a schedule (cron, scheduled executor, …)
mutator.mutate(orders, listOf(SetRemainingAttempts(0))) {
    EXPIRES_AT lessEq Instant.now()   // every message past its deadline
}
```

`SetRemainingAttempts(0)` makes the matched messages [DEAD](Architecture.md#how-states-are-stored); the next sweep then
deletes them (or moves them to the [DLQ](Architecture.md#dlq--dead-letter-queue) if one is configured — handy if you want
to keep expired messages around for inspection). Pick the reaping cadence to match how fast you accumulate expired rows;
on a low-volume queue you may not need it at all.

### Caveats

- **Two halves, two places.** The deadline must be set by the producer *and* honoured by every consumer's filter. A
  consumer that forgets the filter will happily process expired messages.
- **Index the field.** `expires_at` must be `SEARCH` (or another indexed option) — both the receive filter and the
  reaping mutation order/scan on it.
- **`now` is the client's clock at receive time.** `Instant.now()` is evaluated in your JVM when you build the filter.
  For most TTLs (seconds to days) that's fine; just be aware it's not the database clock.

---

## At-most-once delivery

**Problem.** Some work is worse to do twice than to skip. Sending a "your code is `123456`" SMS twice annoys the user and
costs money; emitting the same metric twice corrupts a counter. For this kind of work you'd rather *occasionally drop* a
message than ever deliver it more than once.

**kolbasa is at-least-once by default.** That is the safe default, and it comes from two things working together: the
[visibility timeout](Architecture.md#how-states-are-stored) and the default attempt budget. When a consumer claims a
message, kolbasa atomically *decrements* `remaining_attempts` and pushes `scheduled_at` into the future to hide it. If
the consumer then deletes the message, it's done; if it crashes (or doesn't `delete()` before the timeout lapses) and the
message still has attempts left, the message reappears as [RETRY](Architecture.md#message-lifecycle) to be tried again.
That redelivery is exactly what you *don't* want for at-most-once work.

**Mechanism — `attempts = 1`.** Set the attempt budget to one and the redelivery path disappears. The key fact is that
the decrement happens **on the claim**, before your handler runs: with a budget of `1`, a message has
`remaining_attempts = 0` the instant it is received. There is no second attempt left to fall back into, so if processing
fails the message becomes [DEAD](Architecture.md#how-states-are-stored) rather than RETRY, and a DEAD message is never
handed to a consumer again. One delivery, guaranteed — and on failure, the message is dropped, not repeated.

```kotlin
val orders = Queue.builder("orders", PredefinedDataTypes.ByteArray)
    .options(QueueOptions.builder().defaultAttempts(1).build())   // one shot: no retries
    .build()

consumer.receive(orders)?.let { message ->
    process(message.data)              // a crash here ⇒ the message is already out of attempts: DEAD, never retried
    consumer.delete(orders, message)   // success ⇒ remove it
}
```

### Caveats

- **You are choosing loss over duplication.** Because the single attempt is spent the moment the message is claimed, *any*
  failed processing — a crash, a thrown exception, a timeout — *drops the message* with no retry. That is the deliberate
  trade: only pick at-most-once for work where a missed message is acceptable and a duplicate is not (fire-and-forget
  notifications, best-effort metrics, cache nudges).
- **Exactly-once isn't on the menu.** No queue gives true exactly-once delivery across a crash; at-least-once and
  at-most-once are the two honest options. What you *can* get is **effectively-once**: stay at-least-once, but make your
  handler idempotent or run the work and the ack in one transaction with the
  [`ConnectionAware*`](Architecture.md#working-inside-your-transaction) roles, so the side effect and the `delete()`
  commit (or roll back) together. For most "must not double-process" requirements, effectively-once is the better answer
  than at-most-once — reach for at-most-once only when dropping a message is genuinely preferable to the small machinery
  of idempotency.

---

## Transactions

**Problem.** Imagine your service accepts an order, and the customer has to receive a confirmation email. The web
request does not send the email itself: it saves the order, puts a message in the queue, and answers. A worker picks the
message up and sends the email a moment later.

So one user action changes two things — your own data and the queue — and they have to change together. The order and
the message must either both exist or both not exist. An order without the message means the customer never gets the
email. A message without the order keeps failing, because the order it needs is not there. The same question comes up
when you consume a message: you process it, you write the result, and only then you acknowledge it.

**Mechanism — you own the transaction.** The [`ConnectionAware*`](Architecture.md#working-inside-your-transaction) roles
take a `java.sql.Connection` as the first argument. They do not commit and they do not roll back. They only run their SQL
on the connection you give them. You decide when to commit, and that one decision covers your own data and the queue
at the same time. kolbasa has no transaction abstraction of its own, because JDBC already has one — what it ships is a
thin wrapper over it.

If you work with JDBC directly, kolbasa ships the plumbing, so there is nothing to write by hand:

```kotlin
import kolbasa.utils.JdbcHelpers.inTransaction

dataSource.inTransaction { connection ->
    // your own writes and your sends, in one transaction
}
```

`inTransaction` takes a connection, sets `autoCommit` to `false`, runs your block and commits it. If the block throws,
the transaction is rolled back and the exception is rethrown unchanged. The connection goes back to the pool either way.
Its counterpart, `withAutoCommit`, does the opposite — every statement is committed on its own — and is there for work
that is a series of independent statements.

This helper is for direct JDBC. If your project uses a framework or an ORM, it already has its own transaction handling,
and you should keep using that. All kolbasa needs from it is the JDBC `Connection` of the current transaction. In
Hibernate you get that connection with `doWork`:

```kotlin
// Inside a transaction that Hibernate already started
session.doWork { connection ->
    // Your own writes go through the session as usual, and the queue gets the very same connection
    producer.send(connection, queue, SendMessage(payload)).throwExceptionIfAny()
}
```

In Spring the same idea is `@Transactional` on the method plus `DataSourceUtils.getConnection(dataSource)`, which returns
the connection of the current transaction. In both cases you do not commit anything yourself: the framework commits, and
the message is committed with it.

### The transactional outbox

With a transaction of your own — the helper above, or the one your framework gives you — you can write the
**transactional outbox**: one business write and one send that always agree with each other.

```kotlin
val producer = ConnectionAwareDatabaseProducer()

dataSource.inTransaction { connection ->
    connection.prepareStatement("insert into orders(id, customer) values (?, ?)").use { ps ->
        ps.setLong(1, orderId)
        ps.setString(2, customer)
        ps.executeUpdate()
    }

    // The same connection, so the same transaction: if the insert above is rolled back, this message is not sent.
    // send() doesn't throw on its own. throwExceptionIfAny() does, so a failed send rolls back the insert too
    producer.send(connection, queue, SendMessage(payload)).throwExceptionIfAny()
}
```

### More than one message, more than one queue

Nothing above ties one business write to one message. This is an ordinary PostgreSQL transaction, so it can hold as many
sends as you need, to as many queues as you need. The order insert, the confirmation email, the picking task for the
warehouse and two analytics events either all exist or none of them do — and it is still one decision, the commit, that
makes it so.

```kotlin
dataSource.inTransaction { connection ->
    // Your business code here
    insertOrder(connection, orderId, customer)

    // One order, three kinds of follow-up work, three queues - and one producer for all of them, because a role
    // is not bound to a queue
    producer.send(connection, emailsQueue, SendMessage(ConfirmationEmail(orderId))).throwExceptionIfAny()
    producer.send(connection, warehouseQueue, SendMessage(PickingTask(orderId))).throwExceptionIfAny()

    // Several messages for the same queue are better sent in one call: one statement instead of two
    val analytics = listOf(SendMessage(orderCreated), SendMessage(revenueBooked))
    producer.send(connection, analyticsQueue, analytics).throwExceptionIfAny()
}
```

Until the commit none of this exists for anyone else. An uncommitted message is invisible to consumers, so no worker can
start on the confirmation email before the picking task is there, and the order of the sends inside the block does not
matter — all of them become visible at the same moment.

### The consuming side

The consuming side works the same way, when the work is a write to the same database. Receive a message, write the
result, delete the message:

```kotlin
val consumer = ConnectionAwareDatabaseConsumer()

dataSource.inTransaction { connection ->
    consumer.receive(connection, warehouseQueue)?.let { message ->
        // The real work goes here: the writes to your own tables that this message asks for
        connection.prepareStatement("insert into picking_list(order_id) values (?)").use { ps ->
            ps.setLong(1, message.data.orderId)
            ps.executeUpdate()
        }

        // Acknowledge in the same transaction: the insert and the delete are committed together
        consumer.delete(connection, warehouseQueue, message)
    }
}
```

This is also what "effectively-once" means in the [at-most-once caveats](#at-most-once-delivery). The write and the
acknowledgement are committed together, so after a crash you have either both of them or none.

Two things to know:

- **Only the writes to this database are covered.** A rollback can't take back an email or a call to another system. For
  such work use the ordinary `DatabaseConsumer`: receive, do the work, delete. The message can come twice, so the work
  must be safe to repeat.
- **A rollback takes back the `receive()` too.** The message is visible again at once, without waiting for its visibility
  timeout, and the attempt is not spent. So a message that fails every time never runs out of attempts: it comes back
  again and again, and never gets to the [DLQ](Architecture.md#dlq--dead-letter-queue).

### Where else this comes up

The same pattern appears in many other places, and often together with another recipe from this document. In all of them
the message is an event that goes into the queue in the same transaction as your own data:

- **A call to an external system** — a partner API, an outgoing webhook, a payment provider. You cannot make that call
  inside the transaction: a network call keeps the transaction open for as long as the other side needs to answer. Save
  your own data, put the message in the queue, and let a worker make the call later.
- **A second store that has no transactions** — a search index, a cache, an analytics table in another database. The
  message is the only link between the two stores, so it has to go into the queue together with the data it describes.
- **An incoming webhook** — save the event and put a message in the queue to process it later. Payment providers resend
  webhooks, so give the message a `dedup_key` meta-field with the event id from the provider, and let
  [deduplication](Architecture.md#deduplication) drop the repeated ones.
- **Work that has to happen later** — a trial period that ends in 14 days, an invoice reminder in 3 days. The transaction
  saves your data and puts the message in the queue, and [`delay`](../README.md#send-delay) keeps the message invisible
  until its time.
- **Work that may have to be cancelled** — the same reminder, when the invoice is paid earlier. The
  [Mutator](Architecture.md#mutator) sets `remaining_attempts` to 0, and the message dies before anyone receives it.

### Caveats

- **If you open the connection yourself, set `autoCommit` to `false`.** `inTransaction` does it for you, but a
  connection taken straight from a pool often arrives with `autoCommit = true`. Then every statement is committed on its
  own: your insert is already saved before `send` runs, and there is nothing left to roll back. Nothing fails, you simply
  do not get the atomicity you wrote the code for.
- **Check the `SendResult`.** `send` does not throw when a message is rejected — it returns a
  [`SendResult`](Architecture.md#batching-and-partial-inserts) with `failedMessages`, rolls that part back to a savepoint
  of its own, and leaves your transaction alive and ready to commit. With several sends in one transaction that is how
  you end up with the order saved and the email message missing. Call `result.throwExceptionIfAny()` inside the block, so
  a rejected message takes the whole transaction down with it.
- **Inside your transaction use only the `ConnectionAware*` roles.** `DatabaseProducer` and `DatabaseConsumer` open their
  own connection and commit it themselves, so their work goes into a different transaction and is committed separately
  from yours.
- **In PostgreSQL, DDL is part of the transaction.** A `create table` or an `alter table` inside the block is committed
  and rolled back together with everything else, exactly like an `insert`. If your transaction changes the schema as well
  as the data, be careful: this is PostgreSQL behaviour, and it is not how every database works.

A runnable version of both halves is [TransactionContextExample](../examples/src/main/kotlin/kolbasa/example/TransactionContextExample.kt), in Kotlin and in Java.

---

## Routing

**Problem.** All orders come to one queue, next to your service. But they are processed in different places: European
orders in a data center in Europe, American orders in the USA. Every order has to reach the queue of its own region.
Why the service doesn't send them there directly is explained in the
[README](../README.md#moving-messages-to-another-server): a send to a far server is slow, and fails when that server
can't be reached.

**Mechanism — one pipe per route.** A `QueuePipe` moves messages from one queue to another. It receives them like any
consumer, so it can take only the messages that match a filter. Routing is then several pipes on the same source queue,
each with its own filter and its own target queue. The key you route by has to be a meta-field, because a filter sees
only [meta-fields](Architecture.md#querying-by-meta-field).

```kotlin
val REGION = MetaField.ofString("region", FieldOption.SEARCH)   // indexed: every pipe filters by it

// The service sends every order here, to a queue on its own server, with the region in the metadata
val orders = Queue.of("orders", PredefinedDataTypes.ByteArray, Metadata.of(REGION))
producer.send(orders, SendMessage(payload, MetaValues.of(REGION.value("eu"))))

// Every pipe takes the orders from this queue
val source = PipeSource(orders, DatabaseConsumer(localDataSource))

// One pipe per region: it takes only the orders of its region and moves them to that region's server
fun route(condition: Condition, target: PipeTarget<ByteArray>): QueuePipe {
    val options = QueuePipeOptions.AS_IS_DEFAULT.copy(receiveOptions = ReceiveOptions(filter = condition))
    return QueuePipe.asIs(source, target, options)
}

val toEurope = route(REGION eq "eu", PipeTarget(europeOrders, DatabaseProducer(europeDataSource)))
val toUsa = route(REGION eq "us", PipeTarget(usaOrders, DatabaseProducer(usaDataSource)))

// Everything else, orders without a region too, goes to a queue on the same server, for you to look at
val unrouted = route(
    !(REGION oneOf listOf("eu", "us")) or isNull(REGION),
    PipeTarget(unroutedOrders, DatabaseProducer(localDataSource))
)

listOf(toEurope, toUsa, unrouted).forEach { QueueWorker(it).start() }
```

### Caveats

- **A message that no pipe takes stays forever.** Nobody receives it, so it spends no attempts, never dies and never
  goes to a DLQ. Nothing fails, and nobody notices. That is what the `unrouted` pipe is for. Its condition needs care:
  `neq` and `!` don't match a message without the field, because in SQL a comparison with NULL is never true. So add
  `isNull(REGION)`, as above. Then the size of the unrouted queue, from the [Inspector](Architecture.md#inspector),
  tells you whether the producers set the key right.
- **Route by the metadata, not by the payload.** A filter can't look into the payload, and a pipe can't skip a message
  to leave it for another pipe: a `flatMap` that returns nothing deletes the message from the source queue. So the
  producer has to put the key into the metadata when it sends.
- **One message, one route.** If two filters match the same message, the pipe that gets there first takes it, and the
  message goes to one target only. To deliver a message to several queues, send it to all of them at once, see
  [More than one message, more than one queue](#more-than-one-message-more-than-one-queue).

---

## Compressing and encrypting the payload

**Problem.** Two wishes that come up often. The payload is large, a JSON document of tens of kilobytes, and you want
it smaller: in the table, and on the network. Or the payload is sensitive, personal data or payment details, and must
not lie in the database as plain text, where anyone who can read the table, or a backup of it, can read it too.

**Mechanism — wrap the serializer.** A queue turns your message into the stored value with the `serializer` of its
[data type](Architecture.md#payload-data-types), and back with the `deserializer`. Both are your functions. So
compression and encryption are a `Binary` type, stored in a `bytea` column, whose serializer turns the message into
bytes and then compresses or encrypts them, and whose deserializer does the opposite. Nothing else in kolbasa knows
about it: producers, consumers, workers and pipes work exactly as before.

### Compression

First of all, PostgreSQL already compresses large values. A row larger than about 2 KB goes to
[TOAST](https://www.postgresql.org/docs/current/storage-toast.html), and its long values are compressed there without
any work from you: with `pglz` by default, or with the faster `lz4` from PostgreSQL 14 on, see
`default_toast_compression`. So to save disk alone, you rarely need anything.

Compressing in your own code is worth it when:

- **The network matters.** TOAST saves only the disk. A value travels over the network uncompressed, both ways, and the
  PostgreSQL protocol doesn't compress anything. For a [pipe](../README.md#moving-messages-to-another-server) to a far
  server, fewer bytes mean a faster send.
- **The messages are small, but there are many of them.** TOAST doesn't touch rows under about 2 KB.
- **You want a better ratio.** gzip, or zstd from a library, compresses better than `pglz`.

```kotlin
fun gzip(bytes: ByteArray): ByteArray {
    val buffer = ByteArrayOutputStream()
    GZIPOutputStream(buffer).use { it.write(bytes) }
    return buffer.toByteArray()
}

fun gunzip(bytes: ByteArray): ByteArray = GZIPInputStream(bytes.inputStream()).use { it.readBytes() }

// Order is your own class. Jackson, Kotlin serialization or any other JSON library turns it into JSON, and gzip makes
// the JSON several times smaller
val mapper = jacksonObjectMapper()

val COMPRESSED_ORDERS = DatabaseQueueDataType.Binary<Order>(
    serializer = { order -> gzip(mapper.writeValueAsBytes(order)) },
    deserializer = { bytes -> mapper.readValue(gunzip(bytes), Order::class.java) }
)

val orders = Queue.of("orders", COMPRESSED_ORDERS)
```

### Encryption

Encrypt in the serializer, decrypt in the deserializer. Then the table, its backups and its replicas hold only
encrypted bytes, and only the code that has the key can read a message. AES-GCM is the usual choice: it hides the data
and also detects any change to it.

```kotlin
class PayloadCipher(private val keys: Map<Byte, SecretKey>, private val currentKeyId: Byte) {

    private val random = SecureRandom()

    // Stored as: the key id (1 byte), a random IV (12 bytes), then the encrypted data with its tag
    fun encrypt(plain: ByteArray): ByteArray {
        val iv = ByteArray(12).also { random.nextBytes(it) }
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")   // not thread-safe: a new one for every call
        cipher.init(Cipher.ENCRYPT_MODE, keys.getValue(currentKeyId), GCMParameterSpec(128, iv))
        return byteArrayOf(currentKeyId) + iv + cipher.doFinal(plain)
    }

    fun decrypt(stored: ByteArray): ByteArray {
        val cipher = Cipher.getInstance("AES/GCM/NoPadding")
        cipher.init(Cipher.DECRYPT_MODE, keys.getValue(stored[0]), GCMParameterSpec(128, stored, 1, 12))
        return cipher.doFinal(stored, 13, stored.size - 13)
    }
}

// Key 2 encrypts the new messages, key 1 still reads the old ones
val cipher = PayloadCipher(keys = mapOf(1.toByte() to oldKey, 2.toByte() to newKey), currentKeyId = 2)

// Compress first, then encrypt: encrypted bytes look random and don't compress
val ENCRYPTED_ORDERS = DatabaseQueueDataType.Binary<Order>(
    serializer = { order -> cipher.encrypt(gzip(mapper.writeValueAsBytes(order))) },
    deserializer = { bytes -> mapper.readValue(gunzip(cipher.decrypt(bytes)), Order::class.java) }
)
```

### Caveats

- **The payload is no longer readable in SQL.** Instead of `jsonb` or text, the table holds bytes. You can't look into a
  message with `psql` while debugging, so keep in the [meta-fields](Architecture.md#meta-fields) what you need to find
  a message.
- **The metadata is not encrypted.** Meta-fields are ordinary columns, because filters and sorting work on them. Never
  put a secret there.
- **Keep the old keys.** A message is decrypted with the key it was encrypted with, so after a key change keep the old
  key until its messages are gone, from the DLQ and the archive too. Change keys regularly anyway: a random IV is safe
  for about four billion messages per key. The keys themselves belong in a secret store or a KMS, not in the code.
- **A message that can't be decrypted can't be received.** A missing key, or a damaged value, makes the deserializer
  throw. The message goes to the `ReadErrorHandler` of the consumer, spends its attempts, and then goes to the
  [DLQ](Architecture.md#dlq--dead-letter-queue) with its stored bytes, still encrypted and intact. Fix the key, and
  send the message back from there.
- **Switch on an empty queue.** A deserializer that expects compressed or encrypted bytes can't read the messages that
  were sent before it. Start a new queue, or put a format byte in front of the data, like the key id above.
- **A pipe needs neither the key nor your classes.** [`QueuePipe.asIs`](../README.md#moving-messages-to-another-server)
  moves the stored bytes as they are, without the deserializer. On the server of the pipe, declare the same queues with
  `PredefinedDataTypes.ByteArray` and the same meta-fields: the same tables, but no keys and no `Order` class there.
  Compressed messages cross the network compressed, too. That makes `asIs` the natural tool for [routing](#routing),
  simple or complex: the same few lines can spread messages over a hundred servers around the world, with nothing to
  set up for the payload.

---

## See also

- [Architecture.md](Architecture.md) — the primitives these recipes build on: [working inside your
  transaction](Architecture.md#working-inside-your-transaction), [meta-fields](Architecture.md#meta-fields)
  and [`FieldOption`](Architecture.md#fieldoption--indexing-and-uniqueness),
  [ordering and filtering](Architecture.md#querying-by-meta-field), the [message
  lifecycle](Architecture.md#message-lifecycle) and [how states are stored](Architecture.md#how-states-are-stored), the
  [Mutator](Architecture.md#mutator), and [sweep](Architecture.md#sweep).
- [README](../README.md) — runnable examples for [send delay](../README.md#send-delay), [filtering and
  sorting](../README.md#filtering-and-sorting), and [deduplication](../README.md#deduplication).
- [Message state transitions.md](Message%20state%20transitions.md) — the lifecycle in depth, including retry and
  uniqueness semantics that the TTL and at-most-once patterns lean on.
