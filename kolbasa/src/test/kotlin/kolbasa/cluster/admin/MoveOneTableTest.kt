package kolbasa.cluster.admin

import io.mockk.mockk
import io.mockk.verifySequence
import kolbasa.cluster.Shards
import kolbasa.test.AbstractPostgreSQLTest
import kolbasa.consumer.ReceiveOptions
import kolbasa.consumer.datasource.DatabaseConsumer
import kolbasa.producer.Id
import kolbasa.producer.SendMessage
import kolbasa.producer.SendOptions
import kolbasa.producer.SendRequest
import kolbasa.producer.SendResult.Companion.onlySuccessful
import kolbasa.producer.ShardId
import kolbasa.producer.datasource.DatabaseProducer
import kolbasa.queue.DatabaseQueueDataType
import kolbasa.queue.Queue
import kolbasa.queue.meta.MetaField
import kolbasa.queue.meta.MetaValues
import kolbasa.queue.meta.Metadata
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaExtractor
import kolbasa.schema.SchemaHelpers
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.fail
import java.math.BigDecimal
import java.math.BigInteger
import java.time.Instant
import kotlin.random.Random
import java.util.concurrent.atomic.AtomicLong

internal class MoveOneTableTest : AbstractPostgreSQLTest() {

    val itemsToMove = 20_000
    val migrateBatchSize = 1000
    val shardsToMove = listOf(0, 1, 2, 3, 4, 5, 6, 7, 8, 9)
    val shardsToStay = listOf(10, 11, 12, 13, 14, 15, 16, 17, 18, 19)
    var sentItems = mutableMapOf<Id, SendMessage<Value>>()

    @BeforeEach
    fun before() {
        SchemaHelpers.createOrUpdateQueues(dataSource, queue)
        SchemaHelpers.createOrUpdateQueues(dataSourceFirstSchema, queue)

        // shard => messages to send
        val dataToSend = (1..itemsToMove)
            .map { _ ->
                val shard = if (Random.nextBoolean()) {
                    shardsToMove.random()
                } else {
                    shardsToStay.random()
                }

                SendMessage(data = Value(shard), meta = randomTestMeta())
            }
            .groupBy { it.data.value }


        // send messages to the source database
        val producer = DatabaseProducer(dataSource)
        dataToSend.forEach { (shard, messages) ->
            val request = SendRequest(messages, SendOptions(shard = shard))
            request.effectiveShard = ShardId.of(shard)
            val (failedCount, result) = producer.send(queue, request)

            assertEquals(0, failedCount)
            result.onlySuccessful().forEach {
                sentItems[it.id] = it.message
            }
        }

        // check that all messages were sent
        assertEquals(itemsToMove, sentItems.size)
    }

    @Test
    fun move() {
        // Just to check before migration that the target database is empty
        val consumer = DatabaseConsumer(dataSourceFirstSchema)
        consumer.receive(queue)?.let { message ->
            fail("There should be no messages in the target database, but found at least one: $message")
        }

        // start migration
        val tableSchema = SchemaExtractor
            .extractRawSchema(dataSource, setOf(queue.dbTableName))
            .values
            .first()

        val callback = mockk<ProgressCallback>(relaxed = true)

        val moveOneTable = MoveOneTable(
            sourceNode = SOURCE_NODE,
            sourceDataSource = dataSource,
            targetNode = TARGET_NODE,
            targetDataSource = dataSourceFirstSchema,
            moveProgressCallback = callback,
            shards = Shards(shardsToMove.map(ShardId::of)),
            table = tableSchema,
            rowsPerBatch = migrateBatchSize,
            totalRowsMoved = AtomicLong()
        )
        val migratedItems = moveOneTable.move()

        // after migration check that all required messages with (shard=shardsToMove) were moved
        var foundItems = 0
        do {
            val messages = consumer.receive(queue, limit = 100, receiveOptions = ReceiveOptions(readMetadata = true))
            messages.forEach { message ->
                // check that the shard is in the list of shards to move
                val shard = message.data.value
                assertTrue(
                    shardsToMove.contains(shard),
                    "Shard $shard should be in the list of shards to move: $shardsToMove"
                )

                // check that the meta fields were moved correctly
                val originalMsg = requireNotNull(sentItems[message.id])
                assertEquals(originalMsg.meta, message.meta)
            }
            consumer.delete(queue, messages)

            foundItems += messages.size
        } while (messages.isNotEmpty())

        assertEquals(migratedItems, foundItems.toLong())

        // check that the callback was called correctly
        verifySequence {
            callback.tableMoveStarted(queue.dbTableName, SOURCE_NODE, TARGET_NODE)

            // Every batch reports how much it moved plus both running totals; the empty batch that ends
            // the loop is not reported at all. One MoveOneTable starts from a fresh counter, so here the
            // table total and the run total are the same number
            var movedSoFar = 0L
            while (movedSoFar < migratedItems) {
                val batchRowsMoved = minOf(migrateBatchSize.toLong(), migratedItems - movedSoFar).toInt()
                movedSoFar += batchRowsMoved
                val batch = MoveBatchResult(
                    rowsMoved = batchRowsMoved,
                    newIds = emptyMap(),
                    droppedDuplicates = emptyList(),
                    tableRowsMoved = movedSoFar,
                    totalRowsMoved = movedSoFar
                )
                callback.tableMoveProgress(queue.dbTableName, SOURCE_NODE, TARGET_NODE, batch)
            }

            callback.tableMoveFinished(queue.dbTableName, SOURCE_NODE, TARGET_NODE, migratedItems)
        }
    }

    companion object {
        private val SOURCE_NODE = NodeId("node-01")
        private val TARGET_NODE = NodeId("node-02")

        internal val STRING_FIELD = MetaField.ofString("string_field")
        internal val LONG_FIELD = MetaField.ofLong("long_field")
        internal val INT_FIELD = MetaField.ofInt("int_field")
        internal val SHORT_FIELD = MetaField.ofShort("short_field")
        internal val BYTE_FIELD = MetaField.ofByte("byte_field")
        internal val BOOLEAN_FIELD = MetaField.ofBoolean("boolean_field")
        internal val DOUBLE_FIELD = MetaField.ofDouble("double_field")
        internal val FLOAT_FIELD = MetaField.ofFloat("float_field")
        internal val BI_FIELD = MetaField.ofBigInteger("big_integer_field")
        internal val BD_FIELD = MetaField.ofBigDecimal("big_decimal_field")
        internal val INSTANT_FIELD = MetaField.ofInstant("instant_field")

        internal data class Value(val value: Int)

        internal val queue = Queue.of(
            "test_queue",
            DatabaseQueueDataType.Json<Value>(
                serializer = { "{\"value\": ${it.value}}" },
                deserializer = { Value(it.removeSurrounding("{\"value\": ", "}").toInt()) }),
            metadata = Metadata.of(
                STRING_FIELD,
                LONG_FIELD,
                INT_FIELD,
                SHORT_FIELD,
                BYTE_FIELD,
                BOOLEAN_FIELD,
                DOUBLE_FIELD,
                FLOAT_FIELD,
                BI_FIELD,
                BD_FIELD,
                INSTANT_FIELD
            )
        )

        internal fun randomTestMeta(): MetaValues {
            return MetaValues.of(
                STRING_FIELD.value(('a'..'z').toList().shuffled().take(Random.nextInt(5, 10)).joinToString("")),
                LONG_FIELD.value(Random.nextLong()),
                INT_FIELD.value(Random.nextInt()),
                SHORT_FIELD.value(Random.nextInt().toShort()),
                BYTE_FIELD.value(Random.nextInt().toByte()),
                BOOLEAN_FIELD.value(Random.nextBoolean()),
                DOUBLE_FIELD.value(Random.nextDouble(Double.MIN_VALUE, Double.MAX_VALUE)),
                FLOAT_FIELD.value(Random.nextFloat() * 1_000_000),
                BI_FIELD.value(BigInteger.valueOf(Random.nextLong())),
                BD_FIELD.value(BigDecimal.valueOf(Random.nextDouble())),
                INSTANT_FIELD.value(Instant.ofEpochSecond(Random.nextLong(0, 1_000_000_000), 0))
            )
        }
    }

}
