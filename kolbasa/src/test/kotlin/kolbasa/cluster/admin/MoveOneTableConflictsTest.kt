package kolbasa.cluster.admin

import kolbasa.cluster.Shards
import kolbasa.producer.Id
import kolbasa.producer.SendMessage
import kolbasa.producer.SendOptions
import kolbasa.producer.SendRequest
import kolbasa.producer.SendResult.Companion.onlySuccessful
import kolbasa.producer.ShardId
import kolbasa.producer.datasource.DatabaseProducer
import kolbasa.queue.PredefinedDataTypes
import kolbasa.queue.Queue
import kolbasa.queue.meta.FieldOption
import kolbasa.queue.meta.MetaField
import kolbasa.queue.meta.MetaValues
import kolbasa.queue.meta.Metadata
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaExtractor
import kolbasa.schema.SchemaHelpers
import kolbasa.test.AbstractPostgreSQLTest
import kolbasa.utils.JdbcHelpers.readInt
import kolbasa.utils.JdbcHelpers.readStringList
import kolbasa.utils.JdbcHelpers.useStatement
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

/**
 * What the move of one table does with the rows the target node does not take as they are
 *
 * The source node is behind [dataSource], the target node behind [dataSourceFirstSchema]: two schemas of one database.
 * Every row lives in one shard, and every message has a unique meta field.
 */
internal class MoveOneTableConflictsTest : AbstractPostgreSQLTest() {

    @BeforeEach
    fun setUp() {
        SchemaHelpers.createOrUpdateQueues(dataSource, QUEUE)
        SchemaHelpers.createOrUpdateQueues(dataSourceFirstSchema, QUEUE)

        // Both tables start their ids at the same value. The messages the target gets in a test must not take the
        // ids of the source messages by chance
        dataSourceFirstSchema.useStatement { statement ->
            statement.executeQuery(
                "select setval(seq::regclass, nextval(seq::regclass) + 1000000) " +
                    "from pg_get_serial_sequence('${QUEUE.dbTableName}', 'id') as seq"
            ).close()
        }
    }

    @Test
    fun testRowsTheTargetAlreadyHasAreNotCopiedTwice() {
        val ids = send(dataSource, KEYS)
        // A move that was interrupted after the target committed: three rows are on both nodes
        copyToTarget(ids.take(3))

        val batches = moveTable()

        assertEquals(KEYS.size, rowsOn(dataSourceFirstSchema))
        assertEquals(0, rowsOn(dataSource))
        assertEquals(KEYS.size, batches.sumOf { it.rowsMoved })
        assertTrue(batches.all { it.droppedDuplicates.isEmpty() })
    }

    @Test
    fun testRowsAUniqueFieldKeepsOutAreDroppedAndReported() {
        val ids = send(dataSource, KEYS)
        // The target has live messages of its own with the first three keys
        send(dataSourceFirstSchema, KEYS.take(3))

        val batches = moveTable()

        // The target keeps its own three messages and gets the other seven
        assertEquals(KEYS.size, rowsOn(dataSourceFirstSchema))
        assertEquals(KEYS.sorted(), keysOn(dataSourceFirstSchema))
        assertEquals(0, rowsOn(dataSource))
        assertEquals(KEYS.size - 3, batches.sumOf { it.rowsMoved })
        assertEquals(ids.take(3).toSet(), batches.flatMap { it.droppedDuplicates }.toSet())
    }

    @Test
    fun testOneBatchWithTheSameRowsAndDuplicates() {
        val ids = send(dataSource, KEYS)
        copyToTarget(ids.take(3))
        send(dataSourceFirstSchema, KEYS.takeLast(2))

        val batches = moveTable()

        assertEquals(1, batches.size)
        assertEquals(KEYS.size, rowsOn(dataSourceFirstSchema))
        assertEquals(0, rowsOn(dataSource))
        assertEquals(KEYS.size - 2, batches.single().rowsMoved)
        assertEquals(ids.takeLast(2).toSet(), batches.single().droppedDuplicates.toSet())
    }

    @Test
    fun testADifferentMessageUnderTheSameIdStopsTheMoveAndLosesNothing() {
        val ids = send(dataSource, KEYS)
        // The target has a different message under the id of the first source row: another shard, another key
        copyToTarget(ids.take(1))
        dataSourceFirstSchema.useStatement { statement ->
            statement.executeUpdate(
                "update ${QUEUE.dbTableName} set shard = ${SHARD + 1}, ${KEY.dbColumnName} = 'other' " +
                    "where id = ${ids.first().localId}"
            )
        }

        assertThrows<IllegalStateException> {
            moveTable()
        }

        // Both transactions rolled back
        assertEquals(KEYS.size, rowsOn(dataSource))
        assertEquals(1, rowsOn(dataSourceFirstSchema))
    }

    // ---------- helpers ----------

    private fun send(dataSource: DataSource, keys: List<String>): List<Id> {
        val messages = keys.map { key -> SendMessage(1, MetaValues.of(KEY.value(key))) }
        val request = SendRequest(messages, SendOptions(shard = SHARD))
        request.effectiveShard = ShardId.of(SHARD)

        val result = DatabaseProducer(dataSource).send(QUEUE, request)
        assertEquals(0, result.failedMessages)
        return result.onlySuccessful().map { it.id }
    }

    /**
     * Copies the source rows with [ids] to the target as they are
     */
    private fun copyToTarget(ids: List<Id>) {
        val idList = ids.joinToString(",") { it.localId.toString() }
        dataSource.useStatement { statement ->
            statement.executeUpdate(
                "insert into $FIRST_SCHEMA_NAME.${QUEUE.dbTableName} " +
                    "select * from ${QUEUE.dbTableName} where id in ($idList)"
            )
        }
    }

    private fun moveTable(): List<MoveBatchResult> {
        val table = SchemaExtractor.extractRawSchema(dataSource, setOf(QUEUE.dbTableName)).values.single()
        val batches = mutableListOf<MoveBatchResult>()
        val callback = object : ProgressCallback {
            override fun tableMoveProgress(tableName: String, from: NodeId, to: NodeId, batch: MoveBatchResult) {
                batches += batch
            }
        }

        MoveOneTable(
            sourceNode = SOURCE_NODE,
            sourceDataSource = dataSource,
            targetNode = TARGET_NODE,
            targetDataSource = dataSourceFirstSchema,
            moveProgressCallback = callback,
            shards = Shards(listOf(ShardId.of(SHARD))),
            table = table,
            rowsPerBatch = 1000,
            totalRowsMoved = AtomicLong()
        ).move()

        return batches
    }

    private fun rowsOn(dataSource: DataSource): Int =
        dataSource.readInt("select count(*) from ${QUEUE.dbTableName}")

    private fun keysOn(dataSource: DataSource): List<String> =
        dataSource.readStringList("select ${KEY.dbColumnName} from ${QUEUE.dbTableName} order by ${KEY.dbColumnName}")

    private companion object {
        val SOURCE_NODE = NodeId("node-01")
        val TARGET_NODE = NodeId("node-02")

        val KEY = MetaField.ofString("key", FieldOption.ALL_LIVE_UNIQUE)
        val QUEUE = Queue.of("move_conflicts", PredefinedDataTypes.Int, metadata = Metadata.of(KEY))

        const val SHARD = 7

        val KEYS = (1..10).map { "key-%02d".format(it) }
    }
}
