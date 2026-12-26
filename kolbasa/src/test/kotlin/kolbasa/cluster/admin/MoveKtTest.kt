package kolbasa.cluster.admin

import kolbasa.cluster.fillShardTableEvenly
import kolbasa.cluster.schema.ShardSchema
import kolbasa.producer.SendMessage
import kolbasa.producer.SendOptions
import kolbasa.producer.SendRequest
import kolbasa.producer.ShardId
import kolbasa.producer.datasource.DatabaseProducer
import kolbasa.queue.PredefinedDataTypes
import kolbasa.queue.Queue
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaHelpers
import kolbasa.test.AbstractPostgreSQLTest
import kolbasa.utils.JdbcHelpers.readInt
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.sql.Connection
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource
import kotlin.concurrent.thread

/**
 * The move step against a two-node cluster – two schemas of one database
 *
 * Every shard starts on the source node, the one behind [dataSource], and two of them, both with rows, migrate to the
 * target node behind [dataSourceFirstSchema]. What is asserted is how the move treats the rows another transaction
 * holds.
 */
internal class MoveKtTest : AbstractPostgreSQLTest() {

    private lateinit var nodes: Map<NodeId, DataSource>
    private lateinit var sourceNode: NodeId

    @BeforeEach
    fun setUp() {
        val dataSources = listOf(dataSource, dataSourceFirstSchema)
        val sortedNodes = initNodes(dataSources)
        dataSources.forEach { SchemaHelpers.createOrUpdateQueues(it, QUEUE) }

        // Every shard starts on the source node, and every node has a copy of the shard map
        val source = sortedNodes.keys.first { sortedNodes[it] == dataSource }
        ShardSchema.createOrUpdateShardTable(dataSource)
        fillShardTableEvenly(dataSource, listOf(source))
        nodes = nodesById(dataSources)
        syncShards(nodes)
        sourceNode = source.id

        sendRows(FREE_SHARD)
        sendRows(LOCKED_SHARD)

        val targetNode = sortedNodes.keys.first { it != source }.id
        prepare(nodes, targetNode, listOf(ShardId.of(FREE_SHARD), ShardId.of(LOCKED_SHARD)), ProgressCallback.Ignore)
    }

    @Test
    fun testRowsLockedForAWhileAreMovedOnceTheLockIsGone() {
        val error = AtomicReference<Throwable>()
        val lock = lockShard(LOCKED_SHARD)
        val move = thread {
            try {
                move(nodes, includeTables = null, excludeTables = null, progressCallback = ProgressCallback.Ignore)
            } catch (e: Throwable) {
                error.set(e)
            }
        }

        // The free shard gets to the target while the locked one waits on the source
        waitFor { rowsInShard(dataSourceFirstSchema, FREE_SHARD) == ROWS_PER_SHARD }
        assertTrue(move.isAlive, "the move has to wait for the locked rows")
        assertEquals(ROWS_PER_SHARD, rowsInShard(dataSource, LOCKED_SHARD))

        lock.rollback()
        lock.close()
        move.join(Duration.ofSeconds(30).toMillis())

        assertFalse(move.isAlive, "the move has to end once the lock is gone")
        assertNull(error.get())
        assertEquals(ROWS_PER_SHARD, rowsInShard(dataSourceFirstSchema, LOCKED_SHARD))
        assertEquals(0, rowsInShard(dataSource, FREE_SHARD))
        assertEquals(0, rowsInShard(dataSource, LOCKED_SHARD))
    }

    @Test
    fun testRowsThatStayLockedStopTheMove() {
        val lock = lockShard(LOCKED_SHARD)
        val exception = try {
            assertThrows<ClusterOperationException.LockedRowsException> {
                move(
                    nodes,
                    includeTables = null,
                    excludeTables = null,
                    progressCallback = ProgressCallback.Ignore,
                    lockedRowsTimeout = Duration.ofSeconds(2)
                )
            }
        } finally {
            lock.rollback()
            lock.close()
        }

        assertEquals(mapOf(QUEUE.dbTableName to mapOf(sourceNode to ROWS_PER_SHARD.toLong())), exception.lockedRows)
        // Nothing is lost: the locked rows are still on the source, and the free ones did move
        assertEquals(ROWS_PER_SHARD, rowsInShard(dataSource, LOCKED_SHARD))
        assertEquals(ROWS_PER_SHARD, rowsInShard(dataSourceFirstSchema, FREE_SHARD))
    }

    @Test
    fun testTwoMovesNeverTakeTheSameRow() {
        val rowsMoved = AtomicLong()
        val countingProgress = object : ProgressCallback {
            override fun tableMoveProgress(tableName: String, from: NodeId, to: NodeId, batch: MoveBatchResult) {
                rowsMoved.addAndGet(batch.rowsMoved.toLong())
            }
        }

        val errors = ConcurrentLinkedQueue<Throwable>()
        val moves = (1..2).map {
            thread {
                try {
                    move(nodes, includeTables = null, excludeTables = null, progressCallback = countingProgress)
                } catch (e: Throwable) {
                    errors += e
                }
            }
        }
        moves.forEach { it.join(Duration.ofSeconds(60).toMillis()) }

        assertTrue(errors.isEmpty(), "$errors")
        // A row both moves had copied would be counted twice
        assertEquals(2L * ROWS_PER_SHARD, rowsMoved.get())
        assertEquals(ROWS_PER_SHARD, rowsInShard(dataSourceFirstSchema, FREE_SHARD))
        assertEquals(ROWS_PER_SHARD, rowsInShard(dataSourceFirstSchema, LOCKED_SHARD))
        assertEquals(0, rowsInShard(dataSource, FREE_SHARD))
        assertEquals(0, rowsInShard(dataSource, LOCKED_SHARD))
    }

    // ---------- helpers ----------

    private fun sendRows(shard: Int) {
        val request = SendRequest<Int>(
            (1..ROWS_PER_SHARD).map { SendMessage(it) },
            SendOptions(shard = shard)
        )
        request.effectiveShard = ShardId.of(shard)
        assertEquals(0, DatabaseProducer(dataSource).send(QUEUE, request).failedMessages)
    }

    /**
     * Locks every row of [shard] on the source node, until the returned connection rolls back
     */
    private fun lockShard(shard: Int): Connection {
        val connection = dataSource.connection
        connection.autoCommit = false
        connection.createStatement().use { statement ->
            statement.executeQuery("select id from ${QUEUE.dbTableName} where shard = $shard for update").close()
        }
        return connection
    }

    private fun rowsInShard(dataSource: DataSource, shard: Int): Int =
        dataSource.readInt("select count(*) from ${QUEUE.dbTableName} where shard = $shard")

    private fun waitFor(condition: () -> Boolean) {
        val deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos()
        while (!condition()) {
            assertTrue(System.nanoTime() < deadline, "the condition did not come true in 30 seconds")
            Thread.sleep(50)
        }
    }

    private companion object {
        val QUEUE = Queue.of("move_test", PredefinedDataTypes.Int)

        // Three batches each, so two moves have something to share
        const val ROWS_PER_SHARD = 3_000

        const val FREE_SHARD = 7
        const val LOCKED_SHARD = 500
    }
}
