package kolbasa.cluster.admin.check

import kolbasa.cluster.admin.ClusterAdmin
import kolbasa.cluster.admin.MisplacedMessagesResult
import kolbasa.cluster.admin.initNodes
import kolbasa.producer.SendMessage
import kolbasa.producer.SendOptions
import kolbasa.producer.SendRequest
import kolbasa.producer.ShardId
import kolbasa.producer.datasource.DatabaseProducer
import kolbasa.queue.DlqOptions
import kolbasa.queue.PredefinedDataTypes
import kolbasa.queue.Queue
import kolbasa.queue.QueueOptions
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaHelpers
import kolbasa.test.AbstractPostgreSQLTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import javax.sql.DataSource

/**
 * Three nodes: node-01 behind [dataSource], node-02 behind [dataSourceFirstSchema], node-03 behind
 * [dataSourceSecondSchema]
 */
internal class MisplacedMessagesTest : AbstractPostgreSQLTest() {

    private lateinit var admin: ClusterAdmin

    // A shard of node-01 and a shard of node-02
    private lateinit var shard01: ShardId
    private lateinit var shard02: ShardId

    @BeforeEach
    fun setUp() {
        val dataSources = listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema)
        dataSources.forEach { node -> SchemaHelpers.createOrUpdateQueues(node, ORDERS, PAYMENTS) }

        admin = ClusterAdmin(initNodes(dataSources).mapKeys { (node, _) -> node.id })
        admin.initCluster()

        val shardsByNode = admin.checkShardBalance().currentDistribution
        shard01 = shardsByNode.getValue(NODE_01).first()
        shard02 = shardsByNode.getValue(NODE_02).first()
    }

    @Test
    fun testMessagesOnTheirNodes_Clean() {
        send(dataSource, ORDERS, shard01, 3)
        send(dataSourceFirstSchema, ORDERS, shard02, 2)

        val result = admin.checkMisplacedMessages()

        assertTrue(result.isClean, "$result")
    }

    @Test
    fun testMessagesOnAWrongNode() {
        send(dataSource, ORDERS, shard01, 3)
        // Both node-02 and node-03 have messages of the shard of node-01
        send(dataSourceFirstSchema, ORDERS, shard01, 2)
        send(dataSourceSecondSchema, ORDERS, shard01, 1)
        send(dataSourceSecondSchema, PAYMENTS, shard01, 4)
        send(dataSourceSecondSchema, requireNotNull(ORDERS.deadLetterQueue), shard02, 5)

        val result = admin.checkMisplacedMessages()

        val expected = mapOf(
            NODE_02 to mapOf("q_orders" to 2L),
            NODE_03 to mapOf("q_orders" to 1L, "q_orders_dlq" to 5L, "q_payments" to 4L)
        )
        assertEquals(expected, result.onWrongNode)
        assertEquals(emptyMap<NodeId, Map<String, Long>>(), result.notMovedYet)
        assertFalse(result.isClean)
    }

    @Test
    fun testManyMessages_CountingStops() {
        val maxCount = MisplacedMessagesResult.MAX_COUNT
        // Both tables have messages of two shards: one table has one message less than the limit, the other one more
        send(dataSourceSecondSchema, ORDERS, shard01, 500)
        send(dataSourceSecondSchema, ORDERS, shard02, 499)
        send(dataSourceSecondSchema, PAYMENTS, shard01, 500)
        send(dataSourceSecondSchema, PAYMENTS, shard02, 501)

        val result = admin.checkMisplacedMessages()

        val expected = mapOf(NODE_03 to mapOf("q_orders" to maxCount - 1, "q_payments" to maxCount))
        assertEquals(expected, result.onWrongNode)
    }

    @Test
    fun testMigratingShard_NotMovedYetUntilTheDataIsMoved() {
        send(dataSource, ORDERS, shard01, 3)
        // Not a part of the migration
        send(dataSourceSecondSchema, PAYMENTS, shard02, 1)
        admin.prepareMigration(NODE_02, listOf(shard01))

        val prepared = admin.checkMisplacedMessages()
        assertEquals(mapOf(NODE_01 to mapOf("q_orders" to 3L)), prepared.notMovedYet)
        assertEquals(mapOf(NODE_03 to mapOf("q_payments" to 1L)), prepared.onWrongNode)

        admin.moveData()

        val moved = admin.checkMisplacedMessages()
        assertEquals(emptyMap<NodeId, Map<String, Long>>(), moved.notMovedYet)
        assertEquals(prepared.onWrongNode, moved.onWrongNode)
    }

    @Test
    fun testFinalizedBeforeTheDataIsMoved_OnWrongNode() {
        send(dataSource, ORDERS, shard01, 3)
        admin.prepareMigration(NODE_02, listOf(shard01))
        admin.finalizeMigration()

        val result = admin.checkMisplacedMessages()

        assertEquals(emptyMap<NodeId, Map<String, Long>>(), result.notMovedYet)
        assertEquals(mapOf(NODE_01 to mapOf("q_orders" to 3L)), result.onWrongNode)
    }

    private fun send(node: DataSource, queue: Queue<Int>, shard: ShardId, messages: Int) {
        val request = SendRequest((1..messages).map { SendMessage(it) }, SendOptions(shard = shard.id))
        request.effectiveShard = shard

        val result = DatabaseProducer(node).send(queue, request)
        assertEquals(0, result.failedMessages)
    }

    private companion object {
        val NODE_01 = NodeId("node-01")
        val NODE_02 = NodeId("node-02")
        val NODE_03 = NodeId("node-03")

        val ORDERS = Queue(
            name = "orders",
            databaseDataType = PredefinedDataTypes.Int,
            options = QueueOptions(dlqOptions = DlqOptions.DEFAULT)
        )
        val PAYMENTS = Queue.of("payments", PredefinedDataTypes.Int)
    }
}
