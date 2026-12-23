package kolbasa.cluster

import kolbasa.cluster.admin.initCluster
import kolbasa.test.AbstractPostgreSQLTest
import kolbasa.cluster.schema.ShardSchema
import kolbasa.consumer.Message
import kolbasa.consumer.datasource.DatabaseConsumer
import kolbasa.producer.ProducerOptions
import kolbasa.producer.SendMessage
import kolbasa.producer.SendOptions
import kolbasa.producer.SendRequest
import kolbasa.producer.ShardId
import kolbasa.queue.DatabaseQueueDataType
import kolbasa.queue.PredefinedDataTypes
import kolbasa.queue.Queue
import kolbasa.schema.IdSchema
import kolbasa.schema.SchemaHelpers
import kolbasa.utils.JdbcHelpers.useStatement
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.fail
import java.sql.Statement
import java.util.concurrent.Executors
import javax.sql.DataSource
import kotlin.collections.isNotEmpty

class ClusterProducerTest : AbstractPostgreSQLTest() {

    private val messagesToSend = 1_000

    private val queue = Queue.of("test", PredefinedDataTypes.Int)

    private val dataSources by lazy { listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema) }
    private lateinit var cluster: Cluster
    private lateinit var clusterProducer: ClusterProducer

    @BeforeEach
    fun before() {
        initCluster(dataSources)
        dataSources.forEach { dataSource ->
            SchemaHelpers.createOrUpdateQueues(dataSource, queue)
        }

        cluster = Cluster(dataSources, emptyList())
        cluster.updateTopology()

        clusterProducer = ClusterProducer(cluster, shardStrategy = ShardStrategy.Random)
    }

    @Test
    fun testShardStrategy_PicksShardWhenNothingElseDoes() {
        val producer = ClusterProducer(cluster, shardStrategy = ShardStrategy.Fixed(123))

        val sendResult = producer.send(queue, 1)

        assertEquals(listOf(ShardId.of(123)), sendResult.onlySuccessful().map { it.id.shard })
    }

    @Test
    fun testSameRequest_SentAgainWhileBeingSent_KeepsItsShard() {
        // Two shards on different nodes
        val shards = cluster.getTopology().shards
        val firstShard = shards.values.first()
        val secondShard = shards.values.first { it.producerNode != firstShard.producerNode }
        val firstProducer = ClusterProducer(cluster, shardStrategy = ShardStrategy.Fixed(firstShard.shard.id))
        val secondProducer = ClusterProducer(cluster, shardStrategy = ShardStrategy.Fixed(secondShard.shard.id))

        // The serializer runs when the node is already chosen, and the row is not written yet. So this is what another
        // thread with the same request does, but without threads
        val request = SendRequest(listOf(SendMessage(1)))
        var sendAgain = true
        val slowType = DatabaseQueueDataType.Int<Int>(
            serializer = { value ->
                if (sendAgain) {
                    sendAgain = false
                    secondProducer.send(queue, request).throwExceptionIfAny()
                }
                value
            },
            deserializer = { it }
        )
        val result = firstProducer.send(Queue.of(queue.name, slowType), request)

        assertEquals(listOf(firstShard.shard), result.onlySuccessful().map { it.id.shard })
        listOf(firstShard, secondShard).forEach { shard ->
            val node = requireNotNull(cluster.getTopology().nodes[shard.producerNode])
            assertEquals(listOf(shard.shard), readData(node).map { it.id.shard })
        }
    }

    @Test
    fun testSameRequest_ConcurrentSends_StoredOnTheNodesOfTheirShards() {
        val threads = 16
        val executor = Executors.newFixedThreadPool(threads)
        try {
            val producer = ClusterProducer(cluster, ProducerOptions(asyncExecutor = executor), ShardStrategy.Random)
            repeat(20) {
                val request = SendRequest(listOf(SendMessage(1)))
                (1..threads)
                    .map { producer.sendAsync(queue, request) }
                    .forEach { it.get().throwExceptionIfAny() }
            }
        } finally {
            executor.shutdown()
        }

        val topology = cluster.getTopology()
        var stored = 0
        topology.nodes.forEach { (nodeId, dataSource) ->
            readData(dataSource).forEach { message ->
                assertEquals(nodeId, topology.shards.getValue(message.id.shard).producerNode, "$message")
                stored++
            }
        }
        assertEquals(20 * threads, stored)
    }

    @Test
    fun testMessagesDistribution_SendOneMessageAndCheckShard() {
        val shard = 123

        val sendRequest = SendRequest(listOf(SendMessage(shard)), SendOptions(shard = shard))
        val sendResult = clusterProducer.send(queue, sendRequest)

        // read directly from the producer node
        val producerNode = requireNotNull(cluster.getTopology().shards[ShardId.of(shard)]?.producerNode)
        val dataSource = requireNotNull(cluster.getTopology().nodes[producerNode])
        val consumer = DatabaseConsumer(dataSource)
        val rawMessages = consumer.receive(queue, messagesToSend)

        assertEquals(1, rawMessages.size)
        assertEquals(sendResult.onlySuccessful().map { it.id }, rawMessages.map { it.id })
        assertEquals(sendResult.onlySuccessful().map { it.message.data }, rawMessages.map { it.data })
    }

    @Test
    fun testMessagesDistribution_SendOneMessageIfProducerNodeFailed() {
        // change producer node to 'unknown' for this dataSource
        val node = requireNotNull(IdSchema.findNodeInfo(dataSource))
        val stringId: String = node.id.id
        findDataSourceWithInitializedShard(dataSources).useStatement { statement: Statement ->
            val sql = """
                       update
                            ${ShardSchema.SHARD_TABLE_NAME}
                       set
                            ${ShardSchema.PRODUCER_NODE_COLUMN_NAME} = 'unknown',
                            ${ShardSchema.CONSUMER_NODE_COLUMN_NAME} = 'unknown'
                       where
                            ${ShardSchema.PRODUCER_NODE_COLUMN_NAME} = '$stringId'
                   """.trimIndent()
            statement.executeUpdate(sql)
        }
        // re-read cluster topology after shards changing
        cluster.updateTopology()

        // send to random nodes
        val results = (1..messagesToSend).map {
            val shard = ShardStrategy.Random.getShard()
            val sendRequest = SendRequest<Int>(listOf(SendMessage(shard)), SendOptions(shard = shard))
            clusterProducer.send(queue, sendRequest)
        }

        // Test that all messages were sent successfully
        results.forEach { sendResult ->
            assertEquals(0, sendResult.failedMessages)
            sendResult.onlySuccessful().forEach {
                assertEquals(it.message.data, it.id.shard.id)
            }
        }

        // Read from the specified shard using direct consumer
        val first = readData(dataSource)
        val second = readData(dataSourceFirstSchema)
        val third = readData(dataSourceSecondSchema)

        // Check that "non-existing" node didn't receive any messages
        assertEquals(0, first.size)
        // Check that other nodes received all messages
        assertEquals(messagesToSend, second.size + third.size)
    }

    @Test
    fun testMessagesDistribution_SendOneMessageIfAllProducerNodesNotFound() {
        // change producer node to 'unknown' for all dataSource
        findDataSourceWithInitializedShard(dataSources).useStatement { statement: Statement ->
            val sql = """
                       update
                            ${ShardSchema.SHARD_TABLE_NAME}
                       set
                            ${ShardSchema.PRODUCER_NODE_COLUMN_NAME} = 'unknown',
                            ${ShardSchema.CONSUMER_NODE_COLUMN_NAME} = 'unknown'
                   """.trimIndent()
            statement.executeUpdate(sql)
        }
        // re-read cluster topology after shards changing
        cluster.updateTopology()
        // check that all producer nodes are NOT THE SAME that really existing nodes
        val allProducerNodes = cluster.getTopology().shards.values.map { it.producerNode }.toSet()
        val allNodes = cluster.getTopology().nodes.keys
        assertTrue(allNodes.intersect(allProducerNodes).isEmpty(), "allNodes: $allNodes, allProducerNodes: $allProducerNodes")

        // send to random nodes
        val results = (1..messagesToSend).map {
            val shard = ShardStrategy.Random.getShard()
            val sendRequest = SendRequest(listOf(SendMessage(shard)), SendOptions(shard = shard))
            clusterProducer.send(queue, sendRequest)
        }

        // Test that all messages were sent successfully
        results.forEach { sendResult ->
            assertEquals(0, sendResult.failedMessages)
            sendResult.onlySuccessful().forEach {
                assertEquals(it.message.data, it.id.shard.id)
            }
        }

        // Read from the specified shard using direct consumer
        val first = readData(dataSource)
        val second = readData(dataSourceFirstSchema)
        val third = readData(dataSourceSecondSchema)

        // Check that all messages have been distributed across all nodes
        assertEquals(messagesToSend, first.size + second.size + third.size)
    }

    @Test
    fun testMessagesDistribution_SingleShard() {
        val shard = 123

        val results = (1..messagesToSend).map {
            val sendRequest = SendRequest(listOf(SendMessage(shard)), SendOptions(shard = shard))
            clusterProducer.send(queue, sendRequest)
        }

        // Test that all messages were sent successfully and only to the specified shard
        results.forEach { sendResult ->
            assertEquals(0, sendResult.failedMessages)
            sendResult.onlySuccessful().forEach {
                assertEquals(shard, it.id.shard.id)
                assertEquals(it.message.data, it.id.shard.id)
            }
        }

        // Read from the specified shard using direct consumer
        val first = readData(dataSource)
        val second = readData(dataSourceFirstSchema)
        val third = readData(dataSourceSecondSchema)

        if (first.isNotEmpty()) {
            assertEquals(messagesToSend, first.size)
            assertTrue(second.isEmpty(), "$second")
            assertTrue(third.isEmpty(), "$third")
        } else if (second.isNotEmpty()) {
            assertEquals(messagesToSend, second.size)
            assertTrue(first.isEmpty(), "$first")
            assertTrue(third.isEmpty(), "$third")
        } else if (third.isNotEmpty()) {
            assertEquals(messagesToSend, third.size)
            assertTrue(first.isEmpty(), "$first")
            assertTrue(second.isEmpty(), "$second")
        } else {
            fail("No messages were received")
        }
    }

    @Test
    fun testMessagesDistribution_RandomShard() {
        val results = (1..messagesToSend).map {
            val shard = ShardStrategy.Random.getShard()
            val sendRequest = SendRequest(listOf(SendMessage(shard)), SendOptions(shard = shard))
            clusterProducer.send(queue, sendRequest)
        }

        // Test that all messages were sent successfully and only to the specified shard
        results.forEach { sendResult ->
            assertEquals(0, sendResult.failedMessages)
            sendResult.onlySuccessful().forEach {
                assertEquals(it.message.data, it.id.shard.id)
            }
        }


        // Read from the specified shard using direct consumer
        val first = readData(dataSource)
        val second = readData(dataSourceFirstSchema)
        val third = readData(dataSourceSecondSchema)

        assertEquals(messagesToSend, first.size + second.size + third.size)
    }

    private fun readData(dataSource: DataSource): List<Message<Int>> {
        val consumer = DatabaseConsumer(dataSource)
        val messages = consumer.receive(queue, messagesToSend)
        consumer.delete(queue, messages)
        return messages
    }

}

fun findDataSourceWithInitializedShard(dataSources: List<DataSource>): DataSource {
    dataSources.forEach { ds ->
        val shards = try {
            ShardSchema.readShards(ds)
        } catch (_: Exception) {
            // Shard table doesn't exist
            emptyMap()
        }

        // Shard table is 100% initialized
        if (shards.size == ShardId.SHARD_COUNT) {
            return ds
        }
    }

    throw IllegalStateException("No fully initialized shard table found")
}
