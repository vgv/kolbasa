package kolbasa.cluster.admin

import kolbasa.cluster.schema.ShardSchema
import kolbasa.producer.ShardId
import kolbasa.producer.datasource.DatabaseProducer
import kolbasa.queue.PredefinedDataTypes
import kolbasa.queue.Queue
import kolbasa.schema.IdSchema
import kolbasa.schema.Node
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaHelpers
import kolbasa.test.AbstractPostgreSQLTest
import kolbasa.utils.JdbcHelpers.useStatement
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import javax.sql.DataSource

class InitClusterKtTest : AbstractPostgreSQLTest() {

    @Test
    fun testInitCluster_NewCluster() {
        val admin = ClusterAdmin(threeNodes())

        val plan = admin.planInitCluster()

        assertEquals(listOf(NODE_01, NODE_02, NODE_03), plan.nodes.newNodes.map { node -> node.id })
        // The shards are planned for the ids the nodes get: the nodes take turns
        assertEquals(ShardId.SHARD_COUNT, plan.shards.owners.size)
        assertEquals(listOf(NODE_01, NODE_02, NODE_03), (0..2).map { plan.shards.owners.getValue(ShardId.of(it)) })
        // The new rows go to every copy, so there is nothing to sync
        assertEquals(0, plan.copiesToSync)
        assertEquals(emptyList<NodeId>(), plan.unsafeNodes)
        assertFalse(plan.isEmpty)
        // The plan changes nothing
        dataSources().forEach { node ->
            assertFalse(IdSchema.nodeTableExists(node))
            assertFalse(ShardSchema.shardTableExists(node))
        }

        val result = admin.initCluster()

        assertEquals(listOf(NODE_01, NODE_02, NODE_03), result.initializedNodes)
        assertEquals(plan.shards.owners, result.owners)
        assertEquals(mapOf(NODE_01 to 0, NODE_02 to 0, NODE_03 to 0), result.changedRows)
        assertTrue(admin.checkShardMap().isClean, "${admin.checkShardMap()}")

        // Nothing is left to do
        assertTrue(admin.planInitCluster().isEmpty)
        val again = admin.initCluster()
        assertEquals(emptyList<NodeId>(), again.initializedNodes)
        assertEquals(emptyMap<ShardId, NodeId>(), again.owners)
        assertEquals(mapOf(NODE_01 to 0, NODE_02 to 0, NODE_03 to 0), again.changedRows)
    }

    @Test
    fun testInitCluster_NewNodeJoins() {
        ClusterAdmin(threeNodes() - NODE_03).initCluster()
        val admin = ClusterAdmin(threeNodes())

        val plan = admin.planInitCluster()

        // The new node gets an id and a copy of the map. Every shard has a node already
        assertEquals(listOf(NewNode(NODE_03, Node.MIN_BUCKET + 2, hasMessages = false)), plan.nodes.newNodes)
        assertTrue(plan.shards.isEmpty)
        assertEquals(1, plan.copiesToSync)

        val result = admin.initCluster()

        assertEquals(listOf(NODE_03), result.initializedNodes)
        assertEquals(emptyMap<ShardId, NodeId>(), result.owners)
        assertEquals(mapOf(NODE_01 to 0, NODE_02 to 0, NODE_03 to ShardId.SHARD_COUNT), result.changedRows)
        assertTrue(admin.checkShardMap().isClean, "${admin.checkShardMap()}")
    }

    @Test
    fun testPlanInitCluster_NodeWithMessages() {
        // A database used without a cluster: a queue with a message, and no q__node
        SchemaHelpers.createOrUpdateQueues(dataSourceFirstSchema, QUEUE)
        DatabaseProducer(dataSourceFirstSchema).send(QUEUE, "message").throwExceptionIfAny()

        // Alone, it becomes a cluster of one node, and that is safe
        assertEquals(emptyList<NodeId>(), ClusterAdmin(mapOf(NODE_02 to dataSourceFirstSchema)).planInitCluster().unsafeNodes)

        // Together with other nodes it is not: both the id and the shard map make it unsafe, and it is named once
        val plan = ClusterAdmin(threeNodes()).planInitCluster()
        assertEquals(listOf(NODE_02), plan.nodes.unsafeNodes)
        assertEquals(listOf(NODE_02), plan.shards.unsafeNodes)
        assertEquals(listOf(NODE_02), plan.unsafeNodes)
    }

    @Test
    fun testPlanInitCluster_RefusesAWrongId() {
        IdSchema.createAndInitIdTable(dataSource, NODE_01, identifierBucket = Node.MIN_BUCKET)

        val exception = assertThrows<ClusterOperationException.NodeIdMismatchException> {
            ClusterAdmin(threeNodes() - NODE_01 + (WRONG_ID to dataSource)).planInitCluster()
        }

        assertEquals(mapOf(WRONG_ID to NODE_01), exception.mismatches)
    }

    @Test
    fun testInitCluster_DataSources_NewCluster() {
        val ids = listOf(NodeId("node-0001"), NodeId("node-0002"), NodeId("node-0003"))

        val plan = ClusterAdmin.planInitCluster(dataSources())

        // The new nodes get their numbers in the order of the list
        assertEquals(ids, plan.nodes.newNodes.map { node -> node.id })
        assertEquals(emptyList<NodeId>(), plan.unsafeNodes)
        // The plan changes nothing
        dataSources().forEach { node -> assertFalse(IdSchema.nodeTableExists(node)) }

        val result = ClusterAdmin.initCluster(dataSources())

        assertEquals(ids, result.initializedNodes)
        assertEquals(plan.shards.owners, result.owners)
        assertEquals(ids, dataSources().map { node -> IdSchema.findNodeInfo(node)?.id })
        val admin = ClusterAdmin(ids.zip(dataSources()).toMap())
        assertTrue(admin.checkShardMap().isClean, "${admin.checkShardMap()}")

        // In another order, the nodes keep their ids and nothing is left to do
        assertTrue(ClusterAdmin.planInitCluster(dataSources().reversed()).isEmpty)
        val again = ClusterAdmin.initCluster(dataSources().reversed())
        assertEquals(emptyList<NodeId>(), again.initializedNodes)
        assertEquals(emptyMap<ShardId, NodeId>(), again.owners)
        assertEquals(ids, dataSources().map { node -> IdSchema.findNodeInfo(node)?.id })
    }

    @Test
    fun testInitCluster_DataSources_LowestFreeNumber() {
        // Set up by hand: node-01 takes number 1, and node-0003 takes 3
        ClusterAdmin(mapOf(NodeId("node-01") to dataSource, NodeId("node-0003") to dataSourceFirstSchema)).initCluster()

        val result = ClusterAdmin.initCluster(dataSources())

        assertEquals(listOf(NodeId("node-0002")), result.initializedNodes)
        assertEquals(NodeId("node-0002"), IdSchema.findNodeInfo(dataSourceSecondSchema)?.id)
    }

    @Test
    fun testInitCluster_DataSources_OtherIdsTakeNoNumber() {
        // Another prefix, and the prefix with something else than digits
        ClusterAdmin(mapOf(NodeId("db-0001") to dataSource, NodeId("node-x1") to dataSourceFirstSchema)).initCluster()

        val result = ClusterAdmin.initCluster(dataSources())

        assertEquals(listOf(NodeId("node-0001")), result.initializedNodes)
        assertEquals(NodeId("node-0001"), IdSchema.findNodeInfo(dataSourceSecondSchema)?.id)
    }

    @Test
    fun testInitCluster_DataSources_Prefix() {
        ClusterAdmin(mapOf(NodeId("node-0001") to dataSource)).initCluster()

        val result = ClusterAdmin.initCluster(dataSources(), nodeIdPrefix = "db-")

        // node-0001 has another prefix, so the numbers of db- start from 1
        assertEquals(listOf(NodeId("db-0001"), NodeId("db-0002")), result.initializedNodes)
        assertEquals(NodeId("db-0001"), IdSchema.findNodeInfo(dataSourceFirstSchema)?.id)
        assertEquals(NodeId("db-0002"), IdSchema.findNodeInfo(dataSourceSecondSchema)?.id)
    }

    @Test
    fun testPlanInitCluster_DataSources_NodeWithMessages() {
        SchemaHelpers.createOrUpdateQueues(dataSourceFirstSchema, QUEUE)
        DatabaseProducer(dataSourceFirstSchema).send(QUEUE, "message").throwExceptionIfAny()

        // The unsafe node is named by the id it gets
        assertEquals(listOf(NodeId("node-0002")), ClusterAdmin.planInitCluster(dataSources()).unsafeNodes)
    }

    @Test
    fun testInitCluster_DataSources_NodeTableWithoutRow() {
        IdSchema.createAndInitIdTable(dataSourceFirstSchema, NODE_02, identifierBucket = Node.MIN_BUCKET)
        dataSourceFirstSchema.useStatement { statement -> statement.execute("delete from ${IdSchema.NODE_TABLE_NAME}") }

        val exception = assertThrows<IllegalStateException> {
            ClusterAdmin.initCluster(dataSources())
        }

        val message = exception.message.orEmpty()
        assertTrue(message.startsWith("Nodes with a q__node table without its row:\n  node 2 of 3 ("), message)
        assertTrue(
            message.endsWith(
                "\nIf a node holds no data yet, drop q__node there and run again. Otherwise, restore the row by hand"
            ),
            message
        )
        // Nothing is written: the other nodes get no id
        assertFalse(IdSchema.nodeTableExists(dataSource))
        assertFalse(IdSchema.nodeTableExists(dataSourceSecondSchema))
    }

    @Test
    fun testInitCluster_DataSources_SameId() {
        ClusterAdmin(mapOf(NODE_01 to dataSource)).initCluster()

        // One database twice in the list
        val exception = assertThrows<IllegalStateException> {
            ClusterAdmin.initCluster(listOf(dataSource, dataSourceFirstSchema, dataSource))
        }

        val message = exception.message.orEmpty()
        assertTrue(message.startsWith("Nodes have the same id:\n  node-01: node 1 of 3 ("), message)
        assertFalse(IdSchema.nodeTableExists(dataSourceFirstSchema))
    }

    @Test
    fun testInitCluster_DataSources_WrongArguments() {
        assertThrows<IllegalArgumentException> { ClusterAdmin.planInitCluster(emptyList()) }
        assertThrows<IllegalArgumentException> { ClusterAdmin.initCluster(emptyList()) }

        // An id is the prefix and four digits, 100 characters at most
        val exception = assertThrows<IllegalArgumentException> {
            ClusterAdmin.initCluster(dataSources(), nodeIdPrefix = "x".repeat(97))
        }
        assertEquals(
            "Node id prefix is 97 characters long, at most 96 are allowed: a node id is the prefix and 4 digits, " +
                "100 characters at most",
            exception.message
        )
        dataSources().forEach { node -> assertFalse(IdSchema.nodeTableExists(node)) }

        val result = ClusterAdmin.initCluster(listOf(dataSource), nodeIdPrefix = "x".repeat(96))
        assertEquals(listOf(NodeId("x".repeat(96) + "0001")), result.initializedNodes)
    }

    // ---------- helpers ----------

    private fun threeNodes(): Map<NodeId, DataSource> =
        mapOf(NODE_01 to dataSource, NODE_02 to dataSourceFirstSchema, NODE_03 to dataSourceSecondSchema)

    private fun dataSources(): List<DataSource> = listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema)

    private companion object {
        val NODE_01 = NodeId("node-01")
        val NODE_02 = NodeId("node-02")
        val NODE_03 = NodeId("node-03")
        val WRONG_ID = NodeId("node-99")

        val QUEUE = Queue(
            name = "init_cluster_test",
            databaseDataType = PredefinedDataTypes.String
        )
    }
}
