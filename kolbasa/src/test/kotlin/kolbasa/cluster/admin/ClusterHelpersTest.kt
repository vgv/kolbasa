package kolbasa.cluster.admin

import kolbasa.test.AbstractPostgreSQLTest
import kolbasa.cluster.Shard
import kolbasa.cluster.fillShardTableEvenly
import kolbasa.cluster.schema.ShardSchema
import kolbasa.producer.ShardId
import kolbasa.schema.IdSchema
import kolbasa.schema.NodeId
import kolbasa.utils.JdbcHelpers.useStatement
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.sql.Statement
import java.time.Instant
import kotlin.IllegalStateException

class ClusterHelpersTest : AbstractPostgreSQLTest() {

    @Test
    fun testReadClusterNodes_ReadsEveryNode() {
        val dataSources = listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema)
        val expected = initNodes(dataSources)

        val nodes = ClusterHelpers.readClusterNodes(dataSources)

        assertEquals(expected, nodes)
        // A node is equal to another one by its id alone, so the buckets are compared on their own
        assertEquals(expected.keys.map { it.identifiersBucket }, nodes.keys.map { it.identifiersBucket })
    }

    @Test
    fun testReadClusterNodes_NodesWithoutId_NothingCreated() {
        // The second node has an empty q__node, and the third one has none
        initNodes(listOf(dataSource, dataSourceFirstSchema))
        dataSourceFirstSchema.useStatement { statement -> statement.execute("delete from ${IdSchema.NODE_TABLE_NAME}") }
        val dataSources = listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema)

        val exception = assertThrows<IllegalStateException> {
            ClusterHelpers.readClusterNodes(dataSources)
        }

        assertEquals(
            "Nodes without an id:\n" +
                "  node 2 of 3 ($dataSourceFirstSchema): q__node has no active row. Check the cluster\n" +
                "  node 3 of 3 ($dataSourceSecondSchema): there is no q__node table\n" +
                "Initialize the cluster first, with ClusterAdmin.initCluster(): see \"Enabling cluster mode in code\" in " +
                "https://github.com/vgv/kolbasa/blob/main/docs/Cluster%20architecture.md#enabling-cluster-mode-in-code",
            exception.message
        )
        assertNull(IdSchema.findNodeInfo(dataSourceFirstSchema))
        assertFalse(IdSchema.nodeTableExists(dataSourceSecondSchema))
    }

    @Test
    fun testReadClusterNodes_SameId() {
        initNodes(listOf(dataSource, dataSourceFirstSchema))
        // Two data sources of one database
        val dataSources = listOf(dataSource, dataSourceFirstSchema, dataSource)

        val exception = assertThrows<IllegalStateException> {
            ClusterHelpers.readClusterNodes(dataSources)
        }

        assertEquals(
            "Nodes have the same id:\n" +
                "  node-01: node 1 of 3 ($dataSource), node 3 of 3 ($dataSource)\n" +
                "Two data sources point at one database, or a database was copied. Check the cluster",
            exception.message
        )
    }

    @Test
    fun testReadShards_MergesTheCopiesOfEveryNode() {
        val nodes = initNodes(listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema))
        val (first, second, third) = nodes.values.toList()

        // The same map on two nodes, the third one has no table yet
        ShardSchema.createOrUpdateShardTable(first)
        fillShardTableEvenly(first, nodes.keys.toList())
        ShardSchema.createOrUpdateShardTable(second)
        ShardSchema.writeShards(second, ShardSchema.readShards(first).values)

        // An operator edits the copy of the second node, and no application has spread the edit yet
        second.useStatement { statement: Statement ->
            statement.execute(
                "update ${ShardSchema.SHARD_TABLE_NAME} set ${ShardSchema.PRODUCER_NODE_COLUMN_NAME} = 'node-x', " +
                    "${ShardSchema.CONSUMER_NODE_COLUMN_NAME} = 'node-x' where ${ShardSchema.SHARD_COLUMN_NAME} = 17"
            )
        }

        val shardMap = ClusterHelpers.readShards(nodes)

        // The second copy has the newest row of every shard
        assertEquals(ShardSchema.readShards(second), shardMap.mergedShards)
        assertEquals(NodeId("node-x"), shardMap.mergedShards[ShardId.of(17)]?.producerNode)

        // Reading changes nothing: the first node still has its old row, the third one still has no table
        assertNotEquals(NodeId("node-x"), ShardSchema.readShards(first)[ShardId.of(17)]?.producerNode)
        assertFalse(ShardSchema.shardTableExists(third))
        assertEquals(nodes.keys.toList().take(2), shardMap.copies.keys.toList())
    }

    @Test
    fun testReadShards_NewCluster_NothingCreated() {
        val dataSources = listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema)
        val nodes = initNodes(dataSources)

        val shardMap = ClusterHelpers.readShards(nodes)

        assertTrue(shardMap.mergedShards.isEmpty())
        assertTrue(shardMap.copies.isEmpty())
        dataSources.forEach { assertFalse(ShardSchema.shardTableExists(it)) }
    }

    @Test
    fun testReadShards_ShardsNoNodeHas_NotFilled() {
        val dataSources = listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema)
        val nodes = initNodes(dataSources)
        val second = nodes.values.toList()[1]
        ShardSchema.createOrUpdateShardTable(second)
        fillShardTableEvenly(second, nodes.keys.toList(), shardsToFill = 0..999)

        assertEquals(1000, ClusterHelpers.readShards(nodes).mergedShards.size)
        assertEquals(1000, ShardSchema.readShards(second).size)
    }

    @Test
    fun testReadShards_ReadFails() {
        val nodes = initNodes(listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema))
        val (node, nodeDataSource) = nodes.entries.first { it.value == dataSourceFirstSchema }
        ShardSchema.createOrUpdateShardTable(nodeDataSource)
        fillShardTableEvenly(nodeDataSource, nodes.keys.toList())
        nodeDataSource.useStatement { statement: Statement ->
            statement.execute(
                "alter table ${ShardSchema.SHARD_TABLE_NAME} rename column ${ShardSchema.PRODUCER_NODE_COLUMN_NAME} to broken"
            )
        }

        val exception = assertThrows<ClusterOperationException.ExecutionException> {
            ClusterHelpers.readShards(nodes)
        }
        // A failed read must not look like a missing table, that one gets a new map
        assertTrue("${ShardSchema.SHARD_TABLE_NAME} on node ${node.id.id}" in exception.message, exception.message)
    }

    @Test
    fun testSplitNodes_Success() {
        val nodes = initNodes(listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema))
        // Choose any node as a target node
        val targetNode = nodes.keys.random()
        val dataSourcesWithoutTargetNode = nodes
            .filter { (node, _) -> node != targetNode }
            .mapKeys { (node, _) -> node.id }

        val splitResult = ClusterHelpers.splitNodes(nodes, targetNode.id)
        assertEquals(dataSourcesWithoutTargetNode, splitResult.sourceNodes)
        assertEquals(nodes[targetNode], splitResult.targetNode)
    }

    @Test
    fun testSplitNodes_Failure() {
        val nodes = initNodes(listOf(dataSource, dataSourceFirstSchema, dataSourceSecondSchema))

        assertThrows<IllegalStateException> {
            ClusterHelpers.splitNodes(nodes, NodeId("bugaga-non-existing-target-id-${System.nanoTime()}"))
        }
    }

    @Test
    fun testCalculateShardsDiff_SameShards() {
        val shards = mapOf(
            ShardId.of(1) to Shard(ShardId.of(1), NodeId("node1"), NodeId("node1"), null, Instant.EPOCH),
            ShardId.of(2) to Shard(ShardId.of(2), NodeId("node2"), NodeId("node2"), null, Instant.EPOCH),
            ShardId.of(3) to Shard(ShardId.of(3), NodeId("node3"), NodeId("node3"), null, Instant.EPOCH),
        )

        val updatedShards = buildMap { putAll(shards) } // to create the copy of the map

        val diff = ClusterHelpers.calculateShardsDiff(shards, updatedShards)
        assertTrue(diff.isEmpty(), "Diff is not empty: $diff")
    }

    @Test
    fun testCalculateShardsDiff_OnlyRevisionChanged() {
        val shards = mapOf(
            ShardId.of(1) to Shard(ShardId.of(1), NodeId("node1"), NodeId("node1"), null, Instant.EPOCH),
            ShardId.of(2) to Shard(ShardId.of(2), NodeId("node2"), NodeId("node2"), null, Instant.EPOCH),
        )

        // The same owners with a newer revision
        val updatedShards = shards.mapValues { (_, shard) ->
            Shard(shard.shard, shard.producerNode, shard.consumerNode, shard.nextConsumerNode, Instant.now())
        }

        val diff = ClusterHelpers.calculateShardsDiff(shards, updatedShards)
        assertTrue(diff.isEmpty(), "Diff is not empty: $diff")
    }

    @Test
    fun testCalculateShardsDiff_DifferentShards() {
        val shards = mapOf(
            ShardId.of(1) to Shard(ShardId.of(1), NodeId("node1"), NodeId("node1"), null, Instant.EPOCH),
            ShardId.of(2) to Shard(ShardId.of(2), NodeId("node2"), NodeId("node2"), null, Instant.EPOCH),
            ShardId.of(3) to Shard(ShardId.of(3), NodeId("node3"), NodeId("node3"), null, Instant.EPOCH),
            ShardId.of(4) to Shard(ShardId.of(4), NodeId("node4"), NodeId("node4"), null, Instant.EPOCH),
            ShardId.of(5) to Shard(ShardId.of(5), NodeId("node5"), NodeId("node5"), null, Instant.EPOCH),
        )

        val randomShardToChange = shards.keys.random()
        val updatedShards = shards.mapValues { (shardNumber, shard) ->
            if (shardNumber == randomShardToChange) {
                Shard(
                    shard = shard.shard,
                    producerNode = NodeId("another_node_${shardNumber.id}"),
                    consumerNode = null,
                    nextConsumerNode = NodeId("another_node_${shardNumber.id}"),
                    revision = shard.revision
                )
            } else {
                shard
            }
        }
        val originalShard = shards[randomShardToChange]
        val updatedShard = updatedShards[randomShardToChange]


        val diff = ClusterHelpers.calculateShardsDiff(shards, updatedShards)
        assertEquals(1, diff.size)
        assertEquals(originalShard?.toOwnership(), diff.first().originalShard)
        assertEquals(updatedShard?.toOwnership(), diff.first().updatedShard)
    }

}
