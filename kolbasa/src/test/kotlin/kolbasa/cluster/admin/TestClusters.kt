package kolbasa.cluster.admin

import kolbasa.schema.Node
import kolbasa.schema.NodeId
import java.util.*
import javax.sql.DataSource

/**
 * Gives every node of [dataSources] an id, the way init-nodes does, and reads the nodes back
 *
 * The ids go in the order of [dataSources]: node-01, node-02 and so on. So the first data source is the node with the
 * smallest id, and on new databases the buckets are 0, 1, 2 in the same order.
 */
internal fun initNodes(dataSources: List<DataSource>): SortedMap<Node, DataSource> {
    val nodes = nodesById(dataSources)
    return ClusterHelpers.readNodes(nodes)
}

/**
 * Gives every node of [dataSources] an id, see [initNodes], and returns the nodes by those ids, the way [ClusterAdmin]
 * takes them
 */
internal fun nodesById(dataSources: List<DataSource>): Map<NodeId, DataSource> {
    val nodes = testNodeIds(dataSources)
    ClusterAdmin(nodes).initNodes()
    return nodes
}

/**
 * Sets up a cluster of [dataSources] the way init-cluster does, and reads the nodes back: every node gets an id, see
 * [initNodes], and a copy of the shard map, with the shards spread evenly over the nodes
 */
internal fun initCluster(dataSources: List<DataSource>): SortedMap<Node, DataSource> {
    val nodes = testNodeIds(dataSources)
    ClusterAdmin(nodes).initCluster()
    return ClusterHelpers.readNodes(nodes)
}

/**
 * Reads the nodes of [dataSources] by the ids of [initNodes]. Writes nothing, so the nodes must have their ids
 * already
 */
internal fun readNodes(dataSources: List<DataSource>): SortedMap<Node, DataSource> {
    val nodes = testNodeIds(dataSources)
    return ClusterHelpers.readNodes(nodes)
}

// node-01, node-02 and so on, in the order of the data sources
private fun testNodeIds(dataSources: List<DataSource>): Map<NodeId, DataSource> {
    val result = linkedMapOf<NodeId, DataSource>()
    dataSources.forEachIndexed { index, dataSource ->
        val nodeId = "node-%02d".format(index + 1) // node-01, node-02...
        result[NodeId(nodeId)] = dataSource
    }
    return result
}
