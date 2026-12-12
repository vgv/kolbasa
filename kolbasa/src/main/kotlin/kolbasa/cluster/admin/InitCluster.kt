package kolbasa.cluster.admin

import kolbasa.cluster.admin.check.ShardMapState
import kolbasa.schema.IdSchema
import kolbasa.schema.Node
import kolbasa.schema.NodeId
import javax.sql.DataSource

/**
 * See [ClusterAdmin.planInitCluster]
 */
internal fun planInitCluster(dataSources: Map<NodeId, DataSource>): InitClusterPlan {
    val nodesPlan = planInitNodes(dataSources)

    // The nodes as they will be once the new ones have their ids: the id each is listed under, and the bucket of the
    // plan. A wrong id has stopped the plan above, so every node is either found or new
    val tables = ClusterHelpers.readNodeTables(dataSources)
    val nodes = sortedMapOf<Node, DataSource>()
    for ((nodeId, node) in tables.found) {
        nodes[node] = dataSources.getValue(nodeId)
    }
    for (newNode in nodesPlan.newNodes) {
        nodes[Node(newNode.id, newNode.bucket)] = dataSources.getValue(newNode.id)
    }

    val shardMap = ClusterHelpers.readShards(nodes)
    val shardsPlan = planShards(nodes, shardMap, target = null, shards = null)

    // The rows of the new shards go to every copy, so only the rows there are now can differ
    val copiesToSync = if (shardMap.mergedShards.isEmpty()) {
        0
    } else {
        val shardMapState = ShardMapState(
            nodes = nodes.keys.map { it.id }.toSet(),
            mergedShards = shardMap.mergedShards,
            copies = shardMap.copies.mapKeys { (node, _) -> node.id },
            invalidShards = emptyMap()
        )
        shardMapState.compute().differentCopies
    }

    return InitClusterPlan(nodesPlan, shardsPlan, copiesToSync)
}

/**
 * See [ClusterAdmin.initCluster]
 */
internal fun initCluster(dataSources: Map<NodeId, DataSource>): InitClusterResult {
    val initializedNodes = initNodes(dataSources)
    val owners = initShards(dataSources, target = null, shards = null)
    val changedRows = syncShards(dataSources)

    return InitClusterResult(initializedNodes, owners, changedRows)
}

/**
 * The nodes of [dataSources] by their ids, see [ClusterAdmin.initCluster] with data sources. A node that has its id keeps
 * it, and a new node gets [nodeIdPrefix] and the lowest number that no id has. Reads `q__node` on every node and changes
 * nothing
 *
 * @throws IllegalStateException if a node has a `q__node` table without its row, or two nodes have the same id
 */
internal fun nodesWithIds(dataSources: List<DataSource>, nodeIdPrefix: String): Map<NodeId, DataSource> {
    val result = linkedMapOf<NodeId, DataSource>()
    val namesById = sortedMapOf<NodeId, MutableList<String>>()
    val withEmptyTable = mutableListOf<String>()
    val newNodes = mutableListOf<DataSource>()

    for ((index, dataSource) in dataSources.withIndex()) {
        if (!IdSchema.nodeTableExists(dataSource)) {
            newNodes += dataSource
            continue
        }

        val name = ClusterHelpers.nodeName(index, dataSources)
        val node = IdSchema.findNodeInfo(dataSource)
        if (node == null) {
            withEmptyTable += name
            continue
        }

        result[node.id] = dataSource
        namesById.getOrPut(node.id) { mutableListOf() } += name
    }

    if (withEmptyTable.isNotEmpty()) {
        val message = StringBuilder("Nodes with a ${IdSchema.NODE_TABLE_NAME} table without its row:")
        for (name in withEmptyTable) {
            message.append("\n  ").append(name)
        }
        message.append("\nIf a node holds no data yet, drop ${IdSchema.NODE_TABLE_NAME} there and run again. ")
        message.append("Otherwise, restore the row by hand")
        throw IllegalStateException(message.toString())
    }
    ClusterHelpers.throwIfSameIds(namesById)

    // A new id is the prefix and digits, so only such an id can be the same as a new one
    val takenNumbers = mutableSetOf<Int>()
    for (nodeId in result.keys) {
        val number = nodeNumber(nodeId, nodeIdPrefix) ?: continue
        takenNumbers += number
    }

    var number = FIRST_NODE_NUMBER
    for (dataSource in newNodes) {
        while (number in takenNumbers) {
            number++
        }

        val id = nodeIdPrefix + number.toString().padStart(NODE_NUMBER_LENGTH, '0')
        result[NodeId(id)] = dataSource
        number++
    }

    return result
}

/**
 * The number of an id that is [nodeIdPrefix] and digits: `node-0001` and `node-01` are both 1. Null for any other id
 */
private fun nodeNumber(nodeId: NodeId, nodeIdPrefix: String): Int? {
    if (!nodeId.id.startsWith(nodeIdPrefix)) {
        return null
    }

    val digits = nodeId.id.substring(nodeIdPrefix.length)
    if (digits.isEmpty() || !digits.all { it in '0'..'9' }) {
        return null
    }

    // Too many digits for an Int is a number no new id has
    return digits.toIntOrNull()
}

/**
 * How many digits the number of a new node has, with leading zeros: `node-0001`
 */
internal const val NODE_NUMBER_LENGTH = 4

private const val FIRST_NODE_NUMBER = 1
