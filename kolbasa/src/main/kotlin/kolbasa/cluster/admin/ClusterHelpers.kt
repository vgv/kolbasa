package kolbasa.cluster.admin

import kolbasa.cluster.Shard
import kolbasa.cluster.schema.ShardCopies
import kolbasa.cluster.schema.ShardMap
import kolbasa.producer.ShardId
import kolbasa.schema.Const
import kolbasa.schema.IdRange
import kolbasa.schema.IdSchema
import kolbasa.schema.Node
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaExtractor
import kolbasa.utils.JdbcHelpers.readBoolean
import kolbasa.utils.JdbcHelpers.readString
import java.util.*
import javax.sql.DataSource

internal data class SourceAndTargetNodes(
    val sourceNodes: Map<NodeId, DataSource>,
    val targetNode: DataSource
)

/**
 * What `q__node` holds on every node, by the id the node is listed as
 */
internal class NodeTables(
    /**
     * The nodes whose `q__node` has its row, with what the row says
     */
    val found: Map<NodeId, Node>,

    /**
     * The nodes whose `q__node` has no active row. Such a node is broken, it is not a new one
     */
    val withEmptyTable: List<NodeId>,

    /**
     * The nodes without `q__node`. They are new and have no id yet
     */
    val withoutTable: List<NodeId>
)

internal object ClusterHelpers {

    /**
     * Reads every node of [dataSources] the way a [Cluster][kolbasa.cluster.Cluster] does. Changes nothing
     *
     * Unlike [readNodes], it doesn't know which id a node should have, so an error names a node by its place in the
     * list.
     *
     * @throws IllegalStateException if a node has no id: no `q__node` table, or a table without its row. Or if two
     * nodes have the same id
     */
    fun readClusterNodes(dataSources: List<DataSource>): SortedMap<Node, DataSource> {
        val result = sortedMapOf<Node, DataSource>()
        val namesById = sortedMapOf<NodeId, MutableList<String>>()
        val withoutId = mutableListOf<String>()
        var withoutTable = 0

        for ((index, dataSource) in dataSources.withIndex()) {
            val name = nodeName(index, dataSources)

            if (!IdSchema.nodeTableExists(dataSource)) {
                withoutId += "$name: there is no ${IdSchema.NODE_TABLE_NAME} table"
                withoutTable++
                continue
            }

            val node = IdSchema.findNodeInfo(dataSource)
            if (node == null) {
                withoutId += "$name: ${IdSchema.NODE_TABLE_NAME} has no active row. Check the cluster"
                continue
            }

            // Two nodes with the same id are one key here, so the check below must come before the return
            result[node] = dataSource
            namesById.getOrPut(node.id) { mutableListOf() } += name
        }

        if (withoutId.isNotEmpty()) {
            val message = StringBuilder("Nodes without an id:")
            for (line in withoutId) {
                message.append("\n  ").append(line)
            }
            if (withoutTable > 0) {
                message.append("\n").append(INITIALIZE_CLUSTER_HINT)
            }
            throw IllegalStateException(message.toString())
        }

        throwIfSameIds(namesById)

        return result
    }

    /**
     * Throws if two nodes have the same id. [namesById] has the names of the nodes that have each id, see [nodeName]
     */
    fun throwIfSameIds(namesById: Map<NodeId, List<String>>) {
        val sameIds = namesById.filterValues { names -> names.size > 1 }
        if (sameIds.isNotEmpty()) {
            val message = StringBuilder("Nodes have the same id:")
            for ((nodeId, names) in sameIds) {
                message.append("\n  ").append(nodeId.id).append(": ").append(names.joinToString(separator = ", "))
            }
            message.append("\nTwo data sources point at one database, or a database was copied. Check the cluster")
            throw IllegalStateException(message.toString())
        }
    }

    /**
     * The name of a node that has no id yet, or whose id is not known: its place in [dataSources], and the data source
     */
    fun nodeName(index: Int, dataSources: List<DataSource>): String {
        return "node ${index + 1} of ${dataSources.size} (${dataSources[index]})"
    }

    /**
     * Reads every node of [nodes] and checks that it is the node it is listed as. Changes nothing
     *
     * @throws ClusterOperationException.NodeIdMismatchException if a node has another id, or a `q__node` table
     * without its row
     * @throws ClusterOperationException.NodesNotInitializedException if a node has no `q__node` table
     */
    fun readNodes(nodes: Map<NodeId, DataSource>): SortedMap<Node, DataSource> {
        val tables = readNodeTables(nodes)

        // A wrong id means a wrong node list, and an empty q__node a broken node. Either way it doesn't matter
        // which nodes have no id yet
        throwIfIdsMismatched(tables)
        if (tables.withoutTable.isNotEmpty()) {
            throw ClusterOperationException.NodesNotInitializedException(tables.withoutTable)
        }

        val result = sortedMapOf<Node, DataSource>()
        for ((nodeId, node) in tables.found) {
            result[node] = nodes.getValue(nodeId)
        }
        return result
    }

    /**
     * Reads `q__node` on every node of [nodes]. Changes nothing and checks nothing, see [throwIfIdsMismatched]
     */
    fun readNodeTables(nodes: Map<NodeId, DataSource>): NodeTables {
        val found = mutableMapOf<NodeId, Node>()
        val withEmptyTable = mutableListOf<NodeId>()
        val withoutTable = mutableListOf<NodeId>()

        for ((nodeId, dataSource) in nodes) {
            if (!IdSchema.nodeTableExists(dataSource)) {
                withoutTable += nodeId
                continue
            }

            val node = IdSchema.findNodeInfo(dataSource)
            if (node != null) {
                found[nodeId] = node
            } else {
                withEmptyTable += nodeId
            }
        }

        return NodeTables(found, withEmptyTable, withoutTable)
    }

    /**
     * Throws if a node has another id than the one it is listed as, or `q__node` without its row. The nodes without
     * `q__node` are not checked: they have no id yet
     */
    fun throwIfIdsMismatched(tables: NodeTables) {
        val mismatches = tables.found
            .mapNotNull { (expected, node) ->
                if (node.id != expected)
                    expected to node.id
                else
                    null
            }
            .toMap()

        if (mismatches.isNotEmpty() || tables.withEmptyTable.isNotEmpty()) {
            throw ClusterOperationException.NodeIdMismatchException(mismatches, tables.withEmptyTable)
        }
    }

    /**
     * Reads the shard map from every node and changes nothing, see [ShardCopies.read]
     */
    fun readShards(nodes: SortedMap<Node, DataSource>): ShardMap {
        return reportFailure {
            ShardCopies.read(nodes)
        }
    }

    /**
     * The rows of the shard tables with a shard number that doesn't exist, see [ShardCopies.readInvalidShards]
     */
    fun readInvalidShards(nodes: SortedMap<Node, DataSource>, shardMap: ShardMap): Map<Node, List<Int>> {
        return reportFailure {
            ShardCopies.readInvalidShards(nodes, shardMap)
        }
    }

    /**
     * Creates the shard table on every node that has none, see [ShardCopies.createTables]
     */
    fun createShardTables(nodes: SortedMap<Node, DataSource>) {
        reportFailure {
            ShardCopies.createTables(nodes)
        }
    }

    /**
     * Brings the copies on every node up to date, see [ShardCopies.repair]
     */
    fun repairShards(nodes: SortedMap<Node, DataSource>, shardMap: ShardMap) {
        reportFailure {
            ShardCopies.repair(nodes, shardMap)
        }
    }

    /**
     * Reads the shard map from every node, and changes nothing. Throws if there is no map, or it is not complete: every
     * node must have a shard table, and every shard must have a row. Copies may differ: the newest rows are the right ones
     */
    fun readCompleteShards(nodes: SortedMap<Node, DataSource>): Map<ShardId, Shard> {
        val shardMap = readShards(nodes)
        // No row anywhere is a cluster nobody has set up, not a map with gaps
        if (shardMap.mergedShards.isEmpty()) {
            throw ClusterOperationException.ShardsNotInitializedException()
        }

        val nodesWithoutTable = nodes.keys.filter { it !in shardMap.copies }.map { it.id }.toSet()
        val shardsWithoutRow = shardMap.shardsWithoutRow().toSet()
        if (nodesWithoutTable.isNotEmpty() || shardsWithoutRow.isNotEmpty()) {
            throw ClusterOperationException.IncompleteShardMapException(nodesWithoutTable, shardsWithoutRow)
        }

        return shardMap.mergedShards
    }

    /**
     * Writes [newRows] to every node, see [ShardCopies.write].
     *
     * A node that can't take the rows doesn't stop the others, and the change is in effect once one node has it. Then
     * this method throws, with the name of the failed node
     */
    fun writeShards(nodes: SortedMap<Node, DataSource>, newRows: List<Shard>) {
        reportPartialFailure(nodes) {
            ShardCopies.write(nodes, newRows)
        }
    }

    /**
     * Gives the shards of [owners] their nodes on every node, see [ShardCopies.fill]. Every node must have a shard table.
     *
     * Fails the same way as [writeShards]
     */
    fun fillShards(nodes: SortedMap<Node, DataSource>, owners: Map<ShardId, NodeId>) {
        reportPartialFailure(nodes) {
            ShardCopies.fill(nodes, owners)
        }
    }

    /**
     * Whether a queue table of this node has a row: a main queue, a dead letter queue or an archive
     */
    fun hasMessages(dataSource: DataSource): Boolean {
        return anyRow(dataSource, queueTables(dataSource), condition = null)
    }

    /**
     * The queue tables of this node: main queues, dead letter queues and archives
     */
    fun queueTables(dataSource: DataSource): List<String> {
        return SchemaExtractor.extractRawSchema(dataSource).values.filter { it.isQueueTable() }.map { it.name }
    }

    /**
     * Whether a queue table of any node holds a row with an id from [bucket]: one look into the primary key of every
     * table, [TABLES_PER_STATEMENT] tables in one statement. [queueTables] are the tables of every node of [nodes]
     */
    fun hasIdsOf(bucket: Int, nodes: Map<NodeId, DataSource>, queueTables: Map<NodeId, List<String>>): Boolean {
        val range = IdRange.generateRange(bucket)
        val condition = "${Const.ID_COLUMN_NAME} between ${range.min} and ${range.max}"

        for ((nodeId, dataSource) in nodes) {
            if (anyRow(dataSource, queueTables.getValue(nodeId), condition)) {
                return true
            }
        }
        return false
    }

    // Whether a table of [tables] has a row, or a row that matches [condition]. TABLES_PER_STATEMENT tables go in one
    // statement, so a node with a thousand queues takes two round trips and not a thousand
    private fun anyRow(dataSource: DataSource, tables: List<String>, condition: String?): Boolean {
        val where = if (condition == null) "" else " where $condition"

        for (chunk in tables.chunked(TABLES_PER_STATEMENT)) {
            val lookups = chunk.map { table -> "exists(select 1 from $table$where)" }
            if (dataSource.readBoolean("select " + lookups.joinToString(" or "))) {
                return true
            }
        }

        return false
    }

    // A write to every node: one that fails doesn't stop the others, and the change is in effect once one node has it
    private fun reportPartialFailure(nodes: SortedMap<Node, DataSource>, block: () -> Unit) {
        try {
            block()
        } catch (e: Exception) {
            val failedNodes = 1 + e.suppressed.size
            val outcome = if (failedNodes < nodes.size) {
                "The other nodes have the change, so it is in effect. Once the failed nodes are back, sync the shards, " +
                    "or wait for an application to do it"
            } else {
                "No node has the change, so nothing has changed"
            }
            throw ClusterOperationException.ExecutionException(describeFailure(e) + outcome)
        }
    }

    private fun <T> reportFailure(block: () -> T): T {
        try {
            return block()
        } catch (e: Exception) {
            throw ClusterOperationException.ExecutionException(describeFailure(e))
        }
    }

    // Every failed node: the first one, and the suppressed ones
    private fun describeFailure(e: Exception): String {
        return buildString {
            (listOf<Throwable>(e) + e.suppressed).forEach { failure ->
                appendLine(failure.message ?: failure.toString())
                failure.causeMessages().forEach { cause ->
                    appendLine("  Caused by: $cause")
                }
            }
        }
    }

    fun splitNodes(nodes: SortedMap<Node, DataSource>, targetNodeId: NodeId): SourceAndTargetNodes {
        val sourceNodes = linkedMapOf<NodeId, DataSource>()
        var targetNode: DataSource? = null
        for ((node, dataSource) in nodes) {
            if (node.id == targetNodeId) {
                targetNode = dataSource
            } else {
                sourceNodes[node.id] = dataSource
            }
        }

        check(sourceNodes.size == nodes.size - 1 && targetNode != null) {
            "Invalid state"
        }

        return SourceAndTargetNodes(sourceNodes, targetNode)
    }

    fun calculateShardsDiff(initialShards: Map<ShardId, Shard>, updatedShards: Map<ShardId, Shard>): List<ShardDiff> {
        val difference = mutableListOf<ShardDiff>()

        initialShards.forEach { (shardId, initialShard) ->
            val updatedShard = updatedShards[shardId] ?: throw IllegalStateException("Can't find updated shard ${shardId.id}")

            // A row whose revision alone has changed is not a difference
            if (!initialShard.equalsIgnoreRevision(updatedShard)) {
                difference += ShardDiff(initialShard.toOwnership(), updatedShard.toOwnership())
            }
        }

        return difference
    }

    /**
     * Checks that every node of [nodes] can be reached: one `select 1` on each, one node after another. Changes nothing
     *
     * @throws ClusterOperationException.NodesUnreachableException naming every node that can't be reached, with what
     * the connection said
     */
    fun checkReachable(nodes: Map<NodeId, DataSource>) {
        val errors = connectionErrors(nodes)
        if (errors.isEmpty()) {
            return
        }

        val unreachable = errors.keys.sorted()
        val errorsByName = linkedMapOf<String, Exception>()
        for (nodeId in unreachable) {
            errorsByName[nodeId.id] = errors.getValue(nodeId)
        }

        throw ClusterOperationException.NodesUnreachableException(unreachable, unreachableMessage(errorsByName, nodes.size))
    }

    /**
     * Checks that every node of [dataSources] can be reached, the same way as for nodes with ids. Changes nothing
     *
     * @throws ClusterOperationException.NodesUnreachableException naming every node that can't be reached by its place
     * in the list, see [nodeName]. Its `nodes` is empty: the ids are not known
     */
    fun checkReachable(dataSources: List<DataSource>) {
        val nodes = linkedMapOf<String, DataSource>()
        for ((index, dataSource) in dataSources.withIndex()) {
            nodes[nodeName(index, dataSources)] = dataSource
        }

        val errors = connectionErrors(nodes)
        if (errors.isEmpty()) {
            return
        }

        throw ClusterOperationException.NodesUnreachableException(emptyList(), unreachableMessage(errors, nodes.size))
    }

    // The nodes that can't be reached, with what the connection said
    private fun <K> connectionErrors(nodes: Map<K, DataSource>): Map<K, Exception> {
        val errors = mutableMapOf<K, Exception>()
        for ((key, dataSource) in nodes) {
            try {
                // Any fast query will do: the point is to open a connection
                dataSource.readString("select 1")
            } catch (e: Exception) {
                errors[key] = e
            }
        }
        return errors
    }

    private fun unreachableMessage(errorsByName: Map<String, Exception>, nodeCount: Int): String {
        val message = buildString {
            appendLine("Can't connect to ${errorsByName.size} of $nodeCount cluster nodes:")
            for ((name, error) in errorsByName) {
                appendLine("  $name: ${error.message ?: error}")
                // A pool reports a timeout of its own and keeps the real reason as the cause, so without this an
                // operator reads "request timed out" instead of "connection refused"
                error.causeMessages().forEach { cause ->
                    appendLine("    Caused by: $cause")
                }
            }
        }
        return message.trimEnd()
    }

    /**
     * Every distinct message down the cause chain, nearest first
     */
    private fun Throwable.causeMessages(): List<String> {
        val messages = linkedSetOf<String>()

        var current = cause
        while (current != null && messages.size < MAX_REPORTED_CAUSES) {
            current.message?.let(messages::add)
            current = current.cause
        }

        return messages.toList() - listOfNotNull(message)
    }

    /**
     * What to do with a cluster that is not set up yet, for the errors of [Cluster][kolbasa.cluster.Cluster]
     */
    const val INITIALIZE_CLUSTER_HINT = "Initialize the cluster first, with ClusterAdmin.initCluster(): see " +
        "\"Enabling cluster mode in code\" in " +
        "https://github.com/vgv/kolbasa/blob/main/docs/Cluster%20architecture.md#enabling-cluster-mode-in-code"

    /**
     * A cause chain is usually two or three deep; a longer one is noise in an error message
     */
    private const val MAX_REPORTED_CAUSES = 3

    /**
     * How many tables one statement of [anyRow] and of the misplaced messages check looks into
     */
    const val TABLES_PER_STATEMENT = 500
}
