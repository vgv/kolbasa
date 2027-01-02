package kolbasa.cluster.admin

import kolbasa.producer.Id
import kolbasa.producer.ShardId
import kolbasa.schema.IdSchema
import kolbasa.schema.NodeId
import java.time.Duration

/**
 * Everything butcher refuses to do, as an exception with a message
 *
 * [message] is always present and is the text a human should see – the subclasses that carry structured
 * fields build it from them, so a caller that only logs the exception loses nothing.
 */
sealed class ClusterOperationException(override val message: String) : RuntimeException(message) {

    class ExecutionException(message: String) : ClusterOperationException(message)

    class MoveToTheSameShardException(
        val shard: ShardId,
        val targetNode: NodeId
    ) : ClusterOperationException(
        "Shard ${shard.id} is already both produced and consumed by node ${targetNode.id}, " +
            "there is nothing to move"
    )

    class MoveToNonExistingNodeException(
        val knownNodes: List<NodeId>,
        val targetNode: NodeId
    ) : ClusterOperationException(
        "Target node ${targetNode.id} is not a member of this cluster. Known nodes: " +
            knownNodes.joinToString(separator = ", ") { it.id }
    )

    class MigrationAlreadyInFlightException(
        val migratingShardsByTarget: Map<NodeId, List<ShardId>>
    ) : ClusterOperationException(
        "${migratingShardsByTarget.values.sumOf { it.size }} shard(s) are already migrating, to " +
            migratingShardsByTarget.keys.sortedBy { it.id }.joinToString(separator = ", ") { it.id } +
            ". A rebalance moves and finalizes every migrating shard, not only the ones it starts itself, " +
            "so it will not run on top of a migration that is already in flight: finish that one first – " +
            "move the data, then finalize – and run the rebalance again"
    )

    class IncompleteShardMapException(
        val nodesWithoutTable: Set<NodeId>,
        val shardsWithoutRow: Set<ShardId>
    ) : ClusterOperationException(
        "The shard map is not complete. " +
            (if (nodesWithoutTable.isEmpty()) {
                ""
            } else {
                "Node(s) without a shard table: ${nodesWithoutTable.sorted().joinToString(separator = ", ") { it.id }}. "
            }) +
            (if (shardsWithoutRow.isEmpty()) "" else "Shards without a row on any node: ${shardsWithoutRow.size}. ") +
            // Initializing the shards gives every node a table as well. An application creates the missing tables, but
            // gives no shard a node
            (if (shardsWithoutRow.isEmpty()) {
                "Sync the shards first, or start an application: it does the same"
            } else {
                "Initialize the shards first"
            })
    )

    class DrainUnknownNodeException(
        val knownNodes: List<NodeId>,
        val nodes: List<NodeId>
    ) : ClusterOperationException(
        "Node(s) ${nodes.joinToString(separator = ", ") { it.id }} cannot be drained, they are not members " +
            "of this cluster. Known nodes: " + knownNodes.joinToString(separator = ", ") { it.id }
    )

    class DrainLastNodeException(
        val nodes: List<NodeId>
    ) : ClusterOperationException(
        "Draining ${nodes.joinToString(separator = ", ") { it.id }} would leave this cluster without a node " +
            "to hold the shards. Add a node to move them to, or drop the queues instead"
    )

    class InconsistentSchemaException(
        val tableName: String
    ) : ClusterOperationException(
        "Table '$tableName' has different schemas on different nodes of the cluster. Moving data between " +
            "nodes requires identical schemas, so fix the divergence first – the schema consistency check reports it " +
                "in detail"
    )

    class NodeIdMismatchException(
        val mismatches: Map<NodeId, NodeId>,
        val nodesWithEmptyTable: List<NodeId>
    ) : ClusterOperationException(
        "Node ids don't match:\n" +
            (mismatches.toSortedMap().map { (expected, actual) -> "  ${expected.id}: this node's id is ${actual.id}" } +
                nodesWithEmptyTable.sorted().map { expected ->
                    "  ${expected.id}: ${IdSchema.NODE_TABLE_NAME} has no active row. If the node holds no data yet, " +
                        "drop ${IdSchema.NODE_TABLE_NAME} and run again. Otherwise, restore the row by hand"
                }).joinToString(separator = "\n")
    )

    /**
     * Some nodes can't be reached. [message] names every one, with what the connection said
     *
     * @property nodes the ids of those nodes. Empty when the nodes come without ids, see
     * [ClusterAdmin.initCluster][ClusterAdmin.Companion.initCluster]: then [message] names them by their place in the list
     */
    class NodesUnreachableException(
        val nodes: List<NodeId>,
        message: String
    ) : ClusterOperationException(message)

    class NoFreeBucketException : ClusterOperationException(
        "There is no bucket left for a new node: every one is used by a node, or by messages with ids from it"
    )

    class NodesNotInitializedException(
        val nodes: List<NodeId>
    ) : ClusterOperationException(
        "Node(s) ${nodes.sorted().joinToString(separator = ", ") { it.id }} have no id yet: there is no " +
            "${IdSchema.NODE_TABLE_NAME} table on them. Initialize the cluster first"
    )

    class ShardsNotInitializedException : ClusterOperationException(
        "There is no shard map on any node. Initialize the cluster first"
    )

    /**
     * Some rows of the migrating shards stayed locked by another transaction, so the move could not take them
     *
     * Nothing is lost: the rows are still on their source nodes and the shards are still migrating. Move the data
     * again once the lock is gone, then finalize.
     *
     * @property lockedRows the tables that still have such rows, by the source node that holds them
     * @property waited how long the move waited for them
     */
    class LockedRowsException(
        val lockedRows: Map<NodeId, List<String>>,
        val waited: Duration
    ) : ClusterOperationException(lockedRowsMessage(lockedRows, waited))

    /**
     * Some rows found no free id on the target node: messages that are already there have the next ids of the table
     *
     * Nothing is lost: the rows are still on the source node and the shards are still migrating.
     *
     * @property tableName the table of the rows
     * @property sourceNode the node that holds the rows
     * @property targetNode the node that has no free id for them
     * @property ids the ids of the rows on [sourceNode]
     */
    class NoFreeIdException(
        val tableName: String,
        val sourceNode: NodeId,
        val targetNode: NodeId,
        val ids: List<Id>
    ) : ClusterOperationException(
        "${ids.size} row(s) of $tableName on ${sourceNode.id} found no free id on ${targetNode.id}: messages that " +
            "are already there have the next ids of the table. The shards are still migrating and nothing is lost"
    )

    class ShardsAlreadyInitializedException(
        val shards: List<ShardId>
    ) : ClusterOperationException(
        "Shard(s) ${shards.sorted().joinToString(separator = ", ") { it.id.toString() }} have a node already. " +
            "Initializing gives a node only to a shard that has none: to change the node of a shard, migrate it"
    )
}

private fun lockedRowsMessage(lockedRows: Map<NodeId, List<String>>, waited: Duration): String {
    val places = mutableListOf<String>()
    for ((node, tableNames) in lockedRows) {
        val tables = tableNames.joinToString(separator = ", ")
        places += "$tables on ${node.id}"
    }

    return "Rows of the migrating shards stayed locked for ${waited.toSeconds()} s and were not moved: " +
        places.joinToString(separator = "; ") + ". Another data move may be running, or an open transaction holds " +
        "them. The shards are still migrating and nothing is lost: move the data again, then finalize"
}
