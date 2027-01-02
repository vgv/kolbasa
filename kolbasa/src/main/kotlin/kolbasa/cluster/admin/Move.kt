package kolbasa.cluster.admin

import kolbasa.cluster.Shards
import kolbasa.producer.ShardId
import kolbasa.schema.Node
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaExtractor
import kolbasa.schema.Table
import java.time.Duration
import java.util.*
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

/**
 * Transfer data from source nodes to target nodes for all shards in migration state.
 * Can be re-run safely if interrupted: a row the target already has is the same row, and it is not copied twice. A row
 * that a unique meta field keeps out of the target is a duplicate: it is dropped and reported in
 * [MoveBatchResult.droppedDuplicates]. A row whose id a different message of the target already has gets a new id
 * there, reported in [MoveBatchResult.newIds]. Such a row is the one exception to the safe re-run: if the move stops
 * between the commit on the target and the commit on the source, the next run copies it again, under another new id.
 *
 * Each target node gets its rows through [MoveOneTargetNode]. It stops with
 * [ClusterOperationException.LockedRowsException] if rows of the migrating shards stay locked for [lockedRowsTimeout],
 * and with [ClusterOperationException.NoFreeIdException] if rows find no free id on the target node.
 */
internal fun move(
    dataSources: Map<NodeId, DataSource>,
    includeTables: Set<String>?,
    excludeTables: Set<String>?,
    progressCallback: ProgressCallback,
    lockedRowsTimeout: Duration = LOCKED_ROWS_TIMEOUT
) {
    val nodes = ClusterHelpers.readNodes(dataSources)

    // tablename => schema
    val schemas: Map<String, Table> = findAndCompareAllSchemas(
        dataSources.values.toList(),
        includeTables = includeTables,
        excludeTables = excludeTables
    )

    // targetnode => shards (which should be migrated to this node)
    val targetsToShards: Map<NodeId, Shards> = findTargetNodeAndShards(nodes)

    // Rows copied by this call, across every table and node. Lives here because MoveOneTargetNode and MoveOneTable are
    // rebuilt for every target, table, source and round, while progress is about the whole run
    val totalRowsMoved = AtomicLong(0)

    // start move
    targetsToShards.forEach { (targetNode, shardsToMove) ->
        val (sources, target) = ClusterHelpers.splitNodes(nodes, targetNode)
        val moveOneTargetNode = MoveOneTargetNode(
            sources = sources,
            targetNode = targetNode,
            targetDataSource = target,
            shards = shardsToMove,
            progressCallback = progressCallback,
            totalRowsMoved = totalRowsMoved,
            lockedRowsTimeout = lockedRowsTimeout
        )
        moveOneTargetNode.move(schemas.values.toList())
    }
}

private fun findTargetNodeAndShards(nodes: SortedMap<Node, DataSource>): Map<NodeId, Shards> {
    val shards = ClusterHelpers.readCompleteShards(nodes)

    val targetsToShards = mutableMapOf<NodeId, MutableList<ShardId>>()
    shards.values.forEach { shard ->
        if (shard.nextConsumerNode != null) {
            targetsToShards.computeIfAbsent(shard.nextConsumerNode) { mutableListOf() }.add(shard.shard)
        }
    }

    return targetsToShards.mapValues { (_, targetShards) -> Shards(targetShards) }
}

private fun findAndCompareAllSchemas(
    dataSources: List<DataSource>,
    includeTables: Set<String>?,
    excludeTables: Set<String>?
): Map<String, Table> {
    // schemas
    val allSchemas = mutableMapOf<String, MutableList<Pair<DataSource, Table>>>()
    dataSources.forEach { dataSource ->
        SchemaExtractor.extractRawSchema(dataSource, includeTables).forEach { (tableName, table) ->
            if (excludeTables == null ||  tableName !in excludeTables) {
                if (table.isQueueTable()) {
                    allSchemas.computeIfAbsent(tableName) { mutableListOf() }.add(dataSource to table)
                }
            }
        }
    }

    // check that all schemas are the same
    allSchemas.forEach { (tableName, tables) ->
        for (i in 0..tables.size - 2) {
            val firstTable = tables[i]
            for (j in i + 1..tables.size - 1) {
                val secondTable = tables[j]
                if (!partialEq(firstTable.second, secondTable.second)) {
                    throw ClusterOperationException.InconsistentSchemaException(tableName)
                }
            }
        }
    }

    return allSchemas.mapValues { it.value.first().second }
}


private fun partialEq(first: Table, second: Table): Boolean {
    val name = first.name == second.name
    if (!name) {
        return false
    }

    val columns = first.columns.size == second.columns.size
    if (!columns) {
        return false
    }

    return first.indexes.size == second.indexes.size
}

// How long rounds may move nothing while rows of the migrating shards are still locked on a source
private val LOCKED_ROWS_TIMEOUT: Duration = Duration.ofMinutes(1)
