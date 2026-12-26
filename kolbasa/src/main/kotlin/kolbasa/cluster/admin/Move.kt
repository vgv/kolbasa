package kolbasa.cluster.admin

import kolbasa.cluster.Shards
import kolbasa.producer.ShardId
import kolbasa.schema.Node
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaExtractor
import kolbasa.schema.Table
import kolbasa.utils.JdbcHelpers.readBoolean
import kolbasa.utils.JdbcHelpers.readLong
import java.time.Duration
import java.util.*
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

/**
 * Transfer data from source nodes to target nodes for all shards in migration state.
 * Can be re-run safely if interrupted — INSERT uses ON CONFLICT DO NOTHING,
 * so duplicate rows are silently skipped on retry.
 *
 * A batch skips the rows another transaction holds. So once every table is done, the tables that still have rows of
 * the migrating shards on a source are moved again, until none has. If rounds move nothing for [lockedRowsTimeout]
 * while such rows are still there, the move stops with [ClusterOperationException.LockedRowsException].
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
    val schemas = findAndCompareAllSchemas(
        dataSources.values.toList(),
        includeTables = includeTables,
        excludeTables = excludeTables
    )

    // targetnode => shards (which should be migrated to this node)
    val targetsToShards = findTargetNodeAndShards(nodes)

    // Rows copied by this call, across every table and node. Lives here and not in MoveOneTable because
    // that one is rebuilt for every table, source and round, while progress is about the whole run
    val totalRowsMoved = AtomicLong(0)

    // start move
    targetsToShards.forEach { (targetNode, shards) ->
        val (sources, target) = ClusterHelpers.splitNodes(nodes, targetNode)

        var tables = schemas.values.toList()
        var lastProgress = System.nanoTime()
        while (tables.isNotEmpty()) {
            var roundRowsHandled = 0L
            for (table in tables) {
                do {
                    val rowsHandled = sources.entries.sumOf { (sourceNode, sourceDataSource) ->
                        val moveOneTable = MoveOneTable(
                            sourceNode = sourceNode,
                            sourceDataSource = sourceDataSource,
                            targetNode = targetNode,
                            targetDataSource = target,
                            moveProgressCallback = progressCallback,
                            shards = shards,
                            table = table,
                            rowsPerBatch = 1000,
                            totalRowsMoved = totalRowsMoved
                        )
                        moveOneTable.move()
                    }
                    roundRowsHandled += rowsHandled
                } while (rowsHandled > 0)
            }

            // The rows a batch skipped were locked a moment ago. By now the lock is usually gone, and the next round
            // takes them
            tables = tablesWithRows(sources.values, tables, shards)
            if (tables.isEmpty()) {
                break
            }

            if (roundRowsHandled > 0) {
                lastProgress = System.nanoTime()
            } else {
                val waited = Duration.ofNanos(System.nanoTime() - lastProgress)
                if (waited >= lockedRowsTimeout) {
                    val lockedRows = countRows(sources, tables, shards)
                    throw ClusterOperationException.LockedRowsException(lockedRows, waited)
                }
                Thread.sleep(LOCKED_ROWS_PAUSE.toMillis())
            }
        }
    }
}

/**
 * The [tables] that still have rows of [shards] on one of [sources]
 *
 * Reads without a lock, so it sees the rows another transaction holds as well.
 */
private fun tablesWithRows(sources: Collection<DataSource>, tables: List<Table>, shards: Shards): List<Table> {
    val result = mutableListOf<Table>()
    for (table in tables) {
        val query = "select exists(select 1 from ${table.name} where ${shards.asWhereClause})"
        val hasRows = sources.any { source -> source.readBoolean(query) }
        if (hasRows) {
            result += table
        }
    }

    return result
}

/**
 * How many rows of [shards] each of [tables] still has, by the source node that holds them
 */
private fun countRows(
    sources: Map<NodeId, DataSource>,
    tables: List<Table>,
    shards: Shards
): Map<String, Map<NodeId, Long>> {
    val result = sortedMapOf<String, Map<NodeId, Long>>()
    for (table in tables) {
        val query = "select count(*) from ${table.name} where ${shards.asWhereClause}"
        val rowsByNode = sortedMapOf<NodeId, Long>()
        for ((node, source) in sources) {
            val rows = source.readLong(query)
            if (rows > 0) {
                rowsByNode[node] = rows
            }
        }

        if (rowsByNode.isNotEmpty()) {
            result[table.name] = rowsByNode
        }
    }

    return result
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

// The pause between two rounds that moved nothing, so a locked row is not asked about in a tight loop
private val LOCKED_ROWS_PAUSE: Duration = Duration.ofSeconds(1)
