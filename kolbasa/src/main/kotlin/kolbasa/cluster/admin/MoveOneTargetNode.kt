package kolbasa.cluster.admin

import kolbasa.cluster.Shards
import kolbasa.schema.NodeId
import kolbasa.schema.Table
import kolbasa.utils.JdbcHelpers.readBoolean
import java.time.Duration
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

/**
 * Moves the rows of [shards] from all [sources] to [targetNode]
 *
 * A batch skips the rows another transaction holds. So once every table is done, the tables that still have rows of
 * [shards] on a source are moved again, until none has. If rounds move nothing for [lockedRowsTimeout] while such rows
 * are still there, the move stops with [ClusterOperationException.LockedRowsException].
 */
internal class MoveOneTargetNode(
    private val sources: Map<NodeId, DataSource>,
    private val targetNode: NodeId,
    private val targetDataSource: DataSource,
    private val shards: Shards,
    private val progressCallback: ProgressCallback,
    private val totalRowsMoved: AtomicLong,
    private val lockedRowsTimeout: Duration
) {

    fun move(tables: List<Table>) {
        var tablesLeft = tables
        var lastProgress = System.nanoTime()
        while (tablesLeft.isNotEmpty()) {
            var roundRowsHandled = 0L
            for (table in tablesLeft) {
                roundRowsHandled += moveTable(table)
            }

            // The rows a batch skipped were locked a moment ago. By now the lock is usually gone, and the next round
            // takes them
            val rowsLeft: Map<NodeId, List<String>> = tablesWithRows(tablesLeft)
            if (rowsLeft.isEmpty()) {
                break
            }
            val tableNamesLeft = rowsLeft.values.flatten().toSet()
            tablesLeft = tablesLeft.filter { table -> table.name in tableNamesLeft }

            if (roundRowsHandled > 0) {
                lastProgress = System.nanoTime()
            } else {
                val waited = Duration.ofNanos(System.nanoTime() - lastProgress)
                if (waited >= lockedRowsTimeout) {
                    throw ClusterOperationException.LockedRowsException(rowsLeft, waited)
                }
                Thread.sleep(LOCKED_ROWS_PAUSE.toMillis())
            }
        }
    }

    /**
     * Moves [table] from every source, again and again while a pass handles rows
     *
     * Returns the rows all the passes handled.
     */
    private fun moveTable(table: Table): Long {
        var tableRowsHandled = 0L

        do {
            var passRowsHandled = 0L
            for ((sourceNode, sourceDataSource) in sources) {
                val moveOneTable = MoveOneTable(
                    sourceNode = sourceNode,
                    sourceDataSource = sourceDataSource,
                    targetNode = targetNode,
                    targetDataSource = targetDataSource,
                    moveProgressCallback = progressCallback,
                    shards = shards,
                    table = table,
                    rowsPerBatch = ROWS_PER_BATCH,
                    totalRowsMoved = totalRowsMoved
                )
                passRowsHandled += moveOneTable.move()
            }
            tableRowsHandled += passRowsHandled
        } while (passRowsHandled > 0)

        return tableRowsHandled
    }

    /**
     * The names of the [tables] that still have rows of [shards], by the source node that has them
     *
     * A source with none of these rows is not in the result. Reads without a lock, so it sees the rows another
     * transaction holds as well.
     */
    private fun tablesWithRows(tables: List<Table>): Map<NodeId, List<String>> {
        val result = linkedMapOf<NodeId, List<String>>()
        for ((node, source) in sources) {
            val tableNames = mutableListOf<String>()
            for (table in tables) {
                val query = "select exists(select 1 from ${table.name} where ${shards.asWhereClause})"
                if (source.readBoolean(query)) {
                    tableNames += table.name
                }
            }

            if (tableNames.isNotEmpty()) {
                result[node] = tableNames
            }
        }

        return result
    }
}

// How many rows one batch takes from a source
private const val ROWS_PER_BATCH = 1000

// The pause between two rounds that moved nothing, so a locked row is not asked about in a tight loop
private val LOCKED_ROWS_PAUSE: Duration = Duration.ofSeconds(1)
