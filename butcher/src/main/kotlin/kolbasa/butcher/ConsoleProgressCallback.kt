package kolbasa.butcher

import com.github.ajalt.mordant.animation.textAnimation
import com.github.ajalt.mordant.rendering.TextColors
import com.github.ajalt.mordant.terminal.Terminal
import kolbasa.cluster.admin.MoveBatchResult
import kolbasa.cluster.admin.ProgressCallback
import kolbasa.cluster.admin.ShardDiff
import kolbasa.cluster.admin.ShardOwnership
import kolbasa.producer.ShardId
import kolbasa.schema.NodeId
import java.util.*

/**
 * Progress of a migration step run by hand
 *
 * The operator chose the shards and wants to see them, so prepare and finalize print a line per shard.
 * A rebalance prints counts instead, see [RebalanceProgressCallback].
 *
 * Every message that got a new id or was dropped as a duplicate has a line of its own, however many there are: the old
 * and the new id are not saved anywhere else.
 */
internal class ConsoleProgressCallback(private val terminal: Terminal) : ProgressCallback {

    private val progressLine = if (terminal.terminalInfo.interactive) {
        terminal.textAnimation<String> { it }
    } else {
        null
    }

    // Counted for the table that is moving now
    private var tableNewIds = 0L
    private var tableDroppedDuplicates = 0L

    override fun prepareFinished(shards: List<ShardId>, targetNode: NodeId, shardsDiff: List<ShardDiff>) {
        terminal.println("Prepare")
        terminal.println("Shards: ${shards.map { it.id }}")
        terminal.println("Target node: ${targetNode.id}")
        terminal.println("Shards prepared to move (${shardsDiff.size}):")
        shardsDiff.forEach { diff ->
            terminal.println("\t${diff.originalShard.shard}: ${describe(diff.originalShard)} => ${describe(diff.updatedShard)}")
        }
    }

    override fun tableMoveStarted(tableName: String, from: NodeId, to: NodeId) {
        terminal.println("Move table '$tableName' from ${from.id} to ${to.id}")
    }

    override fun tableMoveProgress(tableName: String, from: NodeId, to: NodeId, batch: MoveBatchResult) {
        val batchRows = count(batch.rowsMoved.toLong())
        val tableRows = count(batch.tableRowsMoved)
        val totalRows = count(batch.totalRowsMoved)

        if (progressLine != null) {
            progressLine.update("$tableName: moved $tableRows rows, total: $totalRows rows")
        } else {
            terminal.println("$tableName: moved $batchRows rows, table: $tableRows rows, total: $totalRows rows")
        }

        batch.newIds.forEach { (oldId, newId) ->
            printWarning("$tableName: message $oldId from ${from.id} got a new id on ${to.id}: $newId")
        }
        batch.droppedDuplicates.forEach { id ->
            printWarning("$tableName: message $id from ${from.id} dropped as a duplicate of a message on ${to.id}")
        }
        tableNewIds += batch.newIds.size
        tableDroppedDuplicates += batch.droppedDuplicates.size
    }

    override fun tableMoveFinished(
        tableName: String,
        from: NodeId,
        to: NodeId,
        tableRowsMoved: Long
    ) {
        // The running line has said its last word for this table; the summary below is the permanent record
        progressLine?.clear()
        terminal.println(
            "Move table '$tableName' from ${from.id} to ${to.id} finished, migrated rows: ${count(tableRowsMoved)}"
        )

        if (tableNewIds > 0 || tableDroppedDuplicates > 0) {
            printWarning(
                "$tableName: ${count(tableNewIds)} message(s) got a new id, " +
                    "${count(tableDroppedDuplicates)} duplicate(s) dropped"
            )
        }
        tableNewIds = 0
        tableDroppedDuplicates = 0
    }

    override fun finalizeFinished(shardsDiff: List<ShardDiff>) {
        terminal.println("Finalize")
        terminal.println("Shards moved to stable state (${shardsDiff.size}):")
        shardsDiff.forEach { diff ->
            terminal.println("\t${diff.originalShard.shard}: ${describe(diff.originalShard)} => ${describe(diff.updatedShard)}")
        }
    }

    private fun printWarning(text: String) {
        terminal.println(TextColors.yellow(text))
    }

    private fun describe(ownership: ShardOwnership): String = when (ownership) {
        is ShardOwnership.Stable -> "stable on ${ownership.node.id}"
        is ShardOwnership.Migrating -> "migrating to ${ownership.target.id}"
    }
}

/**
 * Group digits
 */
internal fun count(value: Long): String = String.format(Locale.ROOT, "%,d", value)
