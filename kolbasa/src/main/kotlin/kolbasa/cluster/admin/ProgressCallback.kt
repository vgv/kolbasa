package kolbasa.cluster.admin

import kolbasa.producer.Id
import kolbasa.producer.ShardId
import kolbasa.schema.NodeId

/**
 * Reports what a migration is doing while it does it
 *
 * A migration of a large queue can run for a long time, so the three `tableMove` methods are called as the work
 * goes: once per table and node pair at the start and the end, and once per batch of rows in between. The
 * other two are called once, when a step has finished and the shard table has been updated.
 *
 * A rebalance or a node drain runs those steps over and over, a batch of shards at a time. Each round
 * starts with [rebalanceRoundStarted], the whole run ends with [rebalanceFinished], and in between every
 * round reports its three steps as usual.
 *
 * Every method does nothing by default, so an implementation only overrides what it wants to hear about, and
 * code that wants to hear nothing passes [Ignore].
 *
 * Calls arrive on the thread that is doing the migration, and a move of several tables reports them one
 * after another, so an implementation should be quick and must not throw.
 */
interface ProgressCallback {

    /**
     * A rebalance is about to run its [round]-th prepare, move and finalize
     *
     * @param round which round this is, counting from one
     * @param moves the shards this round hands over, by the node taking them over
     * @param shardsLeftToMove how many shards are still to move, this round's included
     */
    fun rebalanceRoundStarted(round: Int, moves: Map<NodeId, List<ShardId>>, shardsLeftToMove: Int) {}

    /**
     * The shard table now marks [shards] as migrating to [targetNode]; no data has moved yet
     */
    fun prepareFinished(shards: List<ShardId>, targetNode: NodeId, shardsDiff: List<ShardDiff>) {}

    /**
     * Copying of one table from one node to another is about to start
     */
    fun tableMoveStarted(tableName: String, from: NodeId, to: NodeId) {}

    /**
     * One batch of rows has been handled, on both nodes
     *
     * Called for every batch that took rows from [from]. A batch that finds nothing left ends the table instead of
     * reporting itself.
     */
    fun tableMoveProgress(tableName: String, from: NodeId, to: NodeId, batch: MoveBatchResult) {}

    /**
     * Copying of one table from one node to another has finished, having moved [tableRowsMoved] rows in total
     */
    fun tableMoveFinished(tableName: String, from: NodeId, to: NodeId, tableRowsMoved: Long) {}


    /**
     * The migrating shards now belong to their new node, and the migration is over
     */
    fun finalizeFinished(shardsDiff: List<ShardDiff>) {}


    /**
     * A rebalance has nothing left to move, having moved [shardsMoved] shards over [rounds] rounds
     */
    fun rebalanceFinished(rounds: Int, shardsMoved: Int) {}

    companion object {
        /**
         * A callback that reports nothing
         */
        @JvmField
        val Ignore: ProgressCallback = object : ProgressCallback {}
    }
}

/**
 * How one shard's ownership changed during a migration step
 *
 * Only the shards that actually changed are reported, so a step that changed nothing produces an empty list.
 */
data class ShardDiff(
    val originalShard: ShardOwnership,
    val updatedShard: ShardOwnership
)

/**
 * What one batch of a table move did
 *
 * Every row the batch took from the source node is gone from there. It now lives on the target node, under its own
 * id or under a new one, or it was a duplicate and was dropped.
 */
data class MoveBatchResult(
    /**
     * How many rows of this batch now live on the target node, the ones with a new id included
     */
    val rowsMoved: Int,

    /**
     * The messages that got a new id on the target node, because a different message there already had their id.
     * The key is the old id, the value is the new one
     */
    val newIds: Map<Id, Id>,

    /**
     * The messages dropped as duplicates: the target node already has a live message with the same value of a unique
     * meta field. That message stays, and the dropped one is gone from the source node
     */
    val droppedDuplicates: List<Id>,

    /**
     * How many rows have been moved from this table so far, this batch included
     */
    val tableRowsMoved: Long,

    /**
     * How many rows have been moved from all tables so far, this batch included
     */
    val totalRowsMoved: Long
)
