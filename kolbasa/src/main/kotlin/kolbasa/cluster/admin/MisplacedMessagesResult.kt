package kolbasa.cluster.admin

import kolbasa.schema.NodeId

/**
 * Messages that are not on the node of their shard
 *
 * No consumer receives such a message: a consumer reads only the shards of its node. A healthy cluster has none,
 * except while a migration is running.
 *
 * Both maps say how many messages there are: by the node they are on, then by table. A node or a table without such
 * messages is not there. Dead letter queues and archives are included. The messages of one table are counted only up to
 * [MAX_COUNT].
 *
 * @property notMovedYet messages of the shards that are migrating now. This is normal until the data is moved:
 * [ClusterAdmin.moveData] takes them to the new node
 * @property onWrongNode messages of the other shards. For example, a migration was finalized before all its data was
 * moved, or an application with an old shard map sent a message to the old node after the move
 */
data class MisplacedMessagesResult(
    val notMovedYet: Map<NodeId, Map<String, Long>>,
    val onWrongNode: Map<NodeId, Map<String, Long>>
) {

    /**
     * True when every message is on the node of its shard
     */
    val isClean: Boolean = notMovedYet.isEmpty() && onWrongNode.isEmpty()

    companion object {
        /**
         * Counting the messages of one table stops at this number, so that a big queue doesn't make the check slow.
         * A table with this number has this many messages or more
         */
        const val MAX_COUNT: Long = 1000
    }
}
