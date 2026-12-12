package kolbasa.cluster.admin

import kolbasa.schema.NodeId

/**
 * A node that [ClusterAdmin.initNodes] would give an id
 *
 * @property id the id it gets: the one it is listed under
 * @property bucket the bucket it gets. The bucket is the top bits of every message id the node creates, so no two nodes
 * share one, and a new node doesn't get a bucket that messages of the cluster have ids from
 * @property hasMessages whether a queue table of this node has a row, a dead letter queue or an archive among them. Such
 * a node was used without a cluster
 */
data class NewNode(
    val id: NodeId,
    val bucket: Int,
    val hasMessages: Boolean,
)

/**
 * What [ClusterAdmin.initNodes] would do: which nodes get an id, and with which bucket
 *
 * @property newNodes the nodes that have no id yet, in the order of their ids
 * @property initializedNodes the nodes that have their ids already. They stay as they are
 * @property nonEmptyNodes the new nodes whose queues are not empty: a queue, a dead letter queue or an archive holds a
 * message. Once such a node is set up, some or all of its messages will never be read. Consumers read a shard only on
 * the node that owns it. A new cluster spreads the shards over all its nodes, and in a working cluster the shards
 * belong to the other nodes already. With one node only, the list is empty: alone, the node gets every shard
 */
data class InitNodesPlan(
    val newNodes: List<NewNode>,
    val initializedNodes: List<NodeId>,
    val nonEmptyNodes: List<NodeId>,
) {

    /**
     * True when [ClusterAdmin.initNodes] would change something: some node has no id yet, and gets one
     */
    val hasChanges: Boolean = newNodes.isNotEmpty()
}
