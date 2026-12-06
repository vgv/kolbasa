package kolbasa.cluster.admin

import kolbasa.producer.ShardId
import kolbasa.schema.NodeId

/**
 * What [ClusterAdmin.initShards] would do: which node every shard without a row gets
 *
 * @property owners the node of every shard that gets one, in the order of the shards: every shard that has no row on any
 * node, or only the shards asked for. Without a target, a shard goes to the node that has the fewest shards at that
 * moment, so on a new cluster the nodes take turns
 * @property nonEmptyNodes the nodes whose queues are not empty: a queue, a dead letter queue or an archive holds a
 * message. Only when the cluster gets its first shard map and has more than one node: once the map is created, some of
 * their messages will never be read. Consumers read a shard only on the node that owns it, and the map spreads the
 * shards over all the nodes. The target is never in the list: it gets the shards of its own messages
 */
data class InitShardsPlan(
    val owners: Map<ShardId, NodeId>,
    val nonEmptyNodes: List<NodeId>,
) {

    /**
     * True when [ClusterAdmin.initShards] would change something: some shard has no row on any node yet, and gets a node
     */
    val hasChanges: Boolean = owners.isNotEmpty()
}
