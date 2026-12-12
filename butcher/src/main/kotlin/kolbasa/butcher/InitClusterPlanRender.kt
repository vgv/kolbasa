package kolbasa.butcher

import com.github.ajalt.mordant.rendering.TextColors
import com.github.ajalt.mordant.rendering.Widget
import com.github.ajalt.mordant.table.verticalLayout
import kolbasa.cluster.admin.InitClusterPlan

/**
 * Renders an [InitClusterPlan] the way butcher shows it before the question
 *
 * Presentation only: it belongs to the CLI, and nothing except console output may depend on it.
 */
internal fun InitClusterPlan.render(): Widget = verticalLayout {
    if (!hasChanges) {
        cell(TextColors.green("The cluster is initialized already"))
        return@verticalLayout
    }

    nodes.newNodes.forEach { node ->
        cell("${node.id.id}: gets its id, with bucket ${node.bucket}")
    }

    val shardsPerNode = shards.owners.values.groupingBy { node -> node }.eachCount().toSortedMap()
    shardsPerNode.forEach { (node, shards) ->
        cell("${node.id}: gets $shards shard(s)")
    }

    if (copiesToSync > 0) {
        val copies = nodes.newNodes.size + nodes.initializedNodes.size
        cell("$copiesToSync of $copies copies of the shard map will be brought up to date")
    }

    nonEmptyNodes.forEach { node ->
        // The shard plan lists a node only while the cluster has no map. Otherwise the node is new and joins a cluster
        // that has one
        val warning = if (node in shards.nonEmptyNodes) {
            "${node.id} is not empty: its queues hold messages. The cluster has no shard map yet, and the new map will " +
                "give some of the shards to other nodes. The messages of those shards on ${node.id} will never be " +
                "read. Initialize the cluster with this node alone first, then add the other nodes, " +
                STANDALONE_TO_CLUSTER_DOC
        } else {
            "${node.id} is not empty: its queues hold messages. The shards of this cluster belong to other nodes " +
                "already, so the messages on ${node.id} will never be read. A database with messages can't join a " +
                "working cluster, " + STANDALONE_TO_CLUSTER_DOC
        }
        cell(TextColors.yellow(warning))
    }
}

// Where the docs tell how a database with messages becomes a cluster: the section name, for a reader whose browser
// doesn't follow the anchor, and the link
internal const val STANDALONE_TO_CLUSTER_DOC = "see \"From a standalone database to a cluster\" in " +
    "https://github.com/vgv/kolbasa/blob/main/docs/Cluster%20architecture.md#from-a-standalone-database-to-a-cluster"
