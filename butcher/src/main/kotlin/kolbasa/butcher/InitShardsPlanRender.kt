package kolbasa.butcher

import com.github.ajalt.mordant.rendering.TextColors
import com.github.ajalt.mordant.rendering.Widget
import com.github.ajalt.mordant.table.verticalLayout
import kolbasa.cluster.admin.InitShardsPlan

/**
 * Renders an [InitShardsPlan] the way butcher shows it before the question
 *
 * Presentation only: it belongs to the CLI, and nothing except console output may depend on it.
 */
internal fun InitShardsPlan.render(): Widget = verticalLayout {
    if (!hasChanges) {
        cell(TextColors.green("Every shard has a node already"))
        return@verticalLayout
    }

    val shardsPerNode = owners.values.groupingBy { node -> node }.eachCount().toSortedMap()
    shardsPerNode.forEach { (node, shards) ->
        cell("${node.id}: gets $shards shard(s)")
    }

    nonEmptyNodes.forEach { node ->
        cell(
            TextColors.yellow(
                "${node.id} is not empty: its queues hold messages. The cluster has no shard map yet, and the new map " +
                    "will give some of the shards to other nodes. The messages of those shards on ${node.id} will " +
                    "never be read. To grow a standalone node into a cluster, give it every shard with " +
                    "--target=${node.id}, then rebalance the cluster, " + STANDALONE_TO_CLUSTER_DOC
            )
        )
    }
}
