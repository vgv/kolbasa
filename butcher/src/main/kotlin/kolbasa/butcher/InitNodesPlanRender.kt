package kolbasa.butcher

import com.github.ajalt.mordant.rendering.TextColors
import com.github.ajalt.mordant.rendering.Widget
import com.github.ajalt.mordant.table.verticalLayout
import kolbasa.cluster.admin.InitNodesPlan

/**
 * Renders an [InitNodesPlan] the way butcher shows it before the question
 *
 * Presentation only: it belongs to the CLI, and nothing except console output may depend on it.
 */
internal fun InitNodesPlan.render(): Widget = verticalLayout {
    if (!hasChanges) {
        cell(TextColors.green("Every node has its id already"))
        return@verticalLayout
    }

    newNodes.forEach { node ->
        cell("${node.id.id}: gets its id, with bucket ${node.bucket}")
    }
    initializedNodes.forEach { node ->
        cell("${node.id}: has its id already")
    }

    nonEmptyNodes.forEach { node ->
        cell(
            TextColors.yellow(
                "${node.id} is not empty: its queues hold messages. Other nodes will own some or all of the shards: a " +
                    "new cluster spreads them over all its nodes, and in a working cluster they belong to the other " +
                    "nodes already. The messages of those shards on ${node.id} will never be read, " +
                    STANDALONE_TO_CLUSTER_DOC
            )
        )
    }
}
