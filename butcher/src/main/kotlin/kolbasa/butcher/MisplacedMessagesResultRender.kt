package kolbasa.butcher

import com.github.ajalt.mordant.rendering.TextAlign
import com.github.ajalt.mordant.rendering.TextColors
import com.github.ajalt.mordant.rendering.Widget
import com.github.ajalt.mordant.table.table
import com.github.ajalt.mordant.table.verticalLayout
import kolbasa.cluster.admin.MisplacedMessagesResult
import kolbasa.schema.NodeId

/**
 * Renders a [MisplacedMessagesResult] the way butcher shows it
 *
 * Presentation only: it belongs to the CLI, and nothing except console output may depend on it.
 */
internal fun MisplacedMessagesResult.render(): Widget = verticalLayout {
    if (isClean) {
        cell(TextColors.green("Misplaced messages: every message is on the node of its shard"))
        return@verticalLayout
    }

    cell(TextColors.yellow("Misplaced messages: some messages are not on the node of their shard"))
    if (notMovedYet.isNotEmpty()) {
        cell("Not moved yet, move-data takes them to the new node:")
        cell(messagesTable(notMovedYet))
    }
    if (onWrongNode.isNotEmpty()) {
        cell("On a wrong node, no consumer receives them:")
        cell(messagesTable(onWrongNode))
    }
}

private fun messagesTable(messagesByNode: Map<NodeId, Map<String, Long>>): Widget = table {
    header { row("Node", "Table", "Messages") }
    column(2) { align = TextAlign.RIGHT }
    body {
        messagesByNode.toSortedMap().forEach { (node, messagesByTable) ->
            messagesByTable.toSortedMap().forEach { (table, messages) ->
                row(node.id, table, describe(messages))
            }
        }
    }
}

/**
 * The library stops counting at [MisplacedMessagesResult.MAX_COUNT], so that number is shown as "1,000+"
 */
private fun describe(messages: Long): String {
    return if (messages >= MisplacedMessagesResult.MAX_COUNT) {
        "${count(messages)}+"
    } else {
        count(messages)
    }
}
