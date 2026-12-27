package kolbasa.cluster.admin.check

import kolbasa.cluster.Shard
import kolbasa.cluster.Shards
import kolbasa.cluster.admin.ClusterHelpers
import kolbasa.cluster.admin.MisplacedMessagesResult
import kolbasa.schema.Const
import kolbasa.schema.NodeId
import kolbasa.utils.JdbcHelpers.useStatement
import javax.sql.DataSource

/**
 * Find messages that are not on the node of their shard
 *
 * The node of a shard is the one producers write to. For a migrating shard it is the new node already, so the messages
 * the move has not taken yet are found as well, see [MisplacedMessagesResult.notMovedYet].
 */
internal object MisplacedMessages {

    fun check(dataSources: Map<NodeId, DataSource>): MisplacedMessagesResult {
        val nodes = ClusterHelpers.readNodes(dataSources)
        val shards = ClusterHelpers.readShards(nodes).mergedShards.values

        val notMovedYet = linkedMapOf<NodeId, Map<String, Long>>()
        val onWrongNode = linkedMapOf<NodeId, Map<String, Long>>()
        for ((node, dataSource) in nodes) {
            val tables = ClusterHelpers.queueTables(dataSource)
            val shardsOfOtherNodes = shards.filter { shard -> shard.producerNode != node.id }
            val (migratingShards, stableShards) = shardsOfOtherNodes.partition { shard -> shard.consumerNode == null }

            val messagesToMove = countMessages(dataSource, tables, migratingShards)
            if (messagesToMove.isNotEmpty()) {
                notMovedYet[node.id] = messagesToMove
            }

            val messagesNobodyReads = countMessages(dataSource, tables, stableShards)
            if (messagesNobodyReads.isNotEmpty()) {
                onWrongNode[node.id] = messagesNobodyReads
            }
        }

        return MisplacedMessagesResult(notMovedYet, onWrongNode)
    }

    /**
     * How many messages of [shards] each of [tables] has, up to [MisplacedMessagesResult.MAX_COUNT]
     *
     * A table without such messages is not in the result.
     */
    private fun countMessages(dataSource: DataSource, tables: List<String>, shards: List<Shard>): Map<String, Long> {
        if (shards.isEmpty()) {
            return emptyMap()
        }

        val condition = Shards(shards.map { it.shard }).asWhereClause
        val result = sortedMapOf<String, Long>()
        for (chunk in tables.chunked(ClusterHelpers.TABLES_PER_STATEMENT)) {
            val query = chunk.joinToString(" union all ") { table -> countQuery(table, condition) }
            dataSource.useStatement(query) { resultSet ->
                while (resultSet.next()) {
                    val tableName = resultSet.getString(1)
                    val messages = resultSet.getLong(2)

                    if (messages > 0) {
                        result[tableName] = messages
                    }
                }
            }
        }

        return result
    }

    /**
     * The name of the table and the number of its messages
     *
     * `order by` is here for speed: with it PostgreSQL takes the rows from the index on the shard column and doesn't
     * read the whole table.
     */
    private fun countQuery(table: String, condition: String): String {
        return """
            select '$table', (
                select count(*) from (
                    select 1 from $table
                    where $condition
                    order by ${Const.SHARD_COLUMN_NAME}
                    limit ${MisplacedMessagesResult.MAX_COUNT}
                ) messages
            )
        """.trimIndent()
    }
}
