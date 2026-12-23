package kolbasa.mutator.connection

import kolbasa.Kolbasa
import kolbasa.consumer.filter.Condition
import kolbasa.consumer.filter.Filter
import kolbasa.mutator.*
import kolbasa.producer.Id
import kolbasa.producer.ShardId
import kolbasa.queue.Checks
import kolbasa.queue.Queue
import kolbasa.schema.IdRange
import kolbasa.schema.NodeId
import kolbasa.telemetry.sql.SqlDumpHelper
import kolbasa.telemetry.sql.StatementKind
import kolbasa.utils.ColumnIndex
import kolbasa.utils.JdbcHelpers.usePreparedStatement
import kolbasa.utils.JdbcHelpers.useStatement
import kolbasa.utils.TimeHelper
import java.sql.Connection
import java.sql.ResultSet
import kotlin.math.min

/**
 * Default implementation of [ConnectionAwareMutator].
 *
 * It uses plain JDBC over the connection you pass to every call and needs no extra dependencies. It never opens,
 * commits, rolls back or closes a connection – that stays your job, and that is the point of this class: changing a
 * message and changing your own tables can be one transaction.
 *
 * If you would rather let Kolbasa manage connections and transactions, use
 * [DatabaseMutator][kolbasa.mutator.datasource.DatabaseMutator] instead.
 */
class ConnectionAwareDatabaseMutator internal constructor(
    internal val nodeId: NodeId,
    override val options: MutatorOptions
) : ConnectionAwareMutator {

    /**
     * Creates a mutator that works inside a transaction you manage.
     *
     * This object opens no connections. You pass an active [java.sql.Connection] to every call, and you decide when
     * to commit or roll back. The changes reach the queue only when your transaction commits.
     *
     * The mutator is thread-safe and holds no state between calls, so create one per set of defaults and share it.
     *
     * @param options defaults for every call of this mutator. Without it, [MutatorOptions.DEFAULT] is used.
     */
    @JvmOverloads
    constructor(options: MutatorOptions = MutatorOptions.DEFAULT) : this(
        nodeId = NodeId.EMPTY_NODE_ID,
        options = options
    )

    override fun <Data> mutate(
        connection: Connection,
        queue: Queue<Data>,
        mutations: List<Mutation>,
        messages: List<Id>
    ): MutateResult {
        if (messages.isEmpty() || mutations.isEmpty()) {
            return MutateResult(mutatedMessages = 0, truncated = false, emptyList())
        }

        Checks.checkMutations(mutations)

        val mutateResult = internalMutateById(connection, queue, mutations, messages)

        // combine result using the same order
        var mutatedMessagesCount = 0
        val mutatedMessages = messages.map { id ->
            val result = mutateResult[id]
            if (result != null) {
                mutatedMessagesCount++
                result
            } else {
                MessageResult.NotFound(id)
            }
        }

        return MutateResult(mutatedMessages = mutatedMessagesCount, truncated = false, messages = mutatedMessages)
    }

    override fun <Data> mutate(
        connection: Connection,
        queue: Queue<Data>,
        mutations: List<Mutation>,
        filter: Filter.() -> Condition
    ): MutateResult {
        if (mutations.isEmpty()) {
            return MutateResult(mutatedMessages = 0, truncated = false, emptyList())
        }

        Checks.checkMutations(mutations)

        val condition = filter(Filter)

        var mutatedMessagesCount = 0
        var iterations = 0
        var lastMessageId = IdRange.MIN_ID - 1
        val mutatedMessages = mutableListOf<MessageResult>()
        val (execution, _) = TimeHelper.measure {
            do {
                val (maxSeenId, processedMessagesCount, processedMessages) = internalMutateByFilterOneIteration(
                    connection,
                    queue,
                    mutations,
                    condition,
                    lastKnownId = lastMessageId,
                    returnFullResponse = mutatedMessages.size < options.maxMutatedMessagesKeepInMemory
                )

                lastMessageId = maxSeenId
                mutatedMessagesCount += processedMessagesCount
                iterations++

                // copy processed messages
                val currentSize = mutatedMessages.size
                val maxSize = options.maxMutatedMessagesKeepInMemory
                if (currentSize < maxSize) {
                    val needToCopy = maxSize - currentSize
                    mutatedMessages += processedMessages.subList(0, min(processedMessages.size, needToCopy))
                }
            } while (processedMessagesCount > 0 && lastMessageId < IdRange.MAX_ID)
        }

        // Metrics
        val queueMetrics = (options.metricsConfig ?: Kolbasa.metricsConfig).queueMetrics(queue)
        queueMetrics.mutatorMetrics(
            nodeId,
            iterations = iterations,
            mutatedMessages = mutatedMessagesCount,
            executionNanos = execution.durationNanos,
            byId = false,
            connection = connection
        )

        return MutateResult(
            mutatedMessages = mutatedMessagesCount,
            // A full list is not truncated yet: exactly as many messages as fit may have been mutated
            truncated = mutatedMessagesCount > options.maxMutatedMessagesKeepInMemory,
            messages = mutatedMessages
        )
    }

    private fun <Data> internalMutateById(
        connection: Connection,
        queue: Queue<Data>,
        mutations: List<Mutation>,
        messages: List<Id>
    ): Map<Id, MessageResult> {
        val query = MutatorSchemaHelpers.generateListMutateQuery(queue, mutations, messages)

        val (execution, mutateResult) = TimeHelper.measure {
            connection.useStatement { statement ->
                statement.executeQuery(query).use { resultSet ->
                    val mutateResult = mutableMapOf<Id, MessageResult>()

                    while (resultSet.next()) {
                        val mutatedMessage = readAllFields(resultSet)
                        mutateResult[mutatedMessage.id] = mutatedMessage
                    }

                    mutateResult
                }
            }
        }

        // SQL Dump
        SqlDumpHelper.dumpQuery(queue, nodeId, StatementKind.MUTATE_BY_ID, query, execution, mutateResult.size)

        // Metrics
        val queueMetrics = (options.metricsConfig ?: Kolbasa.metricsConfig).queueMetrics(queue)
        queueMetrics.mutatorMetrics(
            nodeId,
            iterations = 1,
            mutatedMessages = mutateResult.size,
            executionNanos = execution.durationNanos,
            byId = true,
            connection = connection
        )

        return mutateResult
    }

    private fun <Data> internalMutateByFilterOneIteration(
        connection: Connection,
        queue: Queue<Data>,
        mutations: List<Mutation>,
        condition: Condition,
        lastKnownId: Long,
        returnFullResponse: Boolean
    ): Res {
        val query = MutatorSchemaHelpers.generateFilterQuery(queue, mutations, condition, lastKnownId, returnFullResponse)

        var maxSeenId = lastKnownId
        var processedMessagesCount = 0
        val processedMessages = mutableListOf<MessageResult>()

        val (execution, _) = TimeHelper.measure {
            connection.usePreparedStatement(query) { preparedStatement ->
                val columnIndex = ColumnIndex()
                condition.fillPreparedQuery(preparedStatement, columnIndex)
                preparedStatement.executeQuery().use { resultSet ->
                    while (resultSet.next()) {
                        val localId = if (returnFullResponse) {
                            val mutatedMessage = readAllFields(resultSet)
                            processedMessages += mutatedMessage
                            mutatedMessage.id.localId
                        } else {
                            readReducedFields(resultSet)
                        }

                        if (maxSeenId < localId) {
                            maxSeenId = localId
                        }

                        processedMessagesCount++
                    }
                }
            }
        }

        // SQL Dump
        SqlDumpHelper.dumpQuery(queue, nodeId, StatementKind.MUTATE_BY_FILTER, query, execution, processedMessagesCount)

        return Res(maxSeenId, processedMessagesCount, processedMessages)
    }

    private fun readReducedFields(resultSet: ResultSet): Long {
        return resultSet.getLong(1)
    }

    private fun readAllFields(resultSet: ResultSet): MessageResult.Mutated {
        val localId = resultSet.getLong(1)
        val shard = ShardId.of(resultSet.getInt(2))
        val scheduledAt = resultSet.getTimestamp(3).toInstant()
        val remainingAttempts = resultSet.getInt(4)

        val id = Id(localId, shard)
        return MessageResult.Mutated(id, scheduledAt, remainingAttempts)
    }

    private data class Res(
        val maxSeenId: Long,
        val processedMessagesCount: Int,
        val processedMessages: List<MessageResult>
    )


}

