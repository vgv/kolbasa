package kolbasa.cluster.admin

import kolbasa.cluster.Shards
import kolbasa.producer.Id
import kolbasa.producer.ShardId
import kolbasa.schema.*
import kolbasa.utils.JdbcHelpers.inTransaction
import kolbasa.utils.JdbcHelpers.usePreparedStatement
import kolbasa.utils.JdbcHelpers.useStatement
import org.postgresql.util.PGobject
import java.math.BigDecimal
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Statement
import java.sql.Timestamp
import java.sql.Types
import java.time.OffsetDateTime
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

internal class MoveOneTable(
    private val sourceNode: NodeId,
    private val sourceDataSource: DataSource,
    private val targetNode: NodeId,
    private val targetDataSource: DataSource,
    private val moveProgressCallback: ProgressCallback,
    private val shards: Shards,
    private val table: Table,
    private val rowsPerBatch: Int,
    private val totalRowsMoved: AtomicLong,
    private val maxRounds: Int = MAX_ROUNDS
) {

    fun move(): Long {
        val dbTableName = table.name
        val columns = table.columns.toList()
        val columnsString = columns.joinToString(",") { it.name }
        val insertQuestionMarks = columns.joinToString(",") { "?" }
        // A batch takes no row another transaction holds: two moves never take the same row, and neither waits for
        // the other. The skipped rows stay on the source, and MoveOneTargetNode comes back for them
        val selectQuery = "select $columnsString from $dbTableName where ${shards.asWhereClause} " +
            "limit $rowsPerBatch for update skip locked"
        // The insert uses "select", not "values", because insertRows() must know which rows were inserted. With
        // reWriteBatchedInserts=true pgjdbc joins the "values" inserts of a batch into one statement, and the rows lose
        // their own update counts. It never joins the "select" inserts
        val insertQuery = "insert into $dbTableName ($columnsString) select $insertQuestionMarks on conflict do nothing"

        moveProgressCallback.tableMoveStarted(dbTableName, sourceNode, targetNode)

        var tableRowsHandled: Long = 0
        var tableRowsMoved: Long = 0
        do {
            // move one batch
            val batch = moveOneBatch(insertQuery, selectQuery, columns, dbTableName)
            tableRowsHandled += batch.rowsHandled
            tableRowsMoved += batch.rowsMoved
            totalRowsMoved.addAndGet(batch.rowsMoved.toLong())

            // An empty batch is how the loop learns the table is done, not progress worth reporting
            if (batch.rowsHandled > 0) {
                val result = MoveBatchResult(
                    rowsMoved = batch.rowsMoved,
                    newIds = batch.newIds,
                    droppedDuplicates = batch.droppedDuplicates,
                    tableRowsMoved = tableRowsMoved,
                    totalRowsMoved = totalRowsMoved.get()
                )
                moveProgressCallback.tableMoveProgress(dbTableName, sourceNode, targetNode, result)
            }
        } while (batch.rowsHandled > 0)

        moveProgressCallback.tableMoveFinished(dbTableName, sourceNode, targetNode, tableRowsMoved)

        // MoveOneTargetNode repeats the table while a pass handles rows from a source, so every row handled counts
        // here, the dropped duplicates included
        return tableRowsHandled
    }

    private fun moveOneBatch(
        insertQuery: String,
        selectQuery: String,
        columns: List<Column>,
        dbTableName: String
    ): BatchOutcome {
        return sourceDataSource.useStatement { sourceStmt: Statement ->
            val rowsToMove = readRows(sourceStmt, selectQuery, columns)

            var movedRows = BatchOutcome(
                rowsHandled = 0,
                rowsMoved = 0,
                newIds = emptyMap(),
                droppedDuplicates = emptyList()
            )

            if (rowsToMove.isNotEmpty()) {
                // Move rows from the source table to the target table
                movedRows = targetDataSource.inTransaction { targetConnection ->
                    moveRows(targetConnection, insertQuery, columns, rowsToMove, dbTableName)
                }

                // Delete the rows from the source table in the same transaction. Each of them is on the target now or
                // is a duplicate of a message there
                val ids = rowsToMove.joinToString(",") { row -> row.id.toString() }
                sourceStmt.executeUpdate("delete from $dbTableName where id in ($ids)")
            }

            movedRows
        }
    }

    /**
     * Inserts [rows] into the target table and returns the result of the batch
     *
     * Some rows may not be inserted because of a conflict on the target. [prepareNextRound] decides what to do with
     * them, and we insert the rows it returns again. Each try is one round. If some rows are still not inserted after
     * [maxRounds] rounds, we throw [ClusterOperationException.NoFreeIdException].
     */
    private fun moveRows(
        connection: Connection,
        insertQuery: String,
        columns: List<Column>,
        rows: List<SourceRow>,
        dbTableName: String
    ): BatchOutcome {
        connection.usePreparedStatement(insertQuery) { insertStmt ->
            var waiting = rows
            var round = 0
            while (waiting.isNotEmpty()) {
                if (round == maxRounds) {
                    val ids = waiting.map { row -> row.messageId }
                    throw ClusterOperationException.NoFreeIdException(dbTableName, sourceNode, targetNode, ids)
                }
                round++

                val notInserted = insertRows(insertStmt, columns, waiting)
                waiting = prepareNextRound(connection, notInserted, dbTableName)
            }
        }

        return batchOutcome(rows)
    }

    /**
     * Finds out why each of [notInserted] rows was not inserted, and returns the rows to insert again
     *
     * We read the target table by the id of each row:
     * - The target has a row with this id and the same shard, and our row has its original id. It is the same row: an
     *   earlier move stopped after the insert. Nothing to do
     * - The target has another row with this id. It is a different message. Our row gets a new id and we insert it
     *   again
     * - The target has no row with this id. Maybe a consumer deleted the conflicting row a moment ago. We insert the
     *   row again with the same id
     * - The target has no row with this id for the second time. A unique index does not let the row in, so it is a
     *   duplicate. We drop the row, and the message on the target stays
     */
    private fun prepareNextRound(
        connection: Connection,
        notInserted: List<SourceRow>,
        dbTableName: String
    ): List<SourceRow> {
        val targetShards = findTargetShards(connection, notInserted, dbTableName)

        val retrySameId = mutableListOf<SourceRow>()
        val retryNewId = mutableListOf<SourceRow>()
        for (row in notInserted) {
            val targetShard = targetShards[row.targetId]
            when {
                // The same row is already on the target
                row.targetId == row.id && targetShard == row.shard -> {}

                // A different message has this id
                targetShard != null -> retryNewId += row

                // No row with this id for the second time
                row.retried -> row.duplicate = true

                // No row with this id for the first time
                else -> {
                    row.retried = true
                    retrySameId += row
                }
            }
        }

        assignNewIds(connection, retryNewId, dbTableName)

        return retrySameId + retryNewId
    }

    private fun assignNewIds(connection: Connection, rows: List<SourceRow>, dbTableName: String) {
        val newIds = IdSchema.nextIds(connection, dbTableName, rows.size)
        for ((index, row) in rows.withIndex()) {
            row.targetId = newIds[index]
            // Not tried with the new id yet
            row.retried = false
        }
    }

    private fun batchOutcome(rows: List<SourceRow>): BatchOutcome {
        val newIds = LinkedHashMap<Id, Id>()
        val droppedDuplicates = mutableListOf<Id>()
        for (row in rows) {
            if (row.duplicate) {
                droppedDuplicates += row.messageId
            } else if (row.targetId != row.id) {
                newIds[row.messageId] = Id(localId = row.targetId, shard = row.messageId.shard)
            }
        }

        return BatchOutcome(
            rowsHandled = rows.size,
            rowsMoved = rows.size - droppedDuplicates.size,
            newIds = newIds,
            droppedDuplicates = droppedDuplicates
        )
    }

    /**
     * Inserts [rows] in one batch and returns the ones that were not inserted
     */
    private fun insertRows(
        insertStmt: PreparedStatement,
        columns: List<Column>,
        rows: List<SourceRow>
    ): List<SourceRow> {
        for (row in rows) {
            writeRow(columns, row, insertStmt)
            insertStmt.addBatch()
        }
        val updateCounts: IntArray = insertStmt.executeBatch()

        // 1: the row was inserted, 0: a conflict kept it out
        val notInserted = mutableListOf<SourceRow>()
        for ((index, row) in rows.withIndex()) {
            if (updateCounts[index] == 0) {
                notInserted += row
            }
        }

        return notInserted
    }

    /**
     * The shards of the rows the target has under the ids of [rows], by id
     *
     * A plain select: it sees the rows this transaction inserted and the committed rows of the others.
     */
    private fun findTargetShards(connection: Connection, rows: List<SourceRow>, dbTableName: String): Map<Long, Int> {
        val result = HashMap<Long, Int>()
        if (rows.isEmpty()) {
            return result
        }

        val ids = rows.joinToString(separator = ",") { row -> row.targetId.toString() }
        val query = "select ${Const.ID_COLUMN_NAME}, ${Const.SHARD_COLUMN_NAME} from $dbTableName " +
            "where ${Const.ID_COLUMN_NAME} in ($ids)"
        connection.useStatement(query) { resultSet ->
            while (resultSet.next()) {
                result[resultSet.getLong(1)] = resultSet.getInt(2)
            }
        }

        return result
    }

    private fun readRows(sourceStmt: Statement, selectQuery: String, columns: List<Column>): List<SourceRow> {
        val rows = ArrayList<SourceRow>(rowsPerBatch)

        val resultSet = sourceStmt.executeQuery(selectQuery)
        while (resultSet.next()) {
            rows += readRow(columns, resultSet)
        }

        return rows
    }

    private fun readRow(columns: List<Column>, resultSet: ResultSet): SourceRow {
        val values = ArrayList<Any?>(columns.size)
        var id: Long? = null
        var shard: Int? = null

        for ((position, column) in columns.withIndex()) {
            val value = readValue(column.type, resultSet, position + 1)
            values += value
            when (column.name) {
                Const.ID_COLUMN_NAME -> id = value as Long?
                Const.SHARD_COLUMN_NAME -> shard = value as Int?
            }
        }

        val rowId = checkNotNull(id) {
            "Row ID is not found"
        }
        val rowShard = checkNotNull(shard) {
            "Row shard is not found"
        }

        return SourceRow(rowId, rowShard, values)
    }

    private fun writeRow(columns: List<Column>, row: SourceRow, targetStmt: PreparedStatement) {
        for ((position, column) in columns.withIndex()) {
            val value = if (column.name == Const.ID_COLUMN_NAME)
                row.targetId
            else
                row.values[position]

            writeValue(column.type, value, targetStmt, position + 1)
        }
    }

    /**
     * One row of the batch, as it was read from the source
     *
     * [values] holds the value of every column, in the order of the columns of the table, `null` for SQL `NULL`.
     * [id] and [shard] repeat two of them: together they tell this row from a different message with the same id.
     *
     * [targetId] is the id we insert the row with. At first it is [id]. If a different message on the target has this
     * id, the row gets a new one.
     *
     * [retried] is true if the insert with the current [targetId] failed once, but the target had no row with this id.
     * We try the same id one more time. A new [targetId] resets it to false.
     *
     * [duplicate] is true if a unique index of the target does not let the row in. The row is dropped.
     */
    private class SourceRow(
        val id: Long,
        val shard: Int,
        val values: List<Any?>,
    ) {
        val messageId = Id(localId = id, shard = ShardId.of(shard))
        var targetId = id
        var retried = false
        var duplicate = false
    }

    /**
     * What one batch did, before the running totals are added to it
     */
    private class BatchOutcome(
        /**
         * How many rows the batch took from the source. All of them are gone from there now: moved to the target or
         * dropped as duplicates. Zero ends the table: the batch found no row of the shards it could take
         */
        val rowsHandled: Int,

        /**
         * How many of these rows now live on the target: the ones the batch inserted and the ones the target already
         * had. The dropped duplicates are not counted
         */
        val rowsMoved: Int,

        val newIds: Map<Id, Id>,
        val droppedDuplicates: List<Id>
    )

    private fun readValue(columnType: ColumnType, resultSet: ResultSet, index: Int): Any? {
        val value: Any? = when (columnType) {
            ColumnType.SMALLINT -> resultSet.getShort(index)
            ColumnType.INT -> resultSet.getInt(index)
            ColumnType.BIGINT -> resultSet.getLong(index)
            ColumnType.REAL -> resultSet.getFloat(index)
            ColumnType.DOUBLE -> resultSet.getDouble(index)
            ColumnType.NUMERIC -> resultSet.getBigDecimal(index)
            ColumnType.BOOLEAN -> resultSet.getBoolean(index)
            ColumnType.TIMESTAMP -> resultSet.getTimestamp(index)
            // OffsetDateTime is the JSR-310 bridge for timestamptz — timezone-safe across sessions.
            ColumnType.TIMESTAMPTZ -> resultSet.getObject(index, OffsetDateTime::class.java)
            ColumnType.VARCHAR -> resultSet.getString(index)
            ColumnType.VARCHAR_ARRAY -> resultSet.getArray(index)
            ColumnType.BYTEARRAY -> resultSet.getBytes(index)
            ColumnType.JSONB -> resultSet.getString(index)
        }

        return if (resultSet.wasNull()) null else value
    }

    private fun writeValue(columnType: ColumnType, value: Any?, targetStmt: PreparedStatement, index: Int) {
        if (value == null) {
            targetStmt.setNull(index, columnType.sqlType)
            return
        }

        when (columnType) {
            ColumnType.SMALLINT -> targetStmt.setShort(index, value as Short)
            ColumnType.INT -> targetStmt.setInt(index, value as Int)
            ColumnType.BIGINT -> targetStmt.setLong(index, value as Long)
            ColumnType.REAL -> targetStmt.setFloat(index, value as Float)
            ColumnType.DOUBLE -> targetStmt.setDouble(index, value as Double)
            ColumnType.NUMERIC -> targetStmt.setBigDecimal(index, value as BigDecimal)
            ColumnType.BOOLEAN -> targetStmt.setBoolean(index, value as Boolean)
            ColumnType.TIMESTAMP -> targetStmt.setTimestamp(index, value as Timestamp)
            ColumnType.TIMESTAMPTZ -> targetStmt.setObject(index, value, Types.TIMESTAMP_WITH_TIMEZONE)
            ColumnType.VARCHAR -> targetStmt.setString(index, value as String)
            ColumnType.VARCHAR_ARRAY -> targetStmt.setArray(index, value as java.sql.Array)
            ColumnType.BYTEARRAY -> targetStmt.setBytes(index, value as ByteArray)
            ColumnType.JSONB -> {
                val jsonObject = PGobject()
                jsonObject.type = "jsonb"
                jsonObject.value = value as String
                targetStmt.setObject(index, jsonObject)
            }
        }
    }

}

private const val MAX_ROUNDS = 100
