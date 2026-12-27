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
    private val totalRowsMoved: AtomicLong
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
        val insertQuery = "insert into $dbTableName ($columnsString) values ($insertQuestionMarks) on conflict do nothing"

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
            val rows = readRows(sourceStmt, selectQuery, columns)

            var droppedDuplicates = emptyList<Id>()
            if (rows.isNotEmpty()) {
                // Move rows from the source table to the target table
                droppedDuplicates = targetDataSource.inTransaction { targetConnection ->
                    placeRows(targetConnection, insertQuery, columns, rows, dbTableName)
                }

                // Delete the rows from the source table in the same transaction. Each of them is on the target now or
                // is a duplicate of a message there
                val ids = rows.joinToString(",") { row -> row.id.toString() }
                sourceStmt.executeUpdate("delete from $dbTableName where id in ($ids)")
            }

            BatchOutcome(
                rowsHandled = rows.size,
                rowsMoved = rows.size - droppedDuplicates.size,
                newIds = emptyMap(),
                droppedDuplicates = droppedDuplicates
            )
        }
    }

    /**
     * Inserts [rows] on the target and returns the ones dropped as duplicates
     *
     * The rows go in rounds, each with `on conflict do nothing`. After a round, the rows it did not see inserted are
     * looked up on the target by their id:
     * - a row of the same shard is the same row, left there by a move that was interrupted
     * - nothing under the id, the first time: the row in the way may have just been deleted, so the next round tries
     *   the same id again
     * - nothing under the id, the second time: a unique index keeps the row out, so it is a duplicate of a message the
     *   target already has. That message stays, and the row is dropped
     * - a row of another shard is a different message under the same id, and it stops the move with
     *   [IllegalStateException]
     */
    private fun placeRows(
        connection: Connection,
        insertQuery: String,
        columns: List<Column>,
        rows: List<SourceRow>,
        dbTableName: String
    ): List<Id> {
        val droppedDuplicates = mutableListOf<Id>()
        // The ids of the rows that found nothing under their id once
        val foundNothingOnce = HashSet<Long>()

        connection.usePreparedStatement(insertQuery) { insertStmt ->
            var waiting = rows
            while (waiting.isNotEmpty()) {
                val notInserted = insertRows(insertStmt, columns, waiting)
                val targetShards = findTargetShards(connection, notInserted, dbTableName)

                val nextRound = mutableListOf<SourceRow>()
                for (row in notInserted) {
                    val targetShard = targetShards[row.id]
                    when {
                        // The same row, left on the target by a move that was interrupted
                        targetShard == row.shard -> {}

                        // A different message under the same id: stop, nothing is lost
                        targetShard != null -> throw IllegalStateException(
                            "Row ${row.id} of shard ${row.shard} in $dbTableName can't be moved from " +
                                "${sourceNode.id} to ${targetNode.id}: the target already has a different message " +
                                "with this id"
                        )

                        // Nothing under the id the second time: a unique index keeps the row out, it is a duplicate
                        row.id in foundNothingOnce -> {
                            droppedDuplicates += Id(localId = row.id, shard = ShardId.of(row.shard))
                        }

                        // Nothing under the id the first time: the row in the way may have just been deleted, so try
                        // again in the next round
                        else -> {
                            foundNothingOnce += row.id
                            nextRound += row
                        }
                    }
                }

                waiting = nextRound
            }
        }

        return droppedDuplicates
    }

    /**
     * Inserts [rows] in one batch and returns the ones it did not see inserted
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

        // 1: this batch inserted the row
        // 0: a conflict kept the row out
        // Statement.SUCCESS_NO_INFO: pgjdbc gives it with reWriteBatchedInserts, no info whether the row was inserted
        // If the value is not 1, the row counts as not inserted, and placeRows() checks it on the target
        val notInserted = mutableListOf<SourceRow>()
        for ((index, row) in rows.withIndex()) {
            if (updateCounts.getOrNull(index) != 1) {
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

        val ids = rows.joinToString(",") { row -> row.id.toString() }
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
            writeValue(column.type, row.values[position], targetStmt, position + 1)
        }
    }

    /**
     * One row of the batch, as it was read from the source
     *
     * [values] holds the value of every column, in the order of the columns of the table, `null` for SQL `NULL`.
     * [id] and [shard] repeat two of them: together they tell this row from a different message with the same id.
     */
    private class SourceRow(
        val id: Long,
        val shard: Int,
        val values: List<Any?>,
    )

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
