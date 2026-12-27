package kolbasa.cluster.admin

import kolbasa.cluster.Shards
import kolbasa.producer.Id
import kolbasa.schema.*
import kolbasa.utils.JdbcHelpers.usePreparedStatement
import kolbasa.utils.JdbcHelpers.useStatement
import org.postgresql.util.PGobject
import java.math.BigDecimal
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
        val movedIds = ArrayList<Long>(rowsPerBatch)

        sourceDataSource.useStatement { sourceStmt: Statement ->
            val rows = readRows(sourceStmt, selectQuery, columns)

            if (rows.isNotEmpty()) {
                // Move rows from the source table to the target table
                targetDataSource.usePreparedStatement(insertQuery) { targetStmt ->
                    for (row in rows) {
                        writeRow(columns, row, targetStmt)
                        targetStmt.addBatch()
                        movedIds += row.id
                    }

                    targetStmt.executeBatch()
                }

                // Delete moved rows from the source table in the same transaction
                val deleteQuery = "delete from $dbTableName where id in (${movedIds.joinToString(",")})"
                sourceStmt.executeUpdate(deleteQuery)
            }
        }

        return BatchOutcome(
            rowsHandled = movedIds.size,
            rowsMoved = movedIds.size,
            newIds = emptyMap(),
            droppedDuplicates = emptyList()
        )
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

        for ((position, column) in columns.withIndex()) {
            val value = readValue(column.type, resultSet, position + 1)
            values += value
            if (column.name == Const.ID_COLUMN_NAME) {
                id = value as Long?
            }
        }

        val rowId = checkNotNull(id) {
            "Row ID is not found"
        }

        return SourceRow(rowId, values)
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
     */
    private class SourceRow(
        val id: Long,
        val values: List<Any?>,
    )

    /**
     * What one batch did, before the running totals are added to it
     */
    private class BatchOutcome(
        val rowsHandled: Int,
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
