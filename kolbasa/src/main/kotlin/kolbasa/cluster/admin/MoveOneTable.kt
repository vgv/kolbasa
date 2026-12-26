package kolbasa.cluster.admin

import kolbasa.cluster.Shards
import kolbasa.producer.Id
import kolbasa.schema.*
import kolbasa.utils.JdbcHelpers.usePreparedStatement
import kolbasa.utils.JdbcHelpers.useStatement
import org.postgresql.util.PGobject
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Statement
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
        // the other. The skipped rows stay on the source, and move() in Move.kt comes back for them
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

        // move() in Move.kt repeats the table while a pass handles rows from a source, so every row handled counts here,
        // the dropped duplicates included
        return tableRowsHandled
    }

    private fun moveOneBatch(
        insertQuery: String,
        selectQuery: String,
        columns: List<Column>,
        dbTableName: String
    ): BatchOutcome {
        val movedIds = ArrayList<Long>(rowsPerBatch)

        // Move rows from the source table to the target table
        sourceDataSource.useStatement { sourceStmt: Statement ->
            targetDataSource.usePreparedStatement(insertQuery) { targetStmt ->
                val resultSet = sourceStmt.executeQuery(selectQuery)
                while (resultSet.next()) {
                    movedIds += moveOneRow(columns, resultSet, targetStmt)
                    targetStmt.addBatch()
                }

                targetStmt.executeBatch()
            }

            // Delete moved rows from the source table in the same transaction
            if (movedIds.isNotEmpty()) {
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

    private fun moveOneRow(columns: List<Column>, resultSet: ResultSet, targetStmt: PreparedStatement): Long {
        var index = 1
        var rowId: Long = -1

        columns.forEach { column ->
            moveOneValue(column.type, resultSet, index, targetStmt)
            if (column.name == Const.ID_COLUMN_NAME) {
                rowId = resultSet.getLong(index)
            }

            index++
        }

        check(rowId != -1L) {
            "Row ID is not found"
        }

        return rowId
    }

    /**
     * What one batch did, before the running totals are added to it
     */
    private class BatchOutcome(
        val rowsHandled: Int,
        val rowsMoved: Int,
        val newIds: Map<Id, Id>,
        val droppedDuplicates: List<Id>
    )

    private fun moveOneValue(
        columnType: ColumnType,
        resultSet: ResultSet,
        resultSetIndex: Int,
        targetStmt: PreparedStatement
    ) {
        when (columnType) {
            ColumnType.SMALLINT -> {
                val value = resultSet.getShort(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setShort(resultSetIndex, value)
                }
            }

            ColumnType.INT -> {
                val value = resultSet.getInt(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setInt(resultSetIndex, value)
                }
            }

            ColumnType.BIGINT -> {
                val value = resultSet.getLong(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setLong(resultSetIndex, value)
                }
            }

            ColumnType.REAL -> {
                val value = resultSet.getFloat(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setFloat(resultSetIndex, value)
                }
            }

            ColumnType.DOUBLE -> {
                val value = resultSet.getDouble(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setDouble(resultSetIndex, value)
                }
            }

            ColumnType.NUMERIC -> {
                val value = resultSet.getBigDecimal(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setBigDecimal(resultSetIndex, value)
                }
            }

            ColumnType.BOOLEAN -> {
                val value = resultSet.getBoolean(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setBoolean(resultSetIndex, value)
                }
            }

            ColumnType.TIMESTAMP -> {
                val value = resultSet.getTimestamp(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setTimestamp(resultSetIndex, value)
                }
            }

            ColumnType.TIMESTAMPTZ -> {
                // OffsetDateTime is the JSR-310 bridge for timestamptz — timezone-safe across sessions.
                val value = resultSet.getObject(resultSetIndex, OffsetDateTime::class.java)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setObject(resultSetIndex, value, Types.TIMESTAMP_WITH_TIMEZONE)
                }
            }

            ColumnType.VARCHAR -> {
                val value = resultSet.getString(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setString(resultSetIndex, value)
                }
            }

            ColumnType.VARCHAR_ARRAY -> {
                val value = resultSet.getArray(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setArray(resultSetIndex, value)
                }
            }

            ColumnType.BYTEARRAY -> {
                val value = resultSet.getBytes(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    targetStmt.setBytes(resultSetIndex, value)
                }
            }

            ColumnType.JSONB -> {
                val value = resultSet.getString(resultSetIndex)
                if (resultSet.wasNull()) {
                    targetStmt.setNull(resultSetIndex, columnType.sqlType)
                } else {
                    val jsonObject = PGobject()
                    jsonObject.type = "jsonb"
                    jsonObject.value = value
                    targetStmt.setObject(resultSetIndex, jsonObject)
                }
            }
        }
    }

}
