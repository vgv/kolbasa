package kolbasa.schema

import kolbasa.queue.PredefinedDataTypes
import kolbasa.queue.Queue
import kolbasa.test.AbstractPostgreSQLTest
import kolbasa.utils.JdbcHelpers.useStatement
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class IdSchemaTest : AbstractPostgreSQLTest() {

    @Test
    fun testInitNodeTable_With_Given_Id() {
        val created = IdSchema.createAndInitIdTable(dataSource, NODE_01, identifierBucket = 7)

        assertTrue(created)
        // Both the id and the bucket: Node.equals compares the id only
        val node = requireNotNull(IdSchema.findNodeInfo(dataSource))
        assertEquals(NODE_01, node.id)
        assertEquals(7, node.identifiersBucket)
    }

    @Test
    fun testInitNodeTable_With_Given_Id_Keeps_Existing_Id() {
        IdSchema.createAndInitIdTable(dataSource, NODE_01, identifierBucket = 7)

        val created = IdSchema.createAndInitIdTable(dataSource, NodeId("node-02"), identifierBucket = 8)

        assertFalse(created)
        val node = requireNotNull(IdSchema.findNodeInfo(dataSource))
        assertEquals(NODE_01, node.id)
        assertEquals(7, node.identifiersBucket)
    }

    @Test
    fun testInitNodeTable_With_Given_Id_Is_Not_Part_Of_Sql() {
        // A quote would break the statement if the id were pasted into the SQL
        val created = IdSchema.createAndInitIdTable(dataSource, NodeId("it's"), identifierBucket = 7)

        assertTrue(created)
        assertEquals(NodeId("it's"), IdSchema.findNodeInfo(dataSource)?.id)
    }

    @Test
    fun testNodeTableExists() {
        assertFalse(IdSchema.nodeTableExists(dataSource))

        IdSchema.createAndInitIdTable(dataSource, NODE_01, identifierBucket = Node.MIN_BUCKET)

        assertTrue(IdSchema.nodeTableExists(dataSource))
    }

    @Test
    fun testFindNodeInfo_No_Active_Row() {
        IdSchema.createAndInitIdTable(dataSource, NODE_01, identifierBucket = Node.MIN_BUCKET)
        dataSource.useStatement { statement -> statement.execute("delete from ${IdSchema.NODE_TABLE_NAME}") }

        assertTrue(IdSchema.nodeTableExists(dataSource))
        assertNull(IdSchema.findNodeInfo(dataSource))
    }

    @Test
    fun testReadIdentifiersBucket_No_Table() {
        assertEquals(Node.MIN_BUCKET, IdSchema.readIdentifiersBucket(dataSource))

        // Reading creates nothing
        assertFalse(IdSchema.nodeTableExists(dataSource))
    }

    @Test
    fun testReadIdentifiersBucket_From_Table() {
        IdSchema.createAndInitIdTable(dataSource, NODE_01, identifierBucket = 7)

        assertEquals(7, IdSchema.readIdentifiersBucket(dataSource))
    }

    @Test
    fun testReadIdentifiersBucket_No_Active_Row() {
        IdSchema.createAndInitIdTable(dataSource, NODE_01, identifierBucket = 7)
        dataSource.useStatement { statement -> statement.execute("delete from ${IdSchema.NODE_TABLE_NAME}") }

        val exception = assertThrows<IllegalStateException> {
            IdSchema.readIdentifiersBucket(dataSource)
        }

        assertEquals(
            "Table q__node has no active row, so the id range of the queue tables is unknown. Drop q__node. " +
                "On a cluster node, then initialize the cluster again, with the node's old id on its line",
            exception.message
        )
    }

    @Test
    fun testNextIds_From_The_Sequence_Of_This_Schema() {
        // The same table in two schemas, and only the sequence of the first schema has moved on
        SchemaHelpers.createOrUpdateQueues(dataSource, QUEUE)
        SchemaHelpers.createOrUpdateQueues(dataSourceFirstSchema, QUEUE)
        val start = IdRange.MIN_RANGE.min
        dataSourceFirstSchema.useStatement { statement ->
            statement.executeQuery(
                "select setval(pg_get_serial_sequence('${QUEUE.dbTableName}', 'id'), ${start + 1000})"
            ).close()
        }

        val firstSchemaIds = dataSourceFirstSchema.connection.use { connection ->
            IdSchema.nextIds(connection, QUEUE.dbTableName, 3)
        }
        val publicIds = dataSource.connection.use { connection ->
            IdSchema.nextIds(connection, QUEUE.dbTableName, 1)
        }

        assertEquals(listOf(start + 1001, start + 1002, start + 1003), firstSchemaIds)
        assertEquals(listOf(start), publicIds)
    }

    @Test
    fun testNextIds_None() {
        SchemaHelpers.createOrUpdateQueues(dataSource, QUEUE)

        val ids = dataSource.connection.use { connection ->
            IdSchema.nextIds(connection, QUEUE.dbTableName, 0)
        }

        assertEquals(emptyList<Long>(), ids)
    }

    private companion object {
        val NODE_01 = NodeId("node-01")

        val QUEUE = Queue.of("next_ids", PredefinedDataTypes.Int)
    }

}
