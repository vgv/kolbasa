package kolbasa.schema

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

    private companion object {
        val NODE_01 = NodeId("node-01")
    }

}
