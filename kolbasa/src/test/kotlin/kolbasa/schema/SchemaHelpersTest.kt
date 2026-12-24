package kolbasa.schema

import kolbasa.producer.SendMessage
import kolbasa.producer.datasource.DatabaseProducer
import kolbasa.test.AbstractPostgreSQLTest
import kolbasa.queue.*
import kolbasa.queue.meta.FieldOption
import kolbasa.queue.meta.MetaField
import kolbasa.queue.meta.MetaValues
import kolbasa.queue.meta.Metadata
import kolbasa.utils.JdbcHelpers.inTransaction
import kolbasa.utils.JdbcHelpers.readInt
import kolbasa.utils.JdbcHelpers.useStatement
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.junit.jupiter.api.fail
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.random.Random
import kotlin.system.measureTimeMillis

class SchemaHelpersTest : AbstractPostgreSQLTest() {

    @Test
    @Disabled
    fun testTime() {
        val queues = 1000
        val tablesSql = "select count(*) from information_schema.tables where table_schema='public'"
        val indexesSql = "select count(*) from pg_indexes where schemaname='public'"

        // 1000 queues with random metadata
        val randomQueues = (1..queues).map { index -> createRandomQueue(index) }

        // Sanity direct database check - empty database should have 0 tables and 0 indexes
        assertEquals(0, dataSource.readInt(tablesSql))
        assertEquals(0, dataSource.readInt(indexesSql))


        // ------------------------------------------------------------------------------------
        // First test - measure time to create all tables from empty database
        val emptyDatabaseMillis = measureTimeMillis {
            SchemaHelpers.createOrUpdateQueues(dataSource, randomQueues)
        }
        // Direct database checks, all tables and indexes should be created
        assertEquals(queues, dataSource.readInt(tablesSql))
        assertEquals(queues * 6, dataSource.readInt(indexesSql))
        assertTrue(emptyDatabaseMillis < 12_000, "Creating $queues tables took too long: $emptyDatabaseMillis) ms")


        // ------------------------------------------------------------------------------------
        // Second test - drop half of the tables and measure time to create or update all tables again
        SchemaHelpers.deleteQueues(dataSource, randomQueues.shuffled().take(queues / 2))
        assertEquals(queues / 2, dataSource.readInt(tablesSql))
        assertEquals(queues * 3, dataSource.readInt(indexesSql))
        val halfDatabaseMillis = measureTimeMillis {
            SchemaHelpers.createOrUpdateQueues(dataSource, randomQueues)
        }
        // All tables and indexes should be created again
        assertEquals(queues, dataSource.readInt(tablesSql))
        assertEquals(queues * 6, dataSource.readInt(indexesSql))
        assertTrue(halfDatabaseMillis < 6_000, "Creating $queues tables took too long: $halfDatabaseMillis) ms")


        // ------------------------------------------------------------------------------------
        // Third test - measure time to create or update all tables again without any changes
        val upToDateDatabaseMillis = measureTimeMillis {
            SchemaHelpers.createOrUpdateQueues(dataSource, randomQueues)
        }
        // All tables and indexes should remain the same
        assertEquals(queues, dataSource.readInt(tablesSql))
        assertEquals(queues * 6, dataSource.readInt(indexesSql))
        assertTrue(upToDateDatabaseMillis < 1000, "Creating $queues tables took too long: $upToDateDatabaseMillis) ms")
    }

    @Test
    fun testRename_WithoutCompanions() {
        val queue = Queue.of("test_queue", PredefinedDataTypes.String)

        // Create queue before renaming
        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        // Direct database check that table exists
        assertTrue(tableExists(queue.dbTableName))

        // --------------------------------------------------------------------------------
        // Rename queue table
        val newQueueSuffix = "_renamed"
        var renameResult = SchemaHelpers.renameQueues(dataSource, queue) { _ -> queue.name + newQueueSuffix }
        assertEquals(0, renameResult.failedStatements)
        assertEquals(1, renameResult.schema.tableStatements.size)

        // Old table should be gone, new table should exist
        assertFalse(tableExists(queue.dbTableName))
        assertTrue(tableExists(queue.dbTableName + newQueueSuffix))

        // --------------------------------------------------------------------------------
        // Try to rename again to the same name - should be no changes
        renameResult = SchemaHelpers.renameQueues(dataSource, queue) { _ -> queue.name + newQueueSuffix }
        assertEquals(0, renameResult.failedStatements)
        assertTrue(renameResult.schema.isEmpty) // because queue is already renamed

        // Nothing should change - old table doesn't exist, new table still exists
        assertFalse(tableExists(queue.dbTableName))
        assertTrue(tableExists(queue.dbTableName + newQueueSuffix))
    }

    @Test
    fun testRename_With_DLQ_And_Archive() {
        val queue = Queue(
            name = "test_queue",
            databaseDataType = PredefinedDataTypes.String,
            options = QueueOptions(
                dlqOptions = DlqOptions.DEFAULT,
                archiveQueueOptions = ArchiveQueueOptions.DEFAULT
            )
        )
        val dlq = requireNotNull(queue.deadLetterQueue)
        val archive = requireNotNull(queue.archiveQueue)

        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        // Before renaming - all tables should exist
        assertTrue(tableExists(queue.dbTableName))
        assertTrue(tableExists(dlq.dbTableName))
        assertTrue(tableExists(archive.dbTableName))

        // Ok, try to rename
        val newName = "renamed_queue"
        val renameResult = SchemaHelpers.renameQueues(dataSource, queue) { newName }
        assertEquals(0, renameResult.failedStatements)

        // Old tables gone
        assertFalse(tableExists(queue.dbTableName))
        assertFalse(tableExists(dlq.dbTableName))
        assertFalse(tableExists(archive.dbTableName))

        // New tables exist
        val newMainTable = QueueHelpers.generateQueueDbName(newName)
        val newDlqTable = QueueHelpers.generateQueueDbName(newName + Const.DLQ_TABLE_NAME_SUFFIX)
        val newArcTable = QueueHelpers.generateQueueDbName(newName + Const.ARCHIVE_TABLE_NAME_SUFFIX)
        assertTrue(tableExists(newMainTable))
        assertTrue(tableExists(newDlqTable))
        assertTrue(tableExists(newArcTable))

        // Rename again — should be no-op
        val renameAgain = SchemaHelpers.renameQueues(dataSource, queue) { newName }
        assertEquals(0, renameAgain.failedStatements)
        assertTrue(renameAgain.schema.isEmpty)
    }

    @Test
    fun testRename_With_PutFunction() {
        val queue = Queue.builder("put_queue", PredefinedDataTypes.String)
            .options(QueueOptions.builder().enableSqlPutFunction().build())
            .build()

        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        // Before renaming - table and its put function exist
        assertTrue(tableExists(queue.dbTableName))
        assertTrue(functionExists("q_put_queue_put"))

        // --------------------------------------------------------------------------------
        // Rename: the table moves AND the put function follows it (dropped at old name, recreated at new)
        val newQueueSuffix = "_renamed"
        var renameResult = SchemaHelpers.renameQueues(dataSource, queue) { _ -> queue.name + newQueueSuffix }
        assertEquals(0, renameResult.failedStatements)

        assertFalse(tableExists(queue.dbTableName))
        assertTrue(tableExists(queue.dbTableName + newQueueSuffix))
        assertFalse(functionExists("q_put_queue_put"))
        assertTrue(functionExists("q_put_queue_renamed_put"))

        // --------------------------------------------------------------------------------
        // Rename again to the same name - should be no changes
        renameResult = SchemaHelpers.renameQueues(dataSource, queue) { _ -> queue.name + newQueueSuffix }
        assertEquals(0, renameResult.failedStatements)
        assertTrue(renameResult.schema.isEmpty)
    }


    @Test
    fun testRename_RenamesIndexes() {
        val search = MetaField.ofInt("search", FieldOption.SEARCH)
        val strict = MetaField.ofInt("strict", FieldOption.ALL_LIVE_UNIQUE)
        val pending = MetaField.ofInt("pending", FieldOption.UNTOUCHED_UNIQUE)
        // The name of its index is too long, so there is a hash of the table name in it
        val long = MetaField.ofInt("long_" + "x".repeat(40), FieldOption.ALL_LIVE_UNIQUE)
        val options = QueueOptions(dlqOptions = DlqOptions.DEFAULT, archiveQueueOptions = ArchiveQueueOptions.DEFAULT)
        val metadata = Metadata.of(search, strict, pending, long)
        val queue = Queue("test_queue", PredefinedDataTypes.String, options, metadata)
        val renamed = Queue("renamed_queue", PredefinedDataTypes.String, options, metadata)
        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        assertEquals(0, SchemaHelpers.renameQueues(dataSource, queue) { renamed.name }.failedStatements)

        // The renamed queue has everything it needs, and the old name is free for a new queue
        assertTrue(SchemaHelpers.generateCreateOrUpdateStatements(dataSource, renamed).values.all { it.isEmpty })
        assertEquals(0, SchemaHelpers.createOrUpdateQueues(dataSource, queue).failedStatements)
        assertTrue(SchemaHelpers.generateCreateOrUpdateStatements(dataSource, queue).values.all { it.isEmpty })
        listOf(queue, renamed).forEach { assertDeduplicates(it, strict) }
    }

    @Test
    fun testRename_LongNames() {
        val options = QueueOptions(dlqOptions = DlqOptions.DEFAULT, archiveQueueOptions = ArchiveQueueOptions.DEFAULT)
        val queue = Queue("test_queue", PredefinedDataTypes.String, options)
        val longName = "x".repeat(Const.QUEUE_NAME_MAX_LENGTH - Const.DLQ_TABLE_NAME_SUFFIX.length)
        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        assertEquals(0, SchemaHelpers.renameQueues(dataSource, queue) { longName }.failedStatements)

        assertTrue(tableExists(QueueHelpers.generateQueueDbName(longName)))
        assertTrue(tableExists(QueueHelpers.generateQueueDbName(longName + Const.DLQ_TABLE_NAME_SUFFIX)))
        val longQueue = Queue(longName, PredefinedDataTypes.String, options)
        assertEquals(0, SchemaHelpers.createOrUpdateQueues(dataSource, longQueue).failedStatements)
    }

    @Test
    fun testCreateOrUpdate_RepairsInvalidIndex() {
        val field = MetaField.ofInt("field", FieldOption.ALL_LIVE_UNIQUE)
        val queue = Queue.of("test_queue", PredefinedDataTypes.String, Metadata.of(field))
        createInvalidIndex(queue, field)

        // While the duplicates are there, every run fails, and says so
        val failed = SchemaHelpers.createOrUpdateQueues(dataSource, queue)
        assertEquals(1, failed.failedStatements)
        assertEquals(1, failed.failedIndexStatements.size)

        dataSource.useStatement { it.execute("delete from ${queue.dbTableName}") }
        assertEquals(0, SchemaHelpers.createOrUpdateQueues(dataSource, queue).failedStatements)

        assertTrue(SchemaHelpers.generateCreateOrUpdateStatements(dataSource, queue).values.all { it.isEmpty })
        assertDeduplicates(queue, field)
    }

    @Test
    fun testCreateOrUpdate_DoesNotTouchIndexBeingBuilt() {
        val field = MetaField.ofInt("field", FieldOption.ALL_LIVE_UNIQUE)
        val queue = Queue.of("test_queue", PredefinedDataTypes.String, Metadata.of(field))
        createInvalidIndex(queue, field)

        dataSource.inTransaction { connection ->
            // The lock that "create index concurrently" of another instance holds until the index is ready
            connection.useStatement { it.execute("lock table ${queue.dbTableName} in share update exclusive mode") }

            assertTrue(SchemaHelpers.generateCreateOrUpdateStatements(dataSource, queue).values.all { it.isEmpty })
        }

        // Nobody builds it anymore
        val schema = SchemaHelpers.generateCreateOrUpdateStatements(dataSource, queue).getValue(queue)
        assertEquals(2, schema.indexStatements.size, "${schema.indexStatements}")
    }

    @Test
    fun testCreateOrUpdate_RepairsInvalidIndex_ManyInstancesAtOnce() {
        val field = MetaField.ofInt("field", FieldOption.ALL_LIVE_UNIQUE)
        val queue = Queue.of("test_queue", PredefinedDataTypes.String, Metadata.of(field))
        createInvalidIndex(queue, field)
        dataSource.useStatement { it.execute("delete from ${queue.dbTableName}") }

        (1..4)
            .map { CompletableFuture.supplyAsync { SchemaHelpers.createOrUpdateQueues(dataSource, queue) } }
            .map { it.get(1, TimeUnit.MINUTES) }
            .forEach { result -> assertEquals(0, result.failedStatements, "${result.failedIndexStatements}") }

        assertTrue(SchemaHelpers.generateCreateOrUpdateStatements(dataSource, queue).values.all { it.isEmpty })
        assertDeduplicates(queue, field)
    }

    @Test
    fun testCreateOrUpdate_NewQueue_ManyInstancesAtOnce() {
        val field = MetaField.ofInt("field", FieldOption.ALL_LIVE_UNIQUE)

        repeat(10) { index ->
            val queue = Queue.of("test_queue_$index", PredefinedDataTypes.String, Metadata.of(field))

            (1..4)
                .map { CompletableFuture.supplyAsync { SchemaHelpers.createOrUpdateQueues(dataSource, queue) } }
                .map { it.get(1, TimeUnit.MINUTES) }
                .forEach { result -> assertEquals(0, result.failedStatements, "$result") }

            assertTrue(SchemaHelpers.generateCreateOrUpdateStatements(dataSource, queue).values.all { it.isEmpty })
        }
    }

    @Test
    fun testCreateOrUpdate_IndexNameOfAnotherTable_IsReported() {
        // Both unique indexes are q_a_b_c_su
        val first = Queue.of("a", PredefinedDataTypes.String, Metadata.of(MetaField.ofInt("b_c", FieldOption.ALL_LIVE_UNIQUE)))
        val second = Queue.of("a_b", PredefinedDataTypes.String, Metadata.of(MetaField.ofInt("c", FieldOption.ALL_LIVE_UNIQUE)))

        // In one call, and then again, when the first queue has its index already
        repeat(2) {
            val result = SchemaHelpers.createOrUpdateQueues(dataSource, first, second)

            assertEquals(1, result.failedStatements)
            val failed = result.failedIndexStatements.single()
            assertTrue(failed.statement.contains(second.dbTableName + "("), failed.statement)
        }
    }

    @Test
    fun testDelete() {
        val queue = Queue.of("test_queue", PredefinedDataTypes.String)

        // Create queue before renaming
        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        // Direct database check that table exists
        assertTrue(tableExists(queue.dbTableName))

        // --------------------------------------------------------------------------------
        // Delete queue table
        var deleteResult = SchemaHelpers.deleteQueues(dataSource, queue)
        assertEquals(0, deleteResult.failedStatements)
        assertEquals(1, deleteResult.schema.tableStatements.size)

        // One more direct database check
        assertFalse(tableExists(queue.dbTableName))

        // --------------------------------------------------------------------------------
        // Try to delete again - should be no changes
        deleteResult = SchemaHelpers.deleteQueues(dataSource, queue)
        assertEquals(0, deleteResult.failedStatements)
        assertTrue(deleteResult.schema.isEmpty) // because queue table is already deleted

        // One more direct database check
        assertFalse(tableExists(queue.dbTableName))
    }

    @Test
    fun testDelete_With_DLQ_And_Archive() {
        val queue = Queue(
            name = "test_queue",
            databaseDataType = PredefinedDataTypes.String,
            options = QueueOptions(
                dlqOptions = DlqOptions.DEFAULT,
                archiveQueueOptions = ArchiveQueueOptions.DEFAULT
            )
        )
        val dlq = requireNotNull(queue.deadLetterQueue)
        val archive = requireNotNull(queue.archiveQueue)

        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        // Before deleting - all tables should exist
        assertTrue(tableExists(queue.dbTableName))
        assertTrue(tableExists(dlq.dbTableName))
        assertTrue(tableExists(archive.dbTableName))

        // Ok, try to delete
        val deleteResult = SchemaHelpers.deleteQueues(dataSource, queue)
        assertEquals(0, deleteResult.failedStatements)

        // All tables should be gone
        assertFalse(tableExists(queue.dbTableName))
        assertFalse(tableExists(dlq.dbTableName))
        assertFalse(tableExists(archive.dbTableName))

        // Delete again — should be no-op
        val deleteAgain = SchemaHelpers.deleteQueues(dataSource, queue)
        assertEquals(0, deleteAgain.failedStatements)
        assertTrue(deleteAgain.schema.isEmpty)
    }

    @Test
    fun testDelete_With_PutFunction() {
        val queue = Queue.builder("put_queue", PredefinedDataTypes.String)
            .options(QueueOptions.builder().enableSqlPutFunction().build())
            .build()

        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        // Before deleting - table and its put function exist
        assertTrue(tableExists(queue.dbTableName))
        assertTrue(functionExists("q_put_queue_put"))

        // --------------------------------------------------------------------------------
        // Delete: the table and its put function are both gone
        var deleteResult = SchemaHelpers.deleteQueues(dataSource, queue)
        assertEquals(0, deleteResult.failedStatements)
        assertFalse(tableExists(queue.dbTableName))
        assertFalse(functionExists("q_put_queue_put"))

        // --------------------------------------------------------------------------------
        // Delete again - should be no changes
        deleteResult = SchemaHelpers.deleteQueues(dataSource, queue)
        assertEquals(0, deleteResult.failedStatements)
        assertTrue(deleteResult.schema.isEmpty)
    }

    @Test
    fun testCreateOrUpdate_DisablePutFunction_DropsIt() {
        val name = "put_queue"

        // Enabled: createOrUpdate creates the put function
        SchemaHelpers.createOrUpdateQueues(
            dataSource,
            Queue.builder(name, PredefinedDataTypes.String)
                .options(QueueOptions.builder().enableSqlPutFunction().build())
                .build()
        )
        assertTrue(functionExists("q_put_queue_put"))

        // Disabled: a subsequent createOrUpdate drops it
        SchemaHelpers.createOrUpdateQueues(dataSource, Queue.of(name, PredefinedDataTypes.String))
        assertFalse(functionExists("q_put_queue_put"))
    }

    @Test
    fun testCreateOrUpdate_StandaloneDatabase() {
        val queue = Queue.of("test_queue", PredefinedDataTypes.String)

        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        // No q__node: only the cluster setup creates it. The ids come from the first bucket
        assertFalse(tableExists(IdSchema.NODE_TABLE_NAME))
        assertEquals(Node.MIN_BUCKET, bucketOfNewMessage(queue))
    }

    @Test
    fun testCreateOrUpdate_BucketFromNodeTable() {
        val queue = Queue.of("test_queue", PredefinedDataTypes.String)
        IdSchema.createAndInitIdTable(dataSource, NodeId("node-01"), identifierBucket = 5)

        SchemaHelpers.createOrUpdateQueues(dataSource, queue)

        assertEquals(5, bucketOfNewMessage(queue))
    }

    @Test
    fun testCreateOrUpdate_NodeTableWithoutRow_NothingCreated() {
        val queue = Queue.of("test_queue", PredefinedDataTypes.String)
        IdSchema.createAndInitIdTable(dataSource, NodeId("node-01"), identifierBucket = 5)
        dataSource.useStatement { statement -> statement.execute("delete from ${IdSchema.NODE_TABLE_NAME}") }

        val exception = assertThrows<IllegalStateException> {
            SchemaHelpers.createOrUpdateQueues(dataSource, queue)
        }

        assertEquals(
            "Table q__node has no active row, so the id range of the queue tables is unknown. Drop q__node. " +
                "On a cluster node, then initialize the cluster again, with the node's old id on its line",
            exception.message
        )
        assertFalse(tableExists(queue.dbTableName))
    }


    @Test
    fun testGenerateSchema_CheckDurationBiggerThanMaxInt() {
        val duration = Duration.ofHours(24 * 365 * 1000) // approx. 1000 years

        val queue = Queue.builder("big_delay", PredefinedDataTypes.String)
            .options(QueueOptions(defaultDelay = duration, defaultVisibilityTimeout = duration))
            .build()

        SchemaHelpers.createOrUpdateQueues(dataSource, queue)
    }

    @Test
    fun testExecuteSchemaStatements() {
        val statements = 1000
        // just 3 and 5 random numbers, it doesn't matter which ones
        val tableFailedIndexes = listOf(111, 222, 333)
        val indexFailedIndexes = listOf(234, 345, 456, 567, 678)

        val tableStatementsWithOneFailed = (1..statements).map { index ->
            if (index in tableFailedIndexes) {
                "INVALID SQL STATEMENT;"
            } else {
                "CREATE TABLE test_table_$index (id INT);"
            }
        }
        val indexStatementsWithFiveFailed = (1..statements).map { index ->
            if (index in indexFailedIndexes) {
                "INVALID SQL STATEMENT;"
            } else {
                "CREATE INDEX CONCURRENTLY index_test_table_$index ON test_table_1(id);"
            }
        }

        // Pre-check - database should be empty
        val tablesSql = "select count(*) from information_schema.tables where table_schema='public'"
        val indexesSql = "select count(*) from pg_indexes where schemaname='public'"
        assertEquals(0, dataSource.readInt(tablesSql))
        assertEquals(0, dataSource.readInt(indexesSql))

        // ------------------------------------------------------------------------------------
        // Execute statements with one invalid
        val schema = Schema(tableStatementsWithOneFailed, indexStatementsWithFiveFailed)
        val schemaResult = SchemaHelpers.executeSchemaStatements(dataSource, schema)

        assertSame(schema, schemaResult.schema)
        assertEquals(tableFailedIndexes.size + indexFailedIndexes.size, schemaResult.failedStatements)
        assertEquals(tableFailedIndexes.size, schemaResult.failedTableStatements.size)
        assertEquals(indexFailedIndexes.size, schemaResult.failedIndexStatements.size)
        // Direct database checks - all valid tables should be created
        assertEquals(statements - tableFailedIndexes.size, dataSource.readInt(tablesSql))
        assertEquals(statements - indexFailedIndexes.size, dataSource.readInt(indexesSql))
    }

    // ---- Helpers ----

    // The bucket that the id of a new message comes from: the high bits of the id
    private fun bucketOfNewMessage(queue: Queue<String>): Int {
        val sent = DatabaseProducer(dataSource).send(queue, "message").onlySuccessful().single()
        return (sent.id.localId shr Node.BITS_TO_HOLD_ID_VALUE).toInt()
    }

    private fun tableExists(tableName: String): Boolean {
        val query = """select count(*)
            from information_schema.tables
            where table_schema='public' and table_name='$tableName'
        """
        return dataSource.readInt(query) == 1
    }

    // The unique index of the field is there, but invalid, because the table has two equal messages
    private fun createInvalidIndex(queue: Queue<String>, field: MetaField<Int>) {
        val plainField = field.withOption(FieldOption.NONE)
        val plainQueue = Queue.of(queue.name, queue.databaseDataType, Metadata.of(plainField))
        SchemaHelpers.createOrUpdateQueues(dataSource, plainQueue)
        repeat(2) {
            DatabaseProducer(dataSource)
                .send(plainQueue, SendMessage("data", MetaValues.of(plainField.value(1))))
                .throwExceptionIfAny()
        }

        assertEquals(1, SchemaHelpers.createOrUpdateQueues(dataSource, queue).failedStatements)
        assertEquals(1, dataSource.readInt("select count(*) from pg_index where not indisvalid"))
    }

    private fun assertDeduplicates(queue: Queue<String>, field: MetaField<Int>) {
        val message = SendMessage("data", MetaValues.of(field.value(1)))
        val failedMessages = (1..2).map { DatabaseProducer(dataSource).send(queue, message).failedMessages }
        assertEquals(listOf(0, 1), failedMessages, "queue=${queue.name}")
    }

    private fun functionExists(functionName: String): Boolean {
        val query = """select count(*)
            from pg_proc p join pg_namespace n on n.oid = p.pronamespace
            where n.nspname='public' and p.proname='$functionName'
        """
        return dataSource.readInt(query) == 1
    }

    private fun createRandomQueue(number: Int): Queue<*> {
        val first = MetaField.ofInt("first", FieldOption.SEARCH)
        val second = MetaField.ofLong("second", FieldOption.ALL_LIVE_UNIQUE)
        val third = MetaField.ofString("third", FieldOption.UNTOUCHED_UNIQUE)
        val fourth = MetaField.ofBoolean("fourth")

        val databaseType = when (Random.nextInt(4)) {
            0 -> PredefinedDataTypes.String
            1 -> PredefinedDataTypes.ByteArray
            2 -> PredefinedDataTypes.Long
            3 -> PredefinedDataTypes.Int
            else -> fail("Unexpected number of data types")
        }

        return Queue.builder("test_queue_$number", databaseType)
            .metadata(Metadata.of(first, second, third, fourth))
            .build()
    }
}
