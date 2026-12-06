package kolbasa.spring.boot

import kolbasa.cluster.admin.ClusterAdmin
import kolbasa.producer.datasource.DatabaseProducer
import kolbasa.queue.PredefinedDataTypes
import kolbasa.queue.Queue
import kolbasa.schema.NodeId
import kolbasa.schema.SchemaHelpers
import kolbasa.test.AbstractPostgreSQLTest
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.test.context.runner.ApplicationContextRunner

class KolbasaClusterAutoInitTest : AbstractPostgreSQLTest() {

    // Unlike KolbasaClusterTest, nobody sets these nodes up before a test
    private val nodes by lazy { listOf(dataSourceFirstSchema, dataSourceSecondSchema) }

    private val contextRunner = ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(KolbasaAutoConfiguration::class.java))
        .withBean(KolbasaClusterSettings::class.java, { KolbasaClusterSettings(nodes, listOf(QUEUE)) })

    @Test
    fun testAutoInit_NewCluster() {
        contextRunner
            .withPropertyValues("kolbasa.cluster.auto-init.enabled=true")
            .run { context ->
                assertThat(context).hasNotFailed()

                // The nodes got their ids in the order of the list: another id would fail the plan
                val nodesById = mapOf(NodeId("node-0001") to dataSourceFirstSchema, NodeId("node-0002") to dataSourceSecondSchema)
                assertFalse(ClusterAdmin(nodesById).planInitCluster().hasChanges)
            }
    }

    @Test
    fun testAutoInit_OffByDefault() {
        contextRunner.run { context ->
            // Nobody has set the cluster up, so the first topology read fails
            assertThat(context).hasFailed()
            val rootCause = generateSequence(context.startupFailure) { it.cause }.last()
            assertTrue("Nodes without an id" in rootCause.message.orEmpty()) { "Unexpected failure: $rootCause" }
        }
    }

    @Test
    fun testAutoInit_NodeIdPrefix() {
        contextRunner
            .withPropertyValues("kolbasa.cluster.auto-init.enabled=true", "kolbasa.cluster.auto-init.node-id-prefix=db-")
            .run { context ->
                assertThat(context).hasNotFailed()

                val nodesById = mapOf(NodeId("db-0001") to dataSourceFirstSchema, NodeId("db-0002") to dataSourceSecondSchema)
                assertFalse(ClusterAdmin(nodesById).planInitCluster().hasChanges)
            }
    }

    @Test
    fun testAutoInit_KeepsExistingIds() {
        // An operator has set the cluster up, with ids of their own
        val nodesById = mapOf(NodeId("node-01") to dataSourceFirstSchema, NodeId("node-02") to dataSourceSecondSchema)
        ClusterAdmin(nodesById).initCluster()

        contextRunner
            .withPropertyValues("kolbasa.cluster.auto-init.enabled=true")
            .run { context ->
                assertThat(context).hasNotFailed()
                assertFalse(ClusterAdmin(nodesById).planInitCluster().hasChanges)
            }
    }

    @Test
    fun testAutoInit_NodeWithMessages_StartupFails() {
        // The second database was used without a cluster
        SchemaHelpers.createOrUpdateQueues(dataSourceSecondSchema, QUEUE)
        DatabaseProducer(dataSourceSecondSchema).send(QUEUE, "message").throwExceptionIfAny()

        contextRunner
            .withPropertyValues("kolbasa.cluster.auto-init.enabled=true")
            .run { context ->
                assertThat(context).hasFailed()
                val rootCause = generateSequence(context.startupFailure) { it.cause }.last()
                val message = rootCause.message.orEmpty()
                val expected = "These nodes are not empty, their queues hold messages: node-0002."
                assertTrue(expected in message) { "Unexpected: $message" }
            }

        // Nothing is written: both nodes are still new
        assertEquals(2, ClusterAdmin.planInitCluster(nodes).nodes.newNodes.size)
    }

    private companion object {
        val QUEUE = Queue.of("test", PredefinedDataTypes.String)
    }
}
