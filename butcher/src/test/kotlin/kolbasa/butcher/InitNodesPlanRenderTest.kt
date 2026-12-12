package kolbasa.butcher

import kolbasa.cluster.admin.InitNodesPlan
import kolbasa.cluster.admin.NewNode
import kolbasa.schema.NodeId
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class InitNodesPlanRenderTest {

    private val n1 = NodeId("node-01")
    private val n2 = NodeId("node-02")
    private val n3 = NodeId("node-03")

    @Test
    fun testNothingToDo() {
        val plan = InitNodesPlan(newNodes = emptyList(), initializedNodes = listOf(n1, n2), nonEmptyNodes = emptyList())

        assertEquals("Every node has its id already", plan.render().renderToText())
    }

    @Test
    fun testNewNodes() {
        val plan = InitNodesPlan(
            newNodes = listOf(NewNode(n2, 1, hasMessages = false), NewNode(n3, 2, hasMessages = false)),
            initializedNodes = listOf(n1),
            nonEmptyNodes = emptyList()
        )

        val expected = listOf(
            "node-02: gets its id, with bucket 1",
            "node-03: gets its id, with bucket 2",
            "node-01: has its id already",
        )
        assertEquals(expected, plan.render().renderToText().lines())
    }

    @Test
    fun testNonEmptyNode() {
        val plan = InitNodesPlan(
            newNodes = listOf(NewNode(n1, 0, hasMessages = false), NewNode(n2, 1, hasMessages = true)),
            initializedNodes = emptyList(),
            nonEmptyNodes = listOf(n2)
        )

        val text = plan.render().renderToText(width = 400)
        assertTrue(text.contains("node-02 is not empty: its queues hold messages. Other nodes will own some or all"), text)
        assertTrue(text.contains("The messages of those shards on node-02 will never be read, see"), text)
        assertTrue(!text.contains("alone first"), text)
        assertTrue(!text.contains("has its id already"), text)
    }
}
