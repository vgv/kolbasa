package kolbasa.butcher

import kolbasa.cluster.admin.MisplacedMessagesResult
import kolbasa.schema.NodeId
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class MisplacedMessagesResultRenderTest {

    @Test
    fun testClean() {
        assertEquals(
            "Misplaced messages: every message is on the node of its shard",
            MisplacedMessagesResult(emptyMap(), emptyMap()).render().renderToText()
        )
    }

    @Test
    fun testBothKinds() {
        val result = MisplacedMessagesResult(
            notMovedYet = mapOf(
                NodeId("node-01") to mapOf("q_orders" to 999L, "q_refunds" to MisplacedMessagesResult.MAX_COUNT)
            ),
            onWrongNode = mapOf(NodeId("node-03") to mapOf("q_payments" to 3L))
        )

        val text = result.render().renderToText()

        assertTrue(text.contains("Misplaced messages: some messages are not on the node of their shard"), text)
        // Each kind has a table of its own, under its own line
        val notMovedYet = text.substringAfter("Not moved yet").substringBefore("On a wrong node")
        assertTrue(Regex("node-01 .*q_orders .* 999 ").containsMatchIn(notMovedYet), text)
        // There can be more than the library has counted
        assertTrue(Regex("node-01 .*q_refunds .* 1,000\\+ ").containsMatchIn(notMovedYet), text)
        val onWrongNode = text.substringAfter("On a wrong node")
        assertTrue(Regex("node-03 .*q_payments .* 3 ").containsMatchIn(onWrongNode), text)
    }

    @Test
    fun testOneKind_TheOtherIsNotShown() {
        val text = MisplacedMessagesResult(
            notMovedYet = emptyMap(),
            onWrongNode = mapOf(NodeId("node-03") to mapOf("q_payments" to 3L))
        ).render().renderToText()

        assertFalse(text.contains("Not moved yet"), text)
        assertTrue(text.contains("On a wrong node"), text)
    }
}
