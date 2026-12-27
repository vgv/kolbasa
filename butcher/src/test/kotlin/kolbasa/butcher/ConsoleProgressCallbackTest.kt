package kolbasa.butcher

import com.github.ajalt.mordant.rendering.AnsiLevel
import com.github.ajalt.mordant.terminal.Terminal
import com.github.ajalt.mordant.terminal.TerminalRecorder
import kolbasa.cluster.admin.MoveBatchResult
import kolbasa.cluster.admin.ShardDiff
import kolbasa.cluster.admin.ShardOwnership
import kolbasa.producer.Id
import kolbasa.producer.ShardId
import kolbasa.schema.NodeId
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

/**
 * How migration progress reads when nobody is watching a terminal
 *
 * This is the piped case – `butcher move-data | grep …`, a CI log – and it is the one worth pinning down,
 * because mordant renders an animation only on an interactive terminal: without the plain-line fallback a
 * redirected run would print no progress at all.
 */
class ConsoleProgressCallbackTest {

    private val recorder = TerminalRecorder(ansiLevel = AnsiLevel.NONE, width = 120)
    private val terminal = Terminal(terminalInterface = recorder)
    private val callback = ConsoleProgressCallback(terminal)

    private val from = NodeId("node-01")
    private val to = NodeId("node-02")

    @Test
    fun testNonInteractiveTerminalIsNotInteractive() {
        // The premise of everything below: with this false, mordant draws no animation at all
        assertEquals(false, terminal.terminalInfo.interactive)
    }

    @Test
    fun testBatchLineCarriesAllThreeNumbers() {
        callback.tableMoveProgress("q_orders", from, to, batch(1_000, 10_000L, 10_200_200L))

        // Grouped digits: the interesting part of 10200200 is how many digits it has
        assertTrue(
            recorder.stdout().contains("q_orders: moved 1,000 rows, table: 10,000 rows, total: 10,200,200 rows"),
            recorder.stdout()
        )
    }

    @Test
    fun testProgressCarriesNoAnsiCodes() {
        callback.tableMoveProgress("q_orders", from, to, batch(1_000, 1_000L, 1_000L))

        // Nothing here may reach grep as an escape sequence or as a line that never ends
        assertTrue(!recorder.stdout().contains('\u001B'), recorder.stdout())
        assertTrue(!recorder.stdout().contains('\r'), recorder.stdout())
        assertTrue(recorder.stdout().endsWith("\n"), recorder.stdout())
    }

    @Test
    fun testEveryBatchIsPrintedWhenThereIsNoTerminalToRewrite() {
        repeat(50) { callback.tableMoveProgress("q_orders", from, to, batch(1_000, (it + 1) * 1_000L, (it + 1) * 1_000L)) }

        // A redirected run gets one line per batch. That is 10 000 lines for a 10M-row queue, which is the
        // reason this used to be throttled - see the class KDoc, which still describes a throttle
        assertEquals(50, recorder.stdout().lines().count { it.startsWith("q_orders:") }, recorder.stdout())
    }

    @Test
    fun testAHandDrivenMigrationStillPrintsEveryShard() {
        callback.prepareFinished(shards(0, 1), NodeId("node-02"), diffs(0, 1))

        val output = recorder.stdout()
        assertTrue(output.contains("Target node: node-02"), output)
        assertEquals(2, output.lines().count { it.contains("=>") }, output)
    }

    @Test
    fun testEveryTableGetsItsOwnSummary() {
        callback.tableMoveProgress("q_orders", from, to, batch(1_000, 1_000L, 1_000L))
        callback.tableMoveFinished("q_orders", from, to, 10_000L)
        callback.tableMoveProgress("q_payments", from, to, batch(1_000, 1_000L, 11_000L))
        callback.tableMoveFinished("q_payments", from, to, 10_000L)

        val summaries = recorder.stdout().lines().filter { it.contains("finished, migrated rows") }
        assertEquals(2, summaries.size, recorder.stdout())
        summaries.forEach { assertTrue(it.contains("10,000"), it) }
    }

    @Test
    fun testNewIdsAndDroppedDuplicates() {
        val newIds = mapOf(id(1, 17) to id(501, 17), id(2, 18) to id(502, 18))
        val firstBatch = batch(1_000, 1_000L, 1_000L).copy(newIds = newIds)
        val secondBatch = batch(999, 1_999L, 1_999L).copy(droppedDuplicates = listOf(id(3, 17)))

        callback.tableMoveStarted("q_orders", from, to)
        callback.tableMoveProgress("q_orders", from, to, firstBatch)
        callback.tableMoveProgress("q_orders", from, to, secondBatch)
        callback.tableMoveFinished("q_orders", from, to, 1_999L)

        val expected = listOf(
            "Move table 'q_orders' from node-01 to node-02",
            "q_orders: moved 1,000 rows, table: 1,000 rows, total: 1,000 rows",
            "q_orders: message 1/17 from node-01 got a new id on node-02: 501/17",
            "q_orders: message 2/18 from node-01 got a new id on node-02: 502/18",
            "q_orders: moved 999 rows, table: 1,999 rows, total: 1,999 rows",
            "q_orders: message 3/17 from node-01 dropped as a duplicate of a message on node-02",
            "Move table 'q_orders' from node-01 to node-02 finished, migrated rows: 1,999",
            "q_orders: 2 message(s) got a new id, 1 duplicate(s) dropped"
        )
        assertEquals(expected, recorder.stdout().trimEnd().lines())
    }

    @Test
    fun testNewIdsAreCountedForEveryTableSeparately() {
        val batchWithNewId = batch(1, 1L, 1L).copy(newIds = mapOf(id(1, 17) to id(501, 17)))

        callback.tableMoveProgress("q_orders", from, to, batchWithNewId)
        callback.tableMoveFinished("q_orders", from, to, 1L)
        callback.tableMoveProgress("q_payments", from, to, batch(1, 1L, 2L))
        callback.tableMoveFinished("q_payments", from, to, 1L)

        val output = recorder.stdout()
        assertTrue(output.contains("q_orders: 1 message(s) got a new id, 0 duplicate(s) dropped"), output)
        // Nothing to say about a table without them
        assertEquals(1, output.lines().count { it.contains("duplicate(s) dropped") }, output)
    }

    private fun id(localId: Long, shard: Int): Id = Id(localId, ShardId.of(shard))

    private fun shards(vararg numbers: Int): List<ShardId> = numbers.map(ShardId::of)

    /**
     * A batch that moved every row it took
     */
    private fun batch(rowsMoved: Int, tableRowsMoved: Long, totalRowsMoved: Long) = MoveBatchResult(
        rowsMoved = rowsMoved,
        newIds = emptyMap(),
        droppedDuplicates = emptyList(),
        tableRowsMoved = tableRowsMoved,
        totalRowsMoved = totalRowsMoved
    )

    /**
     * One `stable on node-01 => migrating to node-02` diff per shard
     */
    private fun diffs(vararg numbers: Int): List<ShardDiff> = numbers.map { shard ->
        ShardDiff(
            originalShard = ShardOwnership.Stable(ShardId.of(shard), NodeId("node-01")),
            updatedShard = ShardOwnership.Migrating(ShardId.of(shard), NodeId("node-02"))
        )
    }

}
