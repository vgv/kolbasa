package kolbasa.butcher

import com.github.ajalt.mordant.rendering.AnsiLevel
import com.github.ajalt.mordant.terminal.Terminal
import com.github.ajalt.mordant.terminal.TerminalRecorder
import kolbasa.cluster.admin.MoveBatchResult
import kolbasa.cluster.admin.ShardDiff
import kolbasa.cluster.admin.ShardOwnership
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
