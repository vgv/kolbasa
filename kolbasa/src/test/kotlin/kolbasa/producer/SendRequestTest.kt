package kolbasa.producer

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test

class SendRequestTest {

    @Test
    fun testChunked() {
        val messages = (1..100).map { index ->
            SendMessage(index)
        }

        val sendRequest = SendRequest(messages, SendOptions())

        sendRequest.chunked(10).forEachIndexed { index, chunk ->
            assertSame(sendRequest.options, chunk.options)
            val expected = messages.subList(index * 10, (index + 1) * 10)
            assertEquals(expected, chunk.data)
        }
    }

    @Test
    fun testChunked_CheckOptimized() {
        val messages = (1..100).map { index ->
            SendMessage(index)
        }
        val sendOptions = SendOptions()

        val sendRequest = SendRequest(messages, sendOptions)

        // if chunkSize is bigger or equals to messages size - just return the same SendRequest
        val requestFromSequence = sendRequest.chunked(messages.size + 1).first()
        assertSame(sendRequest, requestFromSequence)
    }

    @Test
    fun testWithEffectiveShard() {
        val sendRequest = SendRequest((1..100).map { SendMessage(it) }, SendOptions(chunkSize = 10))

        val shardRequest = sendRequest.withEffectiveShard(ShardId.of(123))

        assertEquals(sendRequest, shardRequest)
        assertEquals(ShardId.of(123), shardRequest.effectiveShard)
        shardRequest.chunked(10).forEach { chunk -> assertEquals(ShardId.of(123), chunk.effectiveShard) }
        // The request of the caller stays as it was
        assertEquals(ShardId.MIN_SHARD_ID, sendRequest.effectiveShard)
    }
}
