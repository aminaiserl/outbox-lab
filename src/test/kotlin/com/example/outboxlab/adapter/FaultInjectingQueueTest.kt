package com.example.outboxlab.adapter

import com.example.outboxlab.adapter.out.queue.AcknowledgementLostException
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue.Fault
import com.example.outboxlab.adapter.out.queue.InMemoryMessageQueue
import com.example.outboxlab.adapter.out.queue.MessageRejectedException
import com.example.outboxlab.adapter.out.queue.QueueUnavailableException
import com.example.outboxlab.application.port.out.QueueMessage
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull
import kotlin.test.assertTrue

class FaultInjectingQueueTest {

    private val inner = InMemoryMessageQueue()
    private val queue = FaultInjectingQueue(inner)

    private fun message(version: Long = 1) = QueueMessage(UUID.randomUUID(), UUID.randomUUID(), version, "T", "{}")

    private fun stored() = generateSequence { inner.poll(Duration.ZERO) }.toList()

    @Test
    fun `without faults it passes through`() {
        val m = message()
        queue.publish(m)
        assertEquals(listOf(m), stored())
    }

    @Test
    fun `UNAVAILABLE throws and stores nothing`() {
        queue.inject(Fault.Unavailable)
        assertFailsWith<QueueUnavailableException> { queue.publish(message()) }
        assertTrue(stored().isEmpty())
    }

    @Test
    fun `ACK_LOST stores, then throws`() {
        queue.inject(Fault.AckLost)
        val m = message()
        assertFailsWith<AcknowledgementLostException> { queue.publish(m) }
        assertEquals(listOf(m), stored())
    }

    @Test
    fun `REJECT throws and stores nothing`() {
        queue.inject(Fault.Reject)
        assertFailsWith<MessageRejectedException> { queue.publish(message()) }
        assertNull(inner.poll(Duration.ZERO))
    }

    @Test
    fun `SLOW delays, then stores`() {
        queue.inject(Fault.Slow(50))
        val started = System.nanoTime()
        queue.publish(message())
        assertTrue(Duration.ofNanos(System.nanoTime() - started) >= Duration.ofMillis(50))
        assertEquals(1, stored().size)
    }

    @Test
    fun `a limited fault expires, a filtered fault only hits matching messages`() {
        queue.inject(Fault.Unavailable, times = 1)
        assertFailsWith<QueueUnavailableException> { queue.publish(message()) }
        queue.publish(message())

        queue.inject(Fault.Reject) { it.aggregateVersion == 2L }
        queue.publish(message(version = 1))
        assertFailsWith<MessageRejectedException> { queue.publish(message(version = 2)) }

        queue.clear()
        queue.publish(message(version = 2))
        assertEquals(3, stored().size)
    }
}
