package com.example.outboxlab.adapter.out.queue

import com.example.outboxlab.application.port.out.MessageQueue
import com.example.outboxlab.application.port.out.QueueMessage
import org.springframework.stereotype.Component
import java.time.Duration
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

/**
 * The "broker": an unbounded FIFO that always accepts. Correct by construction, so every
 * anomaly the consumer sees originates on the dispatch side. Faults are added by wrapping it
 * (FaultInjectingQueue, Phase 4).
 */
@Component
class InMemoryMessageQueue : MessageQueue {

    private val messages = LinkedBlockingQueue<QueueMessage>()

    override fun publish(message: QueueMessage) {
        messages.put(message)
    }

    /** Consumer side. Returns null if nothing arrives within [timeout]. */
    fun poll(timeout: Duration): QueueMessage? = messages.poll(timeout.toMillis(), TimeUnit.MILLISECONDS)
}
