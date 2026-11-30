package com.example.outboxlab.application.port.out

import java.util.UUID

/** The queue SPI (ADR-0002). */
interface MessageQueue {
    /**
     * Returns normally ONLY if the queue has accepted the message.
     * Throws otherwise — but an exception does NOT prove the message
     * was not stored (the acknowledgement may have been lost).
     */
    fun publish(message: QueueMessage)
}

/**
 * [eventId] is the outbox row id. It is carried on the wire so consumers can deduplicate:
 * delivery is at-least-once (ADR-0003).
 */
data class QueueMessage(
    val eventId: UUID,
    val aggregateId: UUID,
    val aggregateVersion: Long,
    val eventType: String,
    val payload: String,
)
