package com.example.outboxlab.application.service

import com.example.outboxlab.application.port.`in`.DispatchOutbox
import com.example.outboxlab.application.port.`in`.DispatchResult
import com.example.outboxlab.application.port.out.MessageQueue
import com.example.outboxlab.application.port.out.OutboxClaims
import com.example.outboxlab.application.port.out.OutboxEvent
import com.example.outboxlab.application.port.out.QueueMessage
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

/**
 * Dispatcher core, claim model (a) (ADR-0003): lock → send → mark → commit, all in one
 * transaction, so the DB connection is held for the whole send.
 *
 * Failure semantics:
 * - A failed *send* is caught here, so the transaction still commits: events already sent in
 *   this batch stay `PUBLISHED`, the failed one stays `PENDING`. The batch stops at the first
 *   failure — retry policy, attempts and backoff come in Phase 4.
 * - A failed *mark* or *commit* propagates and rolls back the whole batch: everything sent in
 *   it stays `PENDING` and will be sent again (F5). At-least-once, by design.
 */
@Service
class OutboxDispatcher(
    private val outbox: OutboxClaims,
    private val queue: MessageQueue,
) : DispatchOutbox {

    private val log = LoggerFactory.getLogger(javaClass)

    @Transactional
    override fun dispatchBatch(limit: Int): DispatchResult {
        val claimed = outbox.claimBatch(limit)
        if (claimed.isEmpty()) return DispatchResult.EMPTY
        var published = 0
        for (event in claimed) {
            if (!send(event)) return DispatchResult(claimed.size, published, failed = 1)
            outbox.markPublished(event.id)
            published++
        }
        return DispatchResult(claimed.size, published, failed = 0)
    }

    @Transactional
    override fun dispatchOne(eventId: UUID): Boolean {
        val event = outbox.claimOne(eventId) ?: return false
        if (!send(event)) return false
        outbox.markPublished(event.id)
        return true
    }

    private fun send(event: OutboxEvent): Boolean =
        try {
            queue.publish(
                QueueMessage(event.id, event.aggregateId, event.aggregateVersion, event.eventType, event.payload),
            )
            true
        } catch (e: Exception) {
            // Ambiguous: the queue may have stored it anyway (ACK_LOST). Leaving the row
            // PENDING means it will be re-sent — a possible duplicate, never a loss.
            log.warn("Send failed for outbox event {} ({} v{}): {}", event.id, event.aggregateId, event.aggregateVersion, e.toString())
            false
        }
}
