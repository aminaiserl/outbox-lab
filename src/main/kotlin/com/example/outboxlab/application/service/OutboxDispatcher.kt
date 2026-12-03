package com.example.outboxlab.application.service

import com.example.outboxlab.application.port.`in`.DispatchOutbox
import com.example.outboxlab.application.port.`in`.DispatchResult
import com.example.outboxlab.application.port.out.MessageQueue
import com.example.outboxlab.application.port.out.OutboxClaims
import com.example.outboxlab.application.port.out.OutboxEvent
import com.example.outboxlab.application.port.out.QueueMessage
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

/**
 * Dispatcher core, claim model (a) (ADR-0003): lock → send → mark → commit, all in one
 * transaction, so the DB connection is held for the whole send.
 *
 * A claim is always its own transaction (REQUIRES_NEW), never part of a caller's. This matters
 * for the S2 after-commit listener: there the business transaction has committed but is still
 * bound to the thread. Joining it puts the claim outside any controlled transaction — lost or
 * committed by accident, depending on the pool's autocommit setting (ADR-0004, finding).
 *
 * Failure semantics:
 * - A failed *send* is caught here and recorded on the row (attempts, backoff, eventually
 *   DEAD — ADR-0006); the transaction still commits. The batch carries on with the next
 *   event: it holds at most one event per aggregate, so nothing can overtake its predecessor.
 * - A failed *mark* or *commit* propagates and rolls back the whole batch: everything sent in
 *   it stays `PENDING` and will be sent again (F5). At-least-once, by design.
 *
 * Successful sends are marked together, in one statement at the end of the batch (Phase 7,
 * findings #1): same transaction, so the same all-or-nothing outcome as marking one by one,
 * but one round trip instead of N.
 */
@Service
@ConditionalOnProperty(name = ["outbox.dispatch.claim-model"], havingValue = "lock", matchIfMissing = true)
class OutboxDispatcher(
    private val outbox: OutboxClaims,
    private val queue: MessageQueue,
    private val retry: RetryPolicy,
    private val props: DispatchProperties = DispatchProperties(),
) : DispatchOutbox {

    private val log = LoggerFactory.getLogger(javaClass)

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    override fun dispatchBatch(limit: Int): DispatchResult {
        val claimed = outbox.claimBatch(limit)
        if (claimed.isEmpty()) return DispatchResult.EMPTY
        val sent = claimed.filter { attempt(it, markNow = !props.batchMark) }
        if (props.batchMark && sent.isNotEmpty()) outbox.markPublished(sent.map { it.id })
        return DispatchResult(claimed.size, sent.size, failed = claimed.size - sent.size)
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    override fun dispatchOne(eventId: UUID): Boolean {
        val event = outbox.claimOne(eventId) ?: return false
        return attempt(event, markNow = true)
    }

    /**
     * Sends one claimed event; marks it PUBLISHED if [markNow] (else the caller marks the batch),
     * records a failure on its row. True if sent.
     */
    private fun attempt(event: OutboxEvent, markNow: Boolean): Boolean {
        val error = send(event) ?: run {
            if (markNow) outbox.markPublished(event.id)
            return true
        }
        val attempts = event.attempts + 1
        val message = error.toString().take(MAX_ERROR_LENGTH)
        if (retry.isExhausted(attempts)) {
            log.error("Outbox event {} ({} v{}) is DEAD after {} attempts: {}", event.id, event.aggregateId, event.aggregateVersion, attempts, message)
            outbox.markDead(event.id, attempts, message)
        } else {
            val delay = retry.delayAfter(attempts)
            // Ambiguous failure: the queue may have stored it anyway (ACK_LOST). Retrying means
            // a possible duplicate, never a loss.
            log.warn("Send failed for outbox event {} ({} v{}), attempt {}, retry in {}: {}", event.id, event.aggregateId, event.aggregateVersion, attempts, delay, message)
            outbox.markFailed(event.id, attempts, delay, message)
        }
        return false
    }

    /** Null on success, the failure otherwise. Only queue failures are caught — DB failures must roll back. */
    private fun send(event: OutboxEvent): Exception? =
        try {
            queue.publish(
                QueueMessage(event.id, event.aggregateId, event.aggregateVersion, event.eventType, event.payload),
            )
            null
        } catch (e: Exception) {
            e
        }

    private companion object {
        const val MAX_ERROR_LENGTH = 1000
    }
}
