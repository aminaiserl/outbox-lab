package com.example.outboxlab.application.service

import com.example.outboxlab.application.port.`in`.DispatchOutbox
import com.example.outboxlab.application.port.`in`.DispatchResult
import com.example.outboxlab.application.port.out.MessageQueue
import com.example.outboxlab.application.port.out.OutboxEvent
import com.example.outboxlab.application.port.out.OutboxLeases
import com.example.outboxlab.application.port.out.QueueMessage
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Service
import java.time.Duration
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong

/**
 * Dispatcher core, claim model (b) (ADR-0007): lease → commit → send → conditional mark.
 * Deliberately *not* transactional: each [OutboxLeases] call is its own short transaction, so
 * no connection is held while the queue is slow (the weakness of (a), E9).
 *
 * Every send gets a fresh lease token. If the lease has expired and someone else has taken
 * the row by the time we mark, our mark matches nothing: the event has been or will be sent
 * again by the new holder. That is counted ([leasesLost]), not an error — at-least-once.
 */
@Service
@ConditionalOnProperty(name = ["outbox.dispatch.claim-model"], havingValue = "lease")
class LeaseOutboxDispatcher(
    private val leases: OutboxLeases,
    private val queue: MessageQueue,
    private val retry: RetryPolicy,
    props: DispatchProperties,
) : DispatchOutbox {

    private val log = LoggerFactory.getLogger(javaClass)
    private val lease = Duration.ofMillis(props.leaseMs)
    private val leasesLost = AtomicLong()

    /** Writes after a send that found the lease taken over by another dispatcher (E9). */
    fun leasesLost(): Long = leasesLost.get()

    override fun dispatchBatch(limit: Int): DispatchResult {
        val token = UUID.randomUUID()
        val leased = leases.leaseBatch(limit, lease, token)
        if (leased.isEmpty()) return DispatchResult.EMPTY
        val sent = leased.filter { send(it, token) }
        if (sent.isNotEmpty()) {
            val marked = leases.markPublished(sent.map { it.id }, token)
            leasesLost.addAndGet((sent.size - marked).toLong())
        }
        return DispatchResult(leased.size, sent.size, failed = leased.size - sent.size)
    }

    override fun dispatchOne(eventId: UUID): Boolean {
        val token = UUID.randomUUID()
        val event = leases.leaseOne(eventId, lease, token) ?: return false
        if (!send(event, token)) return false
        if (leases.markPublished(listOf(event.id), token) == 0) leasesLost.incrementAndGet()
        return true
    }

    /** True if the queue accepted it. A failure is recorded on the row, if we still hold it. */
    private fun send(event: OutboxEvent, token: UUID): Boolean {
        val error = try {
            queue.publish(QueueMessage(event.id, event.aggregateId, event.aggregateVersion, event.eventType, event.payload))
            return true
        } catch (e: Exception) {
            e.toString().take(MAX_ERROR_LENGTH)
        }
        val attempts = event.attempts + 1
        val held = if (retry.isExhausted(attempts)) {
            log.error("Outbox event {} ({} v{}) is DEAD after {} attempts: {}", event.id, event.aggregateId, event.aggregateVersion, attempts, error)
            leases.markDead(event.id, token, attempts, error)
        } else {
            log.warn("Send failed for outbox event {}, attempt {}: {}", event.id, attempts, error)
            leases.markFailed(event.id, token, attempts, retry.delayAfter(attempts), error)
        }
        if (!held) leasesLost.incrementAndGet()
        return false
    }

    private companion object {
        const val MAX_ERROR_LENGTH = 1000
    }
}
