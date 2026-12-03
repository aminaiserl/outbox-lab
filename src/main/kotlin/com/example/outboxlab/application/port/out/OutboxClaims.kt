package com.example.outboxlab.application.port.out

import java.time.Duration
import java.util.UUID

/**
 * Read/claim side of the outbox, used by the dispatcher. Every method MUST run inside the
 * claim transaction: the row locks taken by [claimBatch]/[claimOne] are the claim, and they
 * are held until that transaction ends (claim model (a), ADR-0003).
 *
 * Both claim methods apply the same eligibility rules (ADR-0004): the row is `PENDING` and
 * due (`next_attempt_at` reached, ADR-0006), no older event of the same aggregate is still
 * pending (ADR-0005), and it is not locked by another dispatcher (`SKIP LOCKED`).
 */
interface OutboxClaims {
    /** Locks up to [limit] eligible events, oldest first. At most one per aggregate. */
    fun claimBatch(limit: Int): List<OutboxEvent>

    /** Locks [eventId] if it is eligible right now; null if it is not (or someone else holds it). */
    fun claimOne(eventId: UUID): OutboxEvent?

    /** Marks all [eventIds] PUBLISHED in one statement (one round trip per batch, findings #1). */
    fun markPublished(eventIds: Collection<UUID>)

    fun markPublished(eventId: UUID) = markPublished(listOf(eventId))

    /** Records a failed attempt; the event stays PENDING and becomes due again after [retryAfter]. */
    fun markFailed(eventId: UUID, attempts: Int, retryAfter: Duration, error: String)

    /** Records the final failed attempt; the event will never be claimed again (ADR-0006). */
    fun markDead(eventId: UUID, attempts: Int, error: String)
}

data class OutboxEvent(
    val id: UUID,
    val aggregateId: UUID,
    val aggregateVersion: Long,
    val eventType: String,
    val payload: String,
    /** Failed attempts so far. */
    val attempts: Int = 0,
)
