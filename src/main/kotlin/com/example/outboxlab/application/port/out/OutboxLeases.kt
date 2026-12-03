package com.example.outboxlab.application.port.out

import java.time.Duration
import java.util.UUID

/**
 * Claim model (b), ADR-0007: a claim is a *lease* recorded on the row (holder [token] and
 * expiry), taken and released in short transactions of their own. No transaction and no
 * connection is held while sending.
 *
 * The price: once a lease expires, the row is eligible again although its holder may still be
 * sending it. Every write after the send is therefore conditional on still holding the lease,
 * and reports whether it did. A lost lease means the event may be sent twice — never lost.
 *
 * Eligibility is the same as for [OutboxClaims] (status, due, ordering, SKIP LOCKED), plus: not
 * leased, or the lease has expired.
 *
 * Implementations run every method in its own transaction, independent of any transaction on
 * the calling thread (the S2 listener calls this from AFTER_COMMIT — ADR-0004, prediction 3).
 */
interface OutboxLeases {
    /** Leases up to [limit] eligible events for [lease], oldest first. At most one per aggregate. */
    fun leaseBatch(limit: Int, lease: Duration, token: UUID): List<OutboxEvent>

    /** Leases [eventId] if it is eligible right now; null otherwise. */
    fun leaseOne(eventId: UUID, lease: Duration, token: UUID): OutboxEvent?

    /** Marks those of [eventIds] still leased by [token] PUBLISHED. Returns how many that was. */
    fun markPublished(eventIds: Collection<UUID>, token: UUID): Int

    /** Records a failed attempt and releases the lease. False if the lease was no longer held. */
    fun markFailed(eventId: UUID, token: UUID, attempts: Int, retryAfter: Duration, error: String): Boolean

    /** Records the final failed attempt. False if the lease was no longer held. */
    fun markDead(eventId: UUID, token: UUID, attempts: Int, error: String): Boolean
}
