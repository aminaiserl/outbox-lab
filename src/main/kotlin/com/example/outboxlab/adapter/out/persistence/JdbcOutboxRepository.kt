package com.example.outboxlab.adapter.out.persistence

import com.example.outboxlab.application.port.out.OutboxClaims
import com.example.outboxlab.application.port.out.OutboxEvent
import com.example.outboxlab.application.port.out.OutboxLeases
import com.example.outboxlab.application.port.out.OutboxRepository
import com.example.outboxlab.application.port.out.OutboxRetention
import com.example.outboxlab.domain.OrderCancelled
import com.example.outboxlab.domain.OrderEvent
import com.example.outboxlab.domain.OrderPlaced
import org.slf4j.LoggerFactory
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.context.ApplicationEventPublisher
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import org.springframework.transaction.annotation.Propagation
import org.springframework.transaction.annotation.Transactional
import tools.jackson.databind.json.JsonMapper
import java.sql.ResultSet
import java.time.Duration
import java.util.UUID

/**
 * Lab switches for the claim query. Both default to the correct setting; turning one off is
 * a *control experiment* that must visibly break something:
 * - [skipLocked] = false → E5: dispatchers block on each other's row locks.
 * - [strictOrdering] = false → E5b: per-aggregate ordering violations (ADR-0005).
 */
@ConfigurationProperties("outbox.claim")
data class ClaimProperties(
    val skipLocked: Boolean = true,
    val strictOrdering: Boolean = true,
)

/**
 * LISTEN/NOTIFY doorbell (Phase 7, E13). When enabled, every append also sends `NOTIFY` on
 * [channel] inside the business transaction; PostgreSQL delivers it at commit, and only then
 * (a rolled-back write rings no bell). Opt-in, so the other experiments run without it:
 * NOTIFY serialises committing transactions on a global lock.
 */
@ConfigurationProperties("outbox.notify")
data class NotifyProperties(
    val enabled: Boolean = false,
    val channel: String = "outbox_event",
)

/**
 * Published (as a Spring application event) for every appended outbox row, inside the
 * business transaction. This is how the S0/S2 after-commit triggers learn about new events
 * without the application layer depending on Spring events (ADR-0002): only adapters see it.
 * Listeners must use `@TransactionalEventListener(AFTER_COMMIT)` — before commit the row may
 * still roll back.
 */
data class OutboxEventAppended(val event: OutboxEvent)

@Repository
class JdbcOutboxRepository(
    private val jdbc: JdbcClient,
    private val json: JsonMapper,
    claim: ClaimProperties,
    private val events: ApplicationEventPublisher,
    private val notify: NotifyProperties,
) : OutboxRepository, OutboxClaims, OutboxLeases, OutboxRetention {

    init {
        if (!claim.skipLocked || !claim.strictOrdering) {
            LoggerFactory.getLogger(javaClass).warn("CONTROL EXPERIMENT: claim query running with {}", claim)
        }
    }

    // status, attempts, next_attempt_at and created_at take their column defaults.
    // created_at = now() is the *transaction start* time, not the commit time — which is
    // why the dispatcher must never poll by a created_at/id high-water mark (F11).
    override fun append(event: OrderEvent) {
        val row = OutboxEvent(
            id = UUID.randomUUID(),
            aggregateId = event.orderId.value,
            aggregateVersion = event.aggregateVersion,
            eventType = eventType(event),
            payload = json.writeValueAsString(payload(event)),
        )
        jdbc.sql(
            """
            INSERT INTO outbox_event (id, aggregate_type, aggregate_id, aggregate_version, event_type, payload)
            VALUES (:id, 'Order', :aggregateId, :aggregateVersion, :eventType, CAST(:payload AS jsonb))
            """,
        )
            .param("id", row.id)
            .param("aggregateId", row.aggregateId)
            .param("aggregateVersion", row.aggregateVersion)
            .param("eventType", row.eventType)
            .param("payload", row.payload)
            .update()
        if (notify.enabled) {
            jdbc.sql("SELECT pg_notify(:channel, '')").param("channel", notify.channel).query { _, _ -> }.list()
        }
        events.publishEvent(OutboxEventAppended(row))
    }

    /**
     * Eligibility shared by both claim paths (ADR-0004, ADR-0005, ADR-0006). Under READ
     * COMMITTED, an older sibling locked by another dispatcher is still seen as PENDING until
     * that dispatcher commits, so its successor stays ineligible meanwhile. A PENDING sibling
     * blocks even while it waits for its backoff; a DEAD one does not (poison policy: skip).
     */
    private val eligible = buildString {
        append(
            """
            e.status = 'PENDING'
               AND e.next_attempt_at <= now()
            """,
        )
        if (claim.strictOrdering) {
            append(
                """
               AND NOT EXISTS (
                   SELECT 1 FROM outbox_event older
                    WHERE older.aggregate_id = e.aggregate_id
                      AND older.aggregate_version < e.aggregate_version
                      AND older.status = 'PENDING')
                """,
            )
        }
    }

    private val claimSelect =
        "SELECT e.id, e.aggregate_id, e.aggregate_version, e.event_type, e.payload::text AS payload, e.attempts " +
            "FROM outbox_event e WHERE $eligible"

    private val lockClause = if (claim.skipLocked) "FOR UPDATE OF e SKIP LOCKED" else "FOR UPDATE OF e"

    override fun claimBatch(limit: Int): List<OutboxEvent> =
        jdbc.sql("$claimSelect ORDER BY e.created_at, e.aggregate_version LIMIT :limit $lockClause")
            .param("limit", limit)
            .query(::mapEvent)
            .list()

    override fun claimOne(eventId: UUID): OutboxEvent? =
        jdbc.sql("$claimSelect AND e.id = :id $lockClause")
            .param("id", eventId)
            .query(::mapEvent)
            .optional()
            .orElse(null)

    override fun markPublished(eventIds: Collection<UUID>) {
        if (eventIds.isEmpty()) return
        val updated = jdbc.sql(
            "UPDATE outbox_event SET status = 'PUBLISHED', published_at = now() WHERE id IN (:ids) AND status = 'PENDING'",
        ).param("ids", eventIds).update()
        // We hold the row locks, so nobody else can have changed them. If this fires, the claim is broken.
        check(updated == eventIds.size) { "Only $updated of ${eventIds.size} claimed outbox events were still PENDING" }
    }

    // clock_timestamp(), not now(): now() is the claim transaction's start, so after a slow
    // send part of the backoff would already be used up when the lock is released (ADR-0006).
    override fun markFailed(eventId: UUID, attempts: Int, retryAfter: Duration, error: String) {
        val updated = jdbc.sql(
            """
            UPDATE outbox_event
               SET attempts = :attempts, last_error = :error,
                   next_attempt_at = clock_timestamp() + :delayMs * interval '1 millisecond'
             WHERE id = :id AND status = 'PENDING'
            """,
        )
            .param("id", eventId).param("attempts", attempts).param("error", error)
            .param("delayMs", retryAfter.toMillis())
            .update()
        check(updated == 1) { "Outbox event $eventId was not PENDING while claimed" }
    }

    override fun markDead(eventId: UUID, attempts: Int, error: String) {
        val updated = jdbc.sql(
            """
            UPDATE outbox_event SET status = 'DEAD', attempts = :attempts, last_error = :error
             WHERE id = :id AND status = 'PENDING'
            """,
        ).param("id", eventId).param("attempts", attempts).param("error", error).update()
        check(updated == 1) { "Outbox event $eventId was not PENDING while claimed" }
    }

    // --- claim model (b): leases, ADR-0007 ------------------------------------------------
    // Each call is its own transaction, whatever the caller's (see OutboxLeases).

    private fun lease(filter: String, limit: Int, lease: Duration, token: UUID, id: UUID?): List<OutboxEvent> =
        jdbc.sql(
            """
            UPDATE outbox_event u
               SET claimed_by = :token, claimed_until = clock_timestamp() + :leaseMs * interval '1 millisecond'
              FROM (SELECT e.id FROM outbox_event e
                     WHERE $eligible
                       AND (e.claimed_until IS NULL OR e.claimed_until < clock_timestamp())
                       $filter
                     ORDER BY e.created_at, e.aggregate_version
                     LIMIT :limit
                     $lockClause) c
             WHERE u.id = c.id
            RETURNING u.id, u.aggregate_id, u.aggregate_version, u.event_type, u.payload::text AS payload, u.attempts, u.created_at
            """,
        )
            .param("token", token).param("leaseMs", lease.toMillis()).param("limit", limit)
            .apply { if (id != null) param("id", id) }
            // RETURNING has no ORDER BY: restore send order (oldest first) here.
            .query { rs, n -> mapEvent(rs, n) to rs.getObject("created_at", java.time.OffsetDateTime::class.java) }
            .list()
            .sortedBy { it.second }
            .map { it.first }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    override fun leaseBatch(limit: Int, lease: Duration, token: UUID): List<OutboxEvent> =
        lease("", limit, lease, token, id = null)

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    override fun leaseOne(eventId: UUID, lease: Duration, token: UUID): OutboxEvent? =
        lease("AND e.id = :id", 1, lease, token, eventId).singleOrNull()

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    override fun markPublished(eventIds: Collection<UUID>, token: UUID): Int =
        jdbc.sql(
            """
            UPDATE outbox_event SET status = 'PUBLISHED', published_at = now(), claimed_by = NULL, claimed_until = NULL
             WHERE id IN (:ids) AND claimed_by = :token AND status = 'PENDING'
            """,
        ).param("ids", eventIds).param("token", token).update()

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    override fun markFailed(eventId: UUID, token: UUID, attempts: Int, retryAfter: Duration, error: String): Boolean =
        jdbc.sql(
            """
            UPDATE outbox_event
               SET attempts = :attempts, last_error = :error, claimed_by = NULL, claimed_until = NULL,
                   next_attempt_at = clock_timestamp() + :delayMs * interval '1 millisecond'
             WHERE id = :id AND claimed_by = :token AND status = 'PENDING'
            """,
        )
            .param("id", eventId).param("token", token).param("attempts", attempts).param("error", error)
            .param("delayMs", retryAfter.toMillis())
            .update() == 1

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    override fun markDead(eventId: UUID, token: UUID, attempts: Int, error: String): Boolean =
        jdbc.sql(
            """
            UPDATE outbox_event SET status = 'DEAD', attempts = :attempts, last_error = :error, claimed_by = NULL, claimed_until = NULL
             WHERE id = :id AND claimed_by = :token AND status = 'PENDING'
            """,
        ).param("id", eventId).param("token", token).param("attempts", attempts).param("error", error).update() == 1

    // --- retention ------------------------------------------------------------------------

    override fun deletePublishedOlderThan(age: Duration, limit: Int): Int =
        jdbc.sql(
            """
            DELETE FROM outbox_event WHERE id IN (
                SELECT id FROM outbox_event
                 WHERE status = 'PUBLISHED' AND published_at < now() - :ageMs * interval '1 millisecond'
                 LIMIT :limit)
            """,
        ).param("ageMs", age.toMillis()).param("limit", limit).update()

    private fun mapEvent(rs: ResultSet, @Suppress("UNUSED_PARAMETER") rowNum: Int) = OutboxEvent(
        id = rs.getObject("id", UUID::class.java),
        aggregateId = rs.getObject("aggregate_id", UUID::class.java),
        aggregateVersion = rs.getLong("aggregate_version"),
        eventType = rs.getString("event_type"),
        payload = rs.getString("payload"),
        attempts = rs.getInt("attempts"),
    )

    private fun eventType(event: OrderEvent) = when (event) {
        is OrderPlaced -> "OrderPlaced"
        is OrderCancelled -> "OrderCancelled"
    }

    // Explicit maps rather than serializing the domain classes: the payload is a published
    // contract and must not change shape when a domain class is refactored.
    private fun payload(event: OrderEvent): Map<String, Any> = when (event) {
        is OrderPlaced -> mapOf(
            "orderId" to event.orderId.value,
            "version" to event.aggregateVersion,
            "customerId" to event.customerId,
            "amountCents" to event.amountCents,
        )
        is OrderCancelled -> mapOf(
            "orderId" to event.orderId.value,
            "version" to event.aggregateVersion,
            "reason" to event.reason,
        )
    }
}
