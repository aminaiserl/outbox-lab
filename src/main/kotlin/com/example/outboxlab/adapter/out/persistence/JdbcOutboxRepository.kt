package com.example.outboxlab.adapter.out.persistence

import com.example.outboxlab.application.port.out.OutboxClaims
import com.example.outboxlab.application.port.out.OutboxEvent
import com.example.outboxlab.application.port.out.OutboxRepository
import com.example.outboxlab.domain.OrderCancelled
import com.example.outboxlab.domain.OrderEvent
import com.example.outboxlab.domain.OrderPlaced
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import tools.jackson.databind.json.JsonMapper
import java.sql.ResultSet
import java.util.UUID

@Repository
class JdbcOutboxRepository(
    private val jdbc: JdbcClient,
    private val json: JsonMapper,
) : OutboxRepository, OutboxClaims {

    // status, attempts, next_attempt_at and created_at take their column defaults.
    // created_at = now() is the *transaction start* time, not the commit time — which is
    // why the dispatcher must never poll by a created_at/id high-water mark (F11).
    override fun append(event: OrderEvent) {
        jdbc.sql(
            """
            INSERT INTO outbox_event (id, aggregate_type, aggregate_id, aggregate_version, event_type, payload)
            VALUES (:id, 'Order', :aggregateId, :aggregateVersion, :eventType, CAST(:payload AS jsonb))
            """,
        )
            .param("id", UUID.randomUUID())
            .param("aggregateId", event.orderId.value)
            .param("aggregateVersion", event.aggregateVersion)
            .param("eventType", eventType(event))
            .param("payload", json.writeValueAsString(payload(event)))
            .update()
    }

    override fun claimBatch(limit: Int): List<OutboxEvent> =
        jdbc.sql(
            """
            $CLAIM_SELECT
             ORDER BY e.created_at
             LIMIT :limit
               FOR UPDATE OF e SKIP LOCKED
            """,
        ).param("limit", limit).query(::mapEvent).list()

    override fun claimOne(eventId: UUID): OutboxEvent? =
        jdbc.sql(
            """
            $CLAIM_SELECT
               AND e.id = :id
               FOR UPDATE OF e SKIP LOCKED
            """,
        ).param("id", eventId).query(::mapEvent).optional().orElse(null)

    override fun markPublished(eventId: UUID) {
        val updated = jdbc.sql(
            "UPDATE outbox_event SET status = 'PUBLISHED', published_at = now() WHERE id = :id AND status = 'PENDING'",
        ).param("id", eventId).update()
        // We hold the row lock, so nobody else can have changed it. If this fires, the claim is broken.
        check(updated == 1) { "Outbox event $eventId was not PENDING while claimed" }
    }

    private fun mapEvent(rs: ResultSet, @Suppress("UNUSED_PARAMETER") rowNum: Int) = OutboxEvent(
        id = rs.getObject("id", UUID::class.java),
        aggregateId = rs.getObject("aggregate_id", UUID::class.java),
        aggregateVersion = rs.getLong("aggregate_version"),
        eventType = rs.getString("event_type"),
        payload = rs.getString("payload"),
    )

    private companion object {
        /**
         * Eligibility shared by both claim paths (ADR-0004, ADR-0005). Under READ COMMITTED, an
         * older sibling locked by another dispatcher is still seen as PENDING until that
         * dispatcher commits, so its successor stays ineligible meanwhile.
         * DEAD predecessors are not considered yet — poison policy is decided in Phase 4.
         */
        const val CLAIM_SELECT = """
            SELECT e.id, e.aggregate_id, e.aggregate_version, e.event_type, e.payload::text AS payload
              FROM outbox_event e
             WHERE e.status = 'PENDING'
               AND NOT EXISTS (
                   SELECT 1 FROM outbox_event older
                    WHERE older.aggregate_id = e.aggregate_id
                      AND older.aggregate_version < e.aggregate_version
                      AND older.status = 'PENDING')
        """
    }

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
