package com.example.outboxlab.adapter.out.persistence

import com.example.outboxlab.application.port.out.OutboxRepository
import com.example.outboxlab.domain.OrderCancelled
import com.example.outboxlab.domain.OrderEvent
import com.example.outboxlab.domain.OrderPlaced
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import tools.jackson.databind.json.JsonMapper
import java.util.UUID

@Repository
class JdbcOutboxRepository(
    private val jdbc: JdbcClient,
    private val json: JsonMapper,
) : OutboxRepository {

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
