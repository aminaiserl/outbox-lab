package com.example.outboxlab.dispatch

import com.example.outboxlab.consumer.ConsumerSnapshot
import org.springframework.jdbc.core.simple.JdbcClient
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/** The invariants of ADR-0001, judged against what the database actually committed. */
object DeliveryInvariants {

    fun committedEventIds(jdbc: JdbcClient): Set<UUID> =
        jdbc.sql("SELECT id FROM outbox_event").query(UUID::class.java).list().filterNotNull().toSet()

    /** Committed events that are supposed to reach the consumer: all but DEAD (ADR-0006). */
    fun deliverableEventIds(jdbc: JdbcClient): Set<UUID> =
        jdbc.sql("SELECT id FROM outbox_event WHERE status <> 'DEAD'").query(UUID::class.java).list().filterNotNull().toSet()

    /** Every committed event is consumed, or is DEAD — a visible loss by policy, never a silent one. */
    fun lostEventIds(jdbc: JdbcClient, consumed: ConsumerSnapshot): Set<UUID> =
        deliverableEventIds(jdbc) - consumed.distinctEventIds

    fun assertNoLoss(jdbc: JdbcClient, consumed: ConsumerSnapshot) {
        val lost = lostEventIds(jdbc, consumed)
        assertTrue(lost.isEmpty(), "${lost.size} committed events were never consumed: ${lost.take(5)}")
    }

    fun assertNoPhantoms(jdbc: JdbcClient, consumed: ConsumerSnapshot) {
        val phantoms = consumed.distinctEventIds - committedEventIds(jdbc)
        assertTrue(phantoms.isEmpty(), "${phantoms.size} consumed events have no committed outbox row: ${phantoms.take(5)}")
        val ordersWithoutRow = jdbc.sql(
            "SELECT count(*) FROM outbox_event e WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.id = e.aggregate_id)",
        ).query(Int::class.java).single()
        assertEquals(0, ordersWithoutRow, "outbox events without a committed order behind them")
    }

    fun assertInOrder(consumed: ConsumerSnapshot) {
        assertEquals(0, consumed.orderingViolations, "ordering violations")
    }
}
