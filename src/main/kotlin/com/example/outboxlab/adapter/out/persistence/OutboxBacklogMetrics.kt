package com.example.outboxlab.adapter.out.persistence

import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.binder.MeterBinder
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Component

/**
 * The outbox backlog as gauges, read from the table on every scrape: how many events are
 * waiting, and how long the oldest has waited. Oldest-pending age is the one number that
 * shows trouble under every strategy — a stuck poller, a poisoned aggregate (E11), an outage
 * that has not drained yet (E7).
 *
 * Each read costs a pooled connection; samplers should poll at a modest rate.
 */
@Component
class OutboxBacklogMetrics(private val jdbc: JdbcClient) : MeterBinder {

    data class Backlog(val pending: Long, val dead: Long, val oldestPendingAgeMs: Long)

    fun read(): Backlog = jdbc.sql(
        """
        SELECT count(*) FILTER (WHERE status = 'PENDING') AS pending,
               count(*) FILTER (WHERE status = 'DEAD') AS dead,
               coalesce(extract(epoch FROM clock_timestamp() - min(created_at) FILTER (WHERE status = 'PENDING')) * 1000, 0)::bigint AS oldest_ms
        FROM outbox_event
        """,
    ).query { rs, _ -> Backlog(rs.getLong("pending"), rs.getLong("dead"), rs.getLong("oldest_ms")) }.single()

    override fun bindTo(registry: MeterRegistry) {
        Gauge.builder("outbox.backlog.pending", this) { it.read().pending.toDouble() }.register(registry)
        Gauge.builder("outbox.backlog.dead", this) { it.read().dead.toDouble() }.register(registry)
        Gauge.builder("outbox.backlog.oldest.age", this) { it.read().oldestPendingAgeMs / 1000.0 }
            .baseUnit("seconds").register(registry)
    }
}
