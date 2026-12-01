package com.example.outboxlab.experiment

import org.springframework.jdbc.core.simple.JdbcClient
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
 * The poller this lab deliberately does *not* build (E12, F11): instead of a status column it
 * remembers the newest `created_at` it has seen and asks only for rows after it. It only
 * reads — it never sends or marks — because the question is just which committed rows it
 * would ever see.
 *
 * Its flaw: `created_at` is the time the transaction *started* (`now()`), but a row becomes
 * visible when the transaction *commits*. A transaction that starts first and commits last
 * lands behind a watermark that has already moved past it, and is never read.
 */
class WatermarkPoller(private val jdbc: JdbcClient, intervalMs: Long = 50) : AutoCloseable {

    private val seen = ConcurrentHashMap.newKeySet<UUID>()
    private var watermark: OffsetDateTime = OffsetDateTime.parse("1970-01-01T00:00:00Z")
    private val executor = Executors.newSingleThreadScheduledExecutor { r -> Thread(r, "watermark-poller").apply { isDaemon = true } }

    init {
        executor.scheduleWithFixedDelay(::poll, 0, intervalMs, TimeUnit.MILLISECONDS)
    }

    fun seen(): Set<UUID> = seen.toSet()

    private fun poll() {
        jdbc.sql("SELECT id, created_at FROM outbox_event WHERE created_at > :watermark ORDER BY created_at LIMIT 500")
            .param("watermark", watermark)
            .query { rs, _ -> rs.getObject("id", UUID::class.java) to rs.getObject("created_at", OffsetDateTime::class.java) }
            .list()
            .forEach { (id, createdAt) ->
                seen += id
                if (createdAt > watermark) watermark = createdAt
            }
    }

    override fun close() {
        executor.shutdownNow()
        executor.awaitTermination(5, TimeUnit.SECONDS)
    }
}
