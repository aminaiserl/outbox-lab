package com.example.outboxlab.application.service

import com.example.outboxlab.application.port.`in`.PurgeOutbox
import com.example.outboxlab.application.port.out.OutboxRetention
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.stereotype.Service
import java.time.Duration

@ConfigurationProperties("outbox.cleanup")
data class CleanupProperties(
    val enabled: Boolean = false,
    /** PUBLISHED rows younger than this are kept — for diagnosis and replays. */
    val retention: Duration = Duration.ofHours(1),
    val intervalMs: Long = 60_000,
    /** Rows per DELETE: small batches keep each transaction (and its locks, WAL burst) short. */
    val batchSize: Int = 1000,
)

/**
 * Retention. Only PUBLISHED rows are deleted: PENDING rows are undelivered work, and DEAD rows
 * are an operator's to inspect and replay (ADR-0006). Each batch is its own transaction (the
 * adapter's autocommit), so a long purge never holds locks the dispatchers need.
 */
@Service
class OutboxPurger(
    private val retention: OutboxRetention,
    private val props: CleanupProperties,
) : PurgeOutbox {

    override fun purge(): Int {
        var total = 0
        do {
            val deleted = retention.deletePublishedOlderThan(props.retention, props.batchSize)
            total += deleted
        } while (deleted == props.batchSize)
        return total
    }
}
