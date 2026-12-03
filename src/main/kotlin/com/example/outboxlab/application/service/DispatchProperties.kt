package com.example.outboxlab.application.service

import org.springframework.boot.context.properties.ConfigurationProperties

@ConfigurationProperties("outbox.dispatch")
data class DispatchProperties(
    /** `lock` = claim model (a), ADR-0003; `lease` = claim model (b), ADR-0007. */
    val claimModel: String = "lock",
    /** One UPDATE per batch instead of one per event (findings #1). `false` only as a control (E14). */
    val batchMark: Boolean = true,
    /** Claim model (b): how long a lease lasts. Must cover a whole batch of sends, or events are sent twice (E9). */
    val leaseMs: Long = 30_000,
)
