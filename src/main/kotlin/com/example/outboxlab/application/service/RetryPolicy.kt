package com.example.outboxlab.application.service

import org.springframework.boot.context.properties.ConfigurationProperties
import java.time.Duration

/** Capped exponential backoff, no jitter (ADR-0006). */
@ConfigurationProperties("outbox.retry")
data class RetryPolicy(
    val baseDelayMs: Long = 100,
    val maxDelayMs: Long = 30_000,
    val maxAttempts: Int = 10,
) {
    init {
        require(baseDelayMs > 0 && maxDelayMs >= baseDelayMs) { "invalid delays: $this" }
        require(maxAttempts >= 1) { "maxAttempts must be >= 1: $this" }
    }

    /** True if an event that has now failed [failedAttempts] times must go DEAD. */
    fun isExhausted(failedAttempts: Int) = failedAttempts >= maxAttempts

    /** Wait before the next attempt, after [failedAttempts] (≥ 1) failures: base · 2^(n−1), capped. */
    fun delayAfter(failedAttempts: Int): Duration {
        require(failedAttempts >= 1)
        val exponent = (failedAttempts - 1).coerceAtMost(30) // 2^30 · base cannot overflow a Long
        return Duration.ofMillis((baseDelayMs shl exponent).coerceAtMost(maxDelayMs))
    }
}
