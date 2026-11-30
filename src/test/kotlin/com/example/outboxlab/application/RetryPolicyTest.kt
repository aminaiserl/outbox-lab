package com.example.outboxlab.application

import com.example.outboxlab.application.service.RetryPolicy
import org.junit.jupiter.api.Test
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class RetryPolicyTest {

    private val policy = RetryPolicy(baseDelayMs = 100, maxDelayMs = 1_000, maxAttempts = 5)

    @Test
    fun `doubles from the base delay and caps`() {
        assertEquals(
            listOf(100L, 200, 400, 800, 1_000, 1_000),
            (1..6).map { policy.delayAfter(it).toMillis() },
        )
    }

    @Test
    fun `does not overflow for absurd attempt counts`() {
        assertEquals(Duration.ofMillis(1_000), policy.delayAfter(Int.MAX_VALUE))
    }

    @Test
    fun `is exhausted at max attempts`() {
        assertFalse(policy.isExhausted(4))
        assertTrue(policy.isExhausted(5))
    }

    @Test
    fun `defaults sum to roughly 51 seconds of head-of-line blocking before DEAD`() {
        val defaults = RetryPolicy()
        // 10 attempts → 9 waits between them (ADR-0006 quotes this number).
        val total = (1 until defaults.maxAttempts).sumOf { defaults.delayAfter(it).toMillis() }
        assertEquals(51_100, total)
    }
}
