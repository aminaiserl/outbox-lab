package com.example.outboxlab.application.port.`in`

import java.util.UUID

/**
 * The single dispatch use case. Every trigger (poller, after-commit listener, recovery poller)
 * is just an inbound adapter calling this — strategies differ only in *when* (ADR-0002).
 */
interface DispatchOutbox {
    /** Used by the S1 poller and the S2 recovery poller. */
    fun dispatchBatch(limit: Int): DispatchResult

    /** Used by the S2 after-commit listener (ADR-0004). True if this call sent the event. */
    fun dispatchOne(eventId: UUID): Boolean
}

data class DispatchResult(val claimed: Int, val published: Int, val failed: Int) {
    companion object {
        val EMPTY = DispatchResult(0, 0, 0)
    }
}
