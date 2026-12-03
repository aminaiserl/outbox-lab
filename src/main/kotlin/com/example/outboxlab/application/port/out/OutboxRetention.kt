package com.example.outboxlab.application.port.out

import java.time.Duration

/** Removing delivered events (F15). PENDING and DEAD rows are never touched. */
interface OutboxRetention {
    /** Deletes at most [limit] events PUBLISHED longer than [age] ago. Returns how many. */
    fun deletePublishedOlderThan(age: Duration, limit: Int): Int
}
