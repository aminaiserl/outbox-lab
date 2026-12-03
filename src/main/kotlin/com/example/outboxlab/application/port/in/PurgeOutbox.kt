package com.example.outboxlab.application.port.`in`

/** Removes delivered events once they are older than the retention period (F15). */
interface PurgeOutbox {
    /** Deletes published events in batches until none are left. Returns how many. */
    fun purge(): Int
}
