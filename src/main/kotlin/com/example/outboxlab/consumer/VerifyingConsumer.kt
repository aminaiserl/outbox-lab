package com.example.outboxlab.consumer

import com.example.outboxlab.adapter.out.queue.InMemoryMessageQueue
import com.example.outboxlab.application.port.out.QueueMessage
import io.micrometer.core.instrument.FunctionCounter
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import java.time.Duration
import java.util.UUID

/**
 * Measurement instrument, not a mechanism: the single consumer of the queue (ADR-0005
 * precondition). It records what arrived and counts anomalies; it never rejects anything.
 *
 * - duplicate: an event id seen before (allowed, counted — at-least-once).
 * - ordering violation: a *new* event whose version is lower than one already seen for the
 *   same aggregate. Re-deliveries are only counted as duplicates: a consumer deduplicating by
 *   event id drops them, so their position does not matter. (Under claim model (b) a stale
 *   lease holder can re-send v1 after v2 went out — E9.)
 * - gap: a version arrives while an earlier one of the same aggregate was never seen — what
 *   the skip poison policy produces when a predecessor goes DEAD (ADR-0006).
 *
 * Loss and phantoms can only be judged against the database, so that check lives with
 * whoever knows what was committed (the tests, the experiment runner).
 *
 * It also stamps the first receipt of every event ([receipts]), so the experiment runner can
 * compute end-to-end latency against the moment it issued the command — both clocks are this
 * JVM's monotonic clock.
 */
@Component
class VerifyingConsumer(private val queue: InMemoryMessageQueue, metrics: MeterRegistry) : SmartLifecycle {

    private val log = LoggerFactory.getLogger(javaClass)

    private val lock = Any()
    private val seen = HashSet<UUID>()
    private val highestVersion = HashMap<UUID, Long>()
    private var received = 0
    private var duplicates = 0
    private var orderingViolations = 0
    private var gaps = 0
    private val receipts = ArrayList<Receipt>()

    init {
        mapOf<String, (VerifyingConsumer) -> Int>(
            "received" to { it.snapshot().received },
            "duplicates" to { it.snapshot().duplicates },
            "ordering.violations" to { it.snapshot().orderingViolations },
            "gaps" to { it.snapshot().gaps },
        ).forEach { (name, read) ->
            FunctionCounter.builder("outbox.consumer.$name", this) { read(it).toDouble() }.register(metrics)
        }
    }

    @Volatile private var running = false
    private var thread: Thread? = null

    fun snapshot(): ConsumerSnapshot = synchronized(lock) {
        ConsumerSnapshot(received, seen.toSet(), duplicates, orderingViolations, gaps)
    }

    /** First receipt of each distinct event, in arrival order. */
    fun receipts(): List<Receipt> = synchronized(lock) { receipts.toList() }

    /** For tests and experiment runs that share one application context. */
    fun reset() = synchronized(lock) {
        seen.clear(); highestVersion.clear(); receipts.clear()
        received = 0; duplicates = 0; orderingViolations = 0; gaps = 0
    }

    private fun record(message: QueueMessage) = synchronized(lock) {
        received++
        if (!seen.add(message.eventId)) {
            duplicates++
            return@synchronized
        }
        receipts += Receipt(message.eventId, message.aggregateId, message.aggregateVersion, System.nanoTime())
        val highest = highestVersion[message.aggregateId] ?: 0
        if (message.aggregateVersion < highest) {
            orderingViolations++
            log.warn("Ordering violation: {} v{} after v{}", message.aggregateId, message.aggregateVersion, highest)
        } else {
            if (message.aggregateVersion > highest + 1) {
                gaps++
                log.warn("Gap: {} v{} after v{}", message.aggregateId, message.aggregateVersion, highest)
            }
            highestVersion[message.aggregateId] = message.aggregateVersion
        }
    }

    override fun start() {
        running = true
        thread = Thread.ofPlatform().name("verifying-consumer").daemon().start {
            while (running) {
                queue.poll(Duration.ofMillis(100))?.let(::record)
            }
        }
    }

    override fun stop() {
        running = false
        thread?.join(1_000)
    }

    override fun isRunning() = running
}

data class ConsumerSnapshot(
    val received: Int,
    val distinctEventIds: Set<UUID>,
    val duplicates: Int,
    val orderingViolations: Int,
    val gaps: Int,
)

/** [atNanos] is `System.nanoTime()` at first receipt. */
data class Receipt(val eventId: UUID, val aggregateId: UUID, val aggregateVersion: Long, val atNanos: Long)
