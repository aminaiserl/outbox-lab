package com.example.outboxlab.adapter.`in`.trigger

import com.example.outboxlab.application.port.`in`.DispatchOutbox
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression
import org.springframework.boot.context.properties.ConfigurationProperties
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLongArray

@ConfigurationProperties("outbox.polling")
data class PollingProperties(
    /** S1: the only delivery path, so this interval *is* the delivery latency. */
    val intervalMs: Long = 1000,
    /** S2: the recovery poller only picks up what the listener missed, so it can be slow. */
    val recoveryIntervalMs: Long = 5000,
    val batchSize: Int = 100,
    /** Independent dispatchers competing for the same outbox (F7, E4/E5). */
    val dispatchers: Int = 1,
)

/**
 * The poller. Under S1 it is the delivery path; under S2 the same loop is the *recovery*
 * poller (ADR-0001) — identical code, only the interval differs. Each of
 * [PollingProperties.dispatchers] workers runs its own fixed-delay loop: drain in batches
 * until a batch comes back short, then sleep. Workers coordinate only through the database
 * (row locks), exactly as separate application instances would.
 */
@Component
@ConditionalOnExpression("'\${outbox.strategy}' == 's1' or '\${outbox.strategy}' == 's2'")
class PollingTrigger(
    private val dispatch: DispatchOutbox,
    private val props: PollingProperties,
    @Value("\${outbox.strategy}") strategy: String,
) : SmartLifecycle {

    private val log = LoggerFactory.getLogger(javaClass)
    private val role = if (strategy == "s2") "recovery" else "poller"
    private val intervalMs = if (strategy == "s2") props.recoveryIntervalMs else props.intervalMs
    private val publishedByWorker = AtomicLongArray(props.dispatchers)
    private var executor: ScheduledExecutorService? = null

    /** How many events each worker published. Lets tests check the workers actually competed. */
    fun publishedByWorker(): List<Long> = List(props.dispatchers) { publishedByWorker[it] }

    fun published(): Long = publishedByWorker().sum()

    /** One drain on the caller's thread, as worker 0 — for tests and experiments that need to step the poller. */
    fun runOnce() = tick(0)

    private fun tick(worker: Int) {
        try {
            do {
                val result = dispatch.dispatchBatch(props.batchSize)
                publishedByWorker.addAndGet(worker, result.published.toLong())
            } while (result.published == props.batchSize)
        } catch (e: Exception) {
            // Must not propagate: an exception would silently cancel this worker's schedule.
            log.warn("{} {} tick failed: {}", role, worker, e.toString())
        }
    }

    override fun start() {
        val threadNo = AtomicInteger()
        val pool = Executors.newScheduledThreadPool(props.dispatchers) { r ->
            Thread(r, "outbox-$role-${threadNo.getAndIncrement()}")
        }
        repeat(props.dispatchers) { worker ->
            pool.scheduleWithFixedDelay({ tick(worker) }, 0, intervalMs, TimeUnit.MILLISECONDS)
        }
        executor = pool
        log.info("Outbox {} started, every {} ms: {}", role, intervalMs, props)
    }

    // Graceful shutdown mid-batch is F13 (later phase); for now: stop scheduling, let running ticks finish.
    override fun stop() {
        executor?.let {
            it.shutdown()
            it.awaitTermination(10, TimeUnit.SECONDS)
        }
        executor = null
    }

    override fun isRunning() = executor != null
}
