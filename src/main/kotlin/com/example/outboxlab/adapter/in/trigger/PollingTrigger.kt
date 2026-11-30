package com.example.outboxlab.adapter.`in`.trigger

import com.example.outboxlab.application.port.`in`.DispatchOutbox
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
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
    val intervalMs: Long = 1000,
    val batchSize: Int = 100,
    /** Independent dispatchers competing for the same outbox (F7, E4/E5). */
    val dispatchers: Int = 1,
)

/**
 * Strategy S1: the poller is the only delivery path. Each of [PollingProperties.dispatchers]
 * workers runs its own fixed-delay loop: drain in batches until a batch comes back short,
 * then sleep. Workers coordinate only through the database (row locks), exactly as separate
 * application instances would.
 */
@Component
@ConditionalOnProperty(name = ["outbox.strategy"], havingValue = "s1")
class PollingTrigger(
    private val dispatch: DispatchOutbox,
    private val props: PollingProperties,
) : SmartLifecycle {

    private val log = LoggerFactory.getLogger(javaClass)
    private val publishedByWorker = AtomicLongArray(props.dispatchers)
    private var executor: ScheduledExecutorService? = null

    /** How many events each worker published. Lets tests check the workers actually competed. */
    fun publishedByWorker(): List<Long> = List(props.dispatchers) { publishedByWorker[it] }

    private fun tick(worker: Int) {
        try {
            do {
                val result = dispatch.dispatchBatch(props.batchSize)
                publishedByWorker.addAndGet(worker, result.published.toLong())
            } while (result.published == props.batchSize)
        } catch (e: Exception) {
            // Must not propagate: an exception would silently cancel this worker's schedule.
            log.warn("Dispatcher {} tick failed: {}", worker, e.toString())
        }
    }

    override fun start() {
        val threadNo = AtomicInteger()
        val pool = Executors.newScheduledThreadPool(props.dispatchers) { r ->
            Thread(r, "outbox-poller-${threadNo.getAndIncrement()}")
        }
        repeat(props.dispatchers) { worker ->
            pool.scheduleWithFixedDelay({ tick(worker) }, 0, props.intervalMs, TimeUnit.MILLISECONDS)
        }
        executor = pool
        log.info("S1 polling started: {}", props)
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
