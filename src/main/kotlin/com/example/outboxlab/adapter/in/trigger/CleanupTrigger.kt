package com.example.outboxlab.adapter.`in`.trigger

import com.example.outboxlab.application.port.`in`.PurgeOutbox
import com.example.outboxlab.application.service.CleanupProperties
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.concurrent.TimeUnit

/** Runs the retention purge on a schedule (`outbox.cleanup.enabled=true`). */
@Component
@ConditionalOnProperty(name = ["outbox.cleanup.enabled"], havingValue = "true")
class CleanupTrigger(
    private val purge: PurgeOutbox,
    private val props: CleanupProperties,
) : SmartLifecycle {

    private val log = LoggerFactory.getLogger(javaClass)
    private var executor: ScheduledExecutorService? = null

    override fun start() {
        executor = Executors.newSingleThreadScheduledExecutor { r -> Thread(r, "outbox-cleanup").apply { isDaemon = true } }
            .apply {
                scheduleWithFixedDelay({
                    try {
                        val deleted = purge.purge()
                        if (deleted > 0) log.info("Outbox cleanup deleted {} published events older than {}", deleted, props.retention)
                    } catch (e: Exception) {
                        log.warn("Outbox cleanup failed: {}", e.toString())
                    }
                }, props.intervalMs, props.intervalMs, TimeUnit.MILLISECONDS)
            }
    }

    override fun stop() {
        executor?.shutdownNow()
        executor = null
    }

    override fun isRunning() = executor != null
}
