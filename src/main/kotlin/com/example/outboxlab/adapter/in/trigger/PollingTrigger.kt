package com.example.outboxlab.adapter.`in`.trigger

import com.example.outboxlab.application.port.`in`.DispatchOutbox
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Configuration
import org.springframework.scheduling.annotation.EnableScheduling
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component

/**
 * Strategy S1: the poller is the only delivery path. Each tick drains the outbox in batches
 * until a batch comes back short, then sleeps for the interval (fixed delay, so ticks never
 * overlap — one dispatcher; N dispatchers arrive in Phase 3).
 */
@Component
@ConditionalOnProperty(name = ["outbox.strategy"], havingValue = "s1")
class PollingTrigger(
    private val dispatch: DispatchOutbox,
    @Value("\${outbox.polling.batch-size}") private val batchSize: Int,
) {
    @Scheduled(fixedDelayString = "\${outbox.polling.interval-ms}")
    fun tick() {
        do {
            val result = dispatch.dispatchBatch(batchSize)
        } while (result.published == batchSize)
    }
}

@Configuration(proxyBeanMethods = false)
@EnableScheduling
class SchedulingConfiguration
