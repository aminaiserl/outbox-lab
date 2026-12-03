package com.example.outboxlab.experiment

import com.example.outboxlab.OutboxLabApplication
import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.`in`.trigger.AfterCommitTrigger
import com.example.outboxlab.adapter.`in`.trigger.PollingTrigger
import com.example.outboxlab.adapter.out.persistence.OutboxBacklogMetrics
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.service.LeaseOutboxDispatcher
import com.example.outboxlab.consumer.VerifyingConsumer
import com.example.outboxlab.faults.CrashPoints
import io.micrometer.core.instrument.MeterRegistry
import org.springframework.boot.Banner
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.transaction.support.TransactionTemplate
import java.sql.DriverManager

/**
 * One running instance of the application under a given configuration, against the shared
 * Testcontainers database. Each experiment variant gets a fresh one, so meters, pool and
 * instruments start from zero; [close] stops it and empties the tables for the next.
 */
class Lab private constructor(private val context: ConfigurableApplicationContext) : AutoCloseable {

    val placeOrder: PlaceOrder = context.getBean(PlaceOrder::class.java)
    val cancelOrder: CancelOrder = context.getBean(CancelOrder::class.java)
    val consumer: VerifyingConsumer = context.getBean(VerifyingConsumer::class.java)
    val queue: FaultInjectingQueue = context.getBean(FaultInjectingQueue::class.java)
    val crashPoints: CrashPoints = context.getBean(CrashPoints::class.java)
    val jdbc: JdbcClient = context.getBean(JdbcClient::class.java)
    val tx: TransactionTemplate = context.getBean(TransactionTemplate::class.java)
    val backlog: OutboxBacklogMetrics = context.getBean(OutboxBacklogMetrics::class.java)
    val metrics: MeterRegistry = context.getBean(MeterRegistry::class.java)
    val poller: PollingTrigger? = context.getBeanProvider(PollingTrigger::class.java).ifAvailable
    val listener: AfterCommitTrigger? = context.getBeanProvider(AfterCommitTrigger::class.java).ifAvailable
    val leaseDispatcher: LeaseOutboxDispatcher? = context.getBeanProvider(LeaseOutboxDispatcher::class.java).ifAvailable

    fun counter(name: String, vararg tags: String): Double =
        metrics.find(name).tags(*tags).functionCounter()?.count()
            ?: metrics.find(name).tags(*tags).counter()?.count()
            ?: 0.0

    override fun close() {
        context.close()
        truncate()
    }

    companion object {
        private val postgres = TestcontainersConfiguration.postgres

        private val defaults = mapOf(
            "spring.datasource.url" to postgres.jdbcUrl,
            "spring.datasource.username" to postgres.username,
            "spring.datasource.password" to postgres.password,
            "logging.level.root" to "WARN",
            // Per-event WARN/ERROR lines under fault injection would drown the run; every
            // outcome they report is counted on the rows and the consumer instead.
            "logging.level.com.example.outboxlab" to "OFF",
        )

        fun start(properties: Map<String, String>): Lab {
            val context = SpringApplicationBuilder(OutboxLabApplication::class.java)
                .bannerMode(Banner.Mode.OFF)
                .logStartupInfo(false)
                // As command-line arguments: builder `properties()` are only defaults, which
                // application.yml would override.
                .run(*(defaults + properties).map { (k, v) -> "--$k=$v" }.toTypedArray())
            return Lab(context)
        }

        private fun truncate() {
            DriverManager.getConnection(postgres.jdbcUrl, postgres.username, postgres.password).use { c ->
                c.createStatement().use { it.execute("TRUNCATE orders, outbox_event") }
            }
        }
    }
}
