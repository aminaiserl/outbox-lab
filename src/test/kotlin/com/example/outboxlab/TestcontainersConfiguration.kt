package com.example.outboxlab

import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue
import com.example.outboxlab.consumer.VerifyingConsumer
import com.example.outboxlab.faults.CrashPoints
import org.springframework.boot.test.context.TestComponent
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.context.DynamicPropertyRegistrar
import org.testcontainers.postgresql.PostgreSQLContainer

/**
 * One PostgreSQL container for the whole test JVM, shared by every application context
 * (Ryuk removes it when the JVM exits). Deliberately not a `@ServiceConnection` bean: Spring
 * would stop it when the first context closes.
 *
 * Sharing a database across contexts is safe only because (1) contexts that run background
 * pollers are `@DirtiesContext`, so they are closed before the next test class starts, and
 * (2) every test starts from [LabReset.reset].
 */
@TestConfiguration(proxyBeanMethods = false)
@Import(LabReset::class)
class TestcontainersConfiguration {

    @Bean
    fun postgresProperties() = DynamicPropertyRegistrar { registry ->
        registry.add("spring.datasource.url", postgres::getJdbcUrl)
        registry.add("spring.datasource.username", postgres::getUsername)
        registry.add("spring.datasource.password", postgres::getPassword)
    }

    companion object {
        val postgres: PostgreSQLContainer = PostgreSQLContainer("postgres:18").apply { start() }
    }
}

/** Puts the database and all lab instruments back to a clean state. */
@TestComponent
class LabReset(
    private val jdbc: JdbcClient,
    private val consumer: VerifyingConsumer,
    private val queue: FaultInjectingQueue,
    private val crashPoints: CrashPoints,
) {
    fun reset() {
        queue.clear()
        crashPoints.disarmAll()
        jdbc.sql("TRUNCATE orders, outbox_event").update()
        consumer.reset()
    }
}
