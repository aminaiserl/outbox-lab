package com.example.outboxlab

import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@SpringBootTest(properties = ["outbox.strategy=none"])
@Import(TestcontainersConfiguration::class)
class InfrastructureSmokeTest(@Autowired private val jdbc: JdbcClient) {

    @Test
    fun `connects to PostgreSQL 18`() {
        val version = jdbc.sql("SHOW server_version").query(String::class.java).single()
        assertTrue(version.startsWith("18"), "unexpected server version: $version")
    }

    /**
     * The strict-ordering claim query (ADR-0005) is reasoned about under READ COMMITTED.
     * If someone changes the default isolation level, that reasoning must be revisited.
     */
    @Test
    fun `default isolation level is READ COMMITTED`() {
        val isolation = jdbc.sql("SHOW transaction_isolation").query(String::class.java).single()
        assertEquals("read committed", isolation)
    }
}
