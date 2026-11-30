package com.example.outboxlab.dispatch

import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.consumer.VerifyingConsumer
import org.awaitility.Awaitility.await
import com.example.outboxlab.LabReset
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.annotation.DirtiesContext
import java.time.Duration
import java.util.concurrent.Executors
import kotlin.test.assertEquals

/**
 * Phase 2 exit criterion: with S1 running and orders written concurrently, every committed
 * event is consumed, nothing is consumed that was not committed, and per-order order holds.
 *
 * DirtiesContext: stop this context's poller when the class is done, so it cannot touch
 * other test classes' data.
 */
@SpringBootTest(properties = ["outbox.strategy=s1", "outbox.polling.interval-ms=50", "outbox.polling.batch-size=20"])
@Import(TestcontainersConfiguration::class)
@DirtiesContext
class PollingNoLossTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {

    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `S1 delivers every committed event exactly as committed, while writers are running`() {
        val orders = 200
        Executors.newFixedThreadPool(8).use { writers ->
            (0 until orders).map { i ->
                writers.submit {
                    val id = placeOrder.place(PlaceOrderCommand("c-$i", 100L + i))
                    if (i % 2 == 0) cancelOrder.cancel(CancelOrderCommand(id, "test"))
                }
            }.forEach { it.get() } // rethrows any writer failure
        }
        val expectedEvents = orders + orders / 2
        assertEquals(expectedEvents, DeliveryInvariants.committedEventIds(jdbc).size)

        await().atMost(Duration.ofSeconds(30)).until {
            consumer.snapshot().distinctEventIds.size >= expectedEvents
        }

        val consumed = consumer.snapshot()
        DeliveryInvariants.assertNoLoss(jdbc, consumed)
        DeliveryInvariants.assertNoPhantoms(jdbc, consumed)
        DeliveryInvariants.assertInOrder(consumed)
        // Allowed in general (at-least-once), but in a fault-free run a duplicate means the claim is broken.
        assertEquals(0, consumed.duplicates, "duplicates in a fault-free run")
        assertEquals(0, jdbc.sql("SELECT count(*) FROM outbox_event WHERE status <> 'PUBLISHED'").query(Int::class.java).single())
    }
}
