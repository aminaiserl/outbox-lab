package com.example.outboxlab.dispatch

import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.`in`.trigger.PollingTrigger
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
import kotlin.test.assertTrue

/**
 * F7 + F12 under load (E4 as a correctness test): four S1 dispatchers with small batches race
 * for the outbox while writers place and cancel orders. Every order emits two events, so
 * every order is an ordering hazard. The deterministic arguments for why this holds are in
 * [ClaimConcurrencyTest]; this test samples the real interleavings.
 */
@SpringBootTest(
    properties = [
        "outbox.strategy=s1",
        "outbox.polling.dispatchers=4",
        "outbox.polling.batch-size=5",
        "outbox.polling.interval-ms=10",
    ],
)
@Import(TestcontainersConfiguration::class)
@DirtiesContext
class ConcurrentDispatchersTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val poller: PollingTrigger,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {

    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `N dispatchers - no double claim, no loss, no ordering violation`() {
        val orders = 300
        Executors.newFixedThreadPool(8).use { writers ->
            (0 until orders).map { i ->
                writers.submit {
                    val id = placeOrder.place(PlaceOrderCommand("c-$i", 100L + i))
                    cancelOrder.cancel(CancelOrderCommand(id, "test"))
                }
            }.forEach { it.get() }
        }
        val expectedEvents = orders * 2

        await().atMost(Duration.ofSeconds(60)).until {
            consumer.snapshot().distinctEventIds.size >= expectedEvents
        }

        val consumed = consumer.snapshot()
        DeliveryInvariants.assertNoLoss(jdbc, consumed)
        DeliveryInvariants.assertNoPhantoms(jdbc, consumed)
        DeliveryInvariants.assertInOrder(consumed)
        assertEquals(0, consumed.duplicates, "a duplicate in a fault-free run means two dispatchers claimed one row")

        val perWorker = poller.publishedByWorker()
        assertEquals(expectedEvents.toLong(), perWorker.sum())
        assertTrue(perWorker.count { it > 0 } >= 2, "dispatchers did not actually compete: $perWorker")
    }
}
