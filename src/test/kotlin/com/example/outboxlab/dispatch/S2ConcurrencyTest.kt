package com.example.outboxlab.dispatch

import com.example.outboxlab.LabReset
import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.`in`.trigger.AfterCommitTrigger
import com.example.outboxlab.adapter.`in`.trigger.PollingTrigger
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.consumer.VerifyingConsumer
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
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
 * S2 invariants under load: listeners on 8 writer threads and two aggressively scheduled
 * recovery pollers all compete for the same rows (F8, sampled). The deterministic version of
 * the race is [ListenerVsRecoveryRaceTest].
 */
@SpringBootTest(
    properties = [
        "outbox.strategy=s2",
        "outbox.polling.recovery-interval-ms=5",
        "outbox.polling.dispatchers=2",
        "outbox.polling.batch-size=5",
    ],
)
@Import(TestcontainersConfiguration::class)
@DirtiesContext
class S2ConcurrencyTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val listener: AfterCommitTrigger,
    @Autowired private val recovery: PollingTrigger,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {

    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `S2 - listener and recovery pollers racing - no loss, no duplicates, in order`() {
        val listenerBefore = listener.published()
        val recoveryBefore = recovery.published()
        val orders = 200

        Executors.newFixedThreadPool(8).use { writers ->
            (0 until orders).map { i ->
                writers.submit {
                    val id = placeOrder.place(PlaceOrderCommand("c-$i", 100L + i))
                    cancelOrder.cancel(CancelOrderCommand(id, "test"))
                }
            }.forEach { it.get() }
        }
        val expectedEvents = orders * 2

        await().atMost(Duration.ofSeconds(60)).until { consumer.snapshot().distinctEventIds.size >= expectedEvents }

        val consumed = consumer.snapshot()
        DeliveryInvariants.assertNoLoss(jdbc, consumed)
        DeliveryInvariants.assertNoPhantoms(jdbc, consumed)
        DeliveryInvariants.assertInOrder(consumed)
        assertEquals(0, consumed.duplicates, "two paths sent the same event")

        val byListener = listener.published() - listenerBefore
        val byRecovery = recovery.published() - recoveryBefore
        assertEquals(expectedEvents.toLong(), byListener + byRecovery, "every send is attributed to exactly one path")
        assertTrue(byListener > 0)
        // Not asserted: the recovery share depends on timing. Reported for curiosity (E-matrix metric).
        LoggerFactory.getLogger(javaClass).info("S2 delivery share: listener={}, recovery={}", byListener, byRecovery)
    }
}
