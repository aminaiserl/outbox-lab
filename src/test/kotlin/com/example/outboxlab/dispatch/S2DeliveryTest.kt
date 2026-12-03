package com.example.outboxlab.dispatch

import com.example.outboxlab.LabReset
import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.`in`.trigger.AfterCommitTrigger
import com.example.outboxlab.adapter.`in`.trigger.PollingTrigger
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue.Fault
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.consumer.VerifyingConsumer
import com.example.outboxlab.domain.OrderId
import com.example.outboxlab.faults.CrashPoint
import com.example.outboxlab.faults.CrashPoints
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.annotation.DirtiesContext
import org.springframework.transaction.support.TransactionTemplate
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * Strategy S2 end to end: after-commit hand-delivery plus recovery poller. The recovery poller
 * is scheduled hourly, so it never runs on its own during a test; tests step it with
 * [PollingTrigger.runOnce]. That makes "who delivered it" deterministic.
 */
// Long backoff: "not due yet" must not depend on how fast the machine is; tests make rows due explicitly.
@SpringBootTest(properties = ["outbox.strategy=s2", "outbox.polling.recovery-interval-ms=3600000", "outbox.retry.base-delay-ms=60000", "outbox.retry.max-delay-ms=600000"])
@Import(TestcontainersConfiguration::class)
@DirtiesContext
class S2DeliveryTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val listener: AfterCommitTrigger,
    @Autowired private val recovery: PollingTrigger,
    @Autowired private val queue: FaultInjectingQueue,
    @Autowired private val crashPoints: CrashPoints,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val tx: TransactionTemplate,
    @Autowired private val lab: LabReset,
) {

    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `the listener delivers before the request returns, recovery has nothing to do`() {
        val sentByListener = listener.published()

        val id = place()

        assertEquals("PUBLISHED", status(id, 1), "sent synchronously in AFTER_COMMIT, before place() returned")
        assertEquals(sentByListener + 1, listener.published())
        assertEquals(0, recoveryDelivered { recovery.runOnce() })
        awaitReceived(1)
    }

    @Test
    fun `F2 - crash between commit and send - the request succeeds and recovery delivers later`() {
        crashPoints.arm(CrashPoint.AFTER_COMMIT_BEFORE_SEND)

        val id = place() // must not fail: the order is committed

        assertEquals("PENDING", status(id, 1))
        assertEquals(1, recoveryDelivered { recovery.runOnce() })
        awaitReceived(1)
        DeliveryInvariants.assertNoLoss(jdbc, consumer.snapshot())
    }

    @Test
    fun `F3 - a failed hand-delivery does not fail the request, and is retried by recovery after backoff`() {
        queue.inject(Fault.Unavailable, times = 1)

        val id = place()

        assertEquals("PENDING", status(id, 1))
        assertEquals(1, attempts(id, 1), "the listener's failed attempt is recorded like any other")
        assertEquals(0, recoveryDelivered { recovery.runOnce() }, "backoff is respected")
        makeDue()
        assertEquals(1, recoveryDelivered { recovery.runOnce() })
        awaitReceived(1)
        assertEquals(0, consumer.snapshot().duplicates)
    }

    @Test
    fun `ADR-0004 - Cancelled's listener finds Placed pending and leaves it to recovery, which delivers in order`() {
        queue.inject(Fault.Unavailable, times = 1) // Placed's hand-delivery fails
        val id = place()
        val notSentBefore = listener.notSent()

        cancelOrder.cancel(CancelOrderCommand(id, "x"))

        assertEquals(notSentBefore + 1, listener.notSent(), "Cancelled was not eligible")
        assertEquals("PENDING", status(id, 2))
        assertEquals(0, attempts(id, 2), "not eligible is not a failed attempt")

        makeDue()
        // One drain per tick; Placed and Cancelled can never share a batch, so this takes two
        // ticks — under faults, an aggregate's latency degrades to the recovery interval.
        assertEquals(1, recoveryDelivered { recovery.runOnce() })
        assertEquals(1, recoveryDelivered { recovery.runOnce() })

        awaitReceived(2)
        assertEquals(0, consumer.snapshot().orderingViolations)
    }

    @Test
    fun `F1 under S2 - a rolled-back transaction hands nothing to the listener`() {
        val before = listener.published() + listener.notSent()

        assertFailsWith<IllegalStateException> {
            tx.executeWithoutResult {
                place()
                error("rollback")
            }
        }

        assertEquals(before, listener.published() + listener.notSent())
        assertEquals(0, jdbc.sql("SELECT count(*) FROM outbox_event").query(Int::class.java).single())
    }

    // --- helpers -------------------------------------------------------------------------

    private fun place(): OrderId = placeOrder.place(PlaceOrderCommand("c", 100))

    private fun recoveryDelivered(step: () -> Unit): Long {
        val before = recovery.published()
        step()
        return recovery.published() - before
    }

    private fun makeDue() {
        jdbc.sql("UPDATE outbox_event SET next_attempt_at = now() - interval '1 millisecond' WHERE status = 'PENDING'").update()
    }

    private fun status(id: OrderId, version: Long): String = column(id, version, "status", String::class.java)

    private fun attempts(id: OrderId, version: Long): Int = column(id, version, "attempts", Int::class.java)

    private fun <T : Any> column(id: OrderId, version: Long, column: String, type: Class<T>): T =
        jdbc.sql("SELECT $column FROM outbox_event WHERE aggregate_id = :id AND aggregate_version = :v")
            .param("id", id.value).param("v", version).query(type).single()

    private fun awaitReceived(n: Int) {
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received >= n }
    }
}
