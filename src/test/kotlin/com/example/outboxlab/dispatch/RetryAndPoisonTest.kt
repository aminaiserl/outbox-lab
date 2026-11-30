package com.example.outboxlab.dispatch

import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue.Fault
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.DispatchResult
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.application.port.out.OutboxClaims
import com.example.outboxlab.application.service.OutboxDispatcher
import com.example.outboxlab.application.service.RetryPolicy
import com.example.outboxlab.consumer.VerifyingConsumer
import com.example.outboxlab.domain.OrderId
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.transaction.support.TransactionTemplate
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * F3, F4, F9 (ADR-0006). The dispatcher under test uses a 60 s base backoff so that nothing
 * ever becomes due by itself; tests move time forward explicitly with [makeDue]. That keeps
 * every step deterministic and lets the backoff itself be asserted.
 */
@SpringBootTest(properties = ["outbox.strategy=none"])
@Import(TestcontainersConfiguration::class)
class RetryAndPoisonTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val claims: OutboxClaims,
    @Autowired private val queue: FaultInjectingQueue,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val tx: TransactionTemplate,
) {
    private val policy = RetryPolicy(baseDelayMs = 60_000, maxDelayMs = 600_000, maxAttempts = 3)
    private val dispatcher = OutboxDispatcher(claims, queue, policy)

    @BeforeEach
    fun reset() {
        jdbc.sql("TRUNCATE orders, outbox_event").update()
        queue.clear()
        consumer.reset()
    }

    @AfterEach
    fun clearFaults() = queue.clear() // the context is shared with other test classes

    @Test
    fun `F3 - queue unavailable - events stay PENDING with backoff, then drain`() {
        val (a, b) = List(2) { place() }
        queue.inject(Fault.Unavailable)

        assertEquals(DispatchResult(2, 0, 2), dispatch())
        for (id in listOf(a, b)) {
            val row = row(id, 1)
            assertEquals("PENDING", row.status)
            assertEquals(1, row.attempts)
            assertTrue("unavailable" in row.lastError!!)
            assertBackoff(Duration.ofSeconds(60), row)
        }

        queue.clear()
        assertEquals(DispatchResult.EMPTY, dispatch(), "not due yet: backoff must be respected")

        makeDue()
        assertEquals(2, dispatch().published)
        awaitReceived(2)
        val consumed = consumer.snapshot()
        DeliveryInvariants.assertNoLoss(jdbc, consumed)
        assertEquals(0, consumed.duplicates, "UNAVAILABLE stores nothing, so the retry is not a duplicate")
    }

    @Test
    fun `backoff doubles per attempt, and the last allowed attempt goes DEAD`() {
        val id = place()
        queue.inject(Fault.Unavailable)

        dispatch()
        assertBackoff(Duration.ofSeconds(60), row(id, 1))
        makeDue(); dispatch()
        assertBackoff(Duration.ofSeconds(120), row(id, 1))
        makeDue(); dispatch()

        val dead = row(id, 1)
        assertEquals("DEAD", dead.status)
        assertEquals(3, dead.attempts)
        makeDue()
        assertEquals(DispatchResult.EMPTY, dispatch(), "DEAD is never claimed again")
    }

    @Test
    fun `F4 - lost acknowledgement - the retry is a duplicate, and duplicates stay in order`() {
        val id = place()
        cancelOrder.cancel(CancelOrderCommand(id, "x"))
        queue.inject(Fault.AckLost, times = 1)

        assertEquals(DispatchResult(1, 0, 1), dispatch()) // Placed: stored, but we were told it failed
        assertEquals("PENDING", row(id, 2).status)
        assertEquals(DispatchResult.EMPTY, dispatch(), "Cancelled waits for Placed, which is backing off")

        makeDue()
        assertEquals(1, dispatch().published) // Placed again
        assertEquals(1, dispatch().published) // now Cancelled

        awaitReceived(3)
        val consumed = consumer.snapshot()
        DeliveryInvariants.assertNoLoss(jdbc, consumed)
        assertEquals(1, consumed.duplicates)
        assertEquals(0, consumed.orderingViolations, "Placed, Placed, Cancelled")
        assertEquals(0, consumed.gaps)
    }

    @Test
    fun `F9 - poison event - only its aggregate stalls, it goes DEAD, then its successor is released`() {
        val poisoned = place()
        cancelOrder.cancel(CancelOrderCommand(poisoned, "x"))
        val healthy = place()
        queue.inject(Fault.Reject) { it.aggregateId == poisoned.value && it.aggregateVersion == 1L }

        // The batch carries on past the poisoned event: the healthy order is not held up.
        assertEquals(DispatchResult(2, 1, 1), dispatch())
        assertEquals("PUBLISHED", row(healthy, 1).status)

        repeat(2) {
            assertEquals("PENDING", row(poisoned, 2).status, "successor is blocked while the predecessor retries")
            makeDue(); dispatch()
        }
        val dead = row(poisoned, 1)
        assertEquals("DEAD", dead.status)
        assertEquals(3, dead.attempts)
        assertTrue("rejected" in dead.lastError!!)

        // Skip policy (ADR-0006): a DEAD predecessor no longer blocks.
        assertEquals(1, dispatch().published)
        assertEquals("PUBLISHED", row(poisoned, 2).status)

        awaitReceived(2)
        val consumed = consumer.snapshot()
        DeliveryInvariants.assertNoLoss(jdbc, consumed)
        assertEquals(0, consumed.orderingViolations)
        assertEquals(1, consumed.gaps, "OrderCancelled arrived without its OrderPlaced")
    }

    // --- helpers -------------------------------------------------------------------------

    private fun dispatch(): DispatchResult = tx.execute { dispatcher.dispatchBatch(10) }

    /** "Fast-forward" past every backoff. */
    private fun makeDue() {
        jdbc.sql("UPDATE outbox_event SET next_attempt_at = now() - interval '1 millisecond' WHERE status = 'PENDING'").update()
    }

    private fun place(): OrderId = placeOrder.place(PlaceOrderCommand("c", 100))

    private data class Row(val status: String, val attempts: Int, val lastError: String?, val dueIn: Duration)

    private fun row(id: OrderId, version: Long): Row =
        jdbc.sql(
            """
            SELECT status, attempts, last_error,
                   (extract(epoch FROM next_attempt_at - clock_timestamp()) * 1000)::bigint AS due_in_ms
              FROM outbox_event WHERE aggregate_id = :id AND aggregate_version = :v
            """,
        )
            .param("id", id.value).param("v", version)
            .query { rs, _ -> Row(rs.getString(1), rs.getInt(2), rs.getString(3), Duration.ofMillis(rs.getLong(4))) }
            .single()

    private fun assertBackoff(expected: Duration, row: Row) {
        // Measured a little after the failure, so slightly less than the full delay remains.
        assertTrue(row.dueIn <= expected && row.dueIn > expected - Duration.ofSeconds(10), "due in ${row.dueIn}, expected ≈ $expected")
    }

    private fun awaitReceived(n: Int) {
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received >= n }
    }
}
