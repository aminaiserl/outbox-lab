package com.example.outboxlab.dispatch

import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.DispatchOutbox
import com.example.outboxlab.application.port.`in`.DispatchResult
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.consumer.VerifyingConsumer
import com.example.outboxlab.domain.OrderId
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.transaction.support.TransactionTemplate
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** Dispatcher core, driven by hand (no trigger), single-threaded. */
@SpringBootTest(properties = ["outbox.strategy=none"])
@Import(TestcontainersConfiguration::class)
class OutboxDispatcherTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val dispatch: DispatchOutbox,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val tx: TransactionTemplate,
) {

    @BeforeEach
    fun reset() {
        jdbc.sql("TRUNCATE orders, outbox_event").update()
        consumer.reset()
    }

    @Test
    fun `publishes pending events, marks them PUBLISHED, then finds nothing to do`() {
        repeat(3) { place() }

        assertEquals(DispatchResult(3, 3, 0), dispatch.dispatchBatch(10))
        assertEquals(DispatchResult.EMPTY, dispatch.dispatchBatch(10))

        assertEquals(3, count("status = 'PUBLISHED' AND published_at IS NOT NULL"))
        awaitConsumed(3)
        DeliveryInvariants.assertNoLoss(jdbc, consumer.snapshot())
        DeliveryInvariants.assertNoPhantoms(jdbc, consumer.snapshot())
    }

    @Test
    fun `respects the batch limit`() {
        repeat(5) { place() }

        assertEquals(2, dispatch.dispatchBatch(2).published)

        assertEquals(3, count("status = 'PENDING'"))
    }

    @Test
    fun `strict ordering - a successor is not claimed in the same batch as its pending predecessor`() {
        val id = place()
        cancelOrder.cancel(CancelOrderCommand(id, "x"))

        assertEquals(1, dispatch.dispatchBatch(10).published) // Placed only
        assertEquals(1, dispatch.dispatchBatch(10).published) // now Cancelled
        assertEquals(DispatchResult.EMPTY, dispatch.dispatchBatch(10))

        awaitConsumed(2)
        DeliveryInvariants.assertInOrder(consumer.snapshot())
    }

    @Test
    fun `dispatchOne applies the same eligibility rules as the batch claim`() {
        val id = place()
        cancelOrder.cancel(CancelOrderCommand(id, "x"))
        val placed = eventId(id, 1)
        val cancelled = eventId(id, 2)

        assertFalse(dispatch.dispatchOne(cancelled), "successor must wait for its predecessor")
        assertTrue(dispatch.dispatchOne(placed))
        assertFalse(dispatch.dispatchOne(placed), "already published")
        assertTrue(dispatch.dispatchOne(cancelled))

        awaitConsumed(2)
        assertEquals(0, consumer.snapshot().duplicates)
        DeliveryInvariants.assertInOrder(consumer.snapshot())
    }

    @Test
    fun `a row locked by another dispatcher is skipped, not waited for`() {
        val id = place()
        val locked = CountDownLatch(1)
        val release = CountDownLatch(1)
        val holder = thread {
            tx.executeWithoutResult {
                jdbc.sql("SELECT 1 FROM outbox_event WHERE aggregate_id = :id FOR UPDATE")
                    .param("id", id.value).query().listOfRows()
                locked.countDown()
                release.await(10, TimeUnit.SECONDS)
            }
        }
        locked.await(10, TimeUnit.SECONDS)

        try {
            // Would block until `release` without SKIP LOCKED.
            assertEquals(DispatchResult.EMPTY, dispatch.dispatchBatch(10))
            assertFalse(dispatch.dispatchOne(eventId(id, 1)))
        } finally {
            release.countDown()
            holder.join()
        }

        assertEquals(1, dispatch.dispatchBatch(10).published)
    }

    private fun place(): OrderId = placeOrder.place(PlaceOrderCommand("c-1", 1500))

    private fun eventId(id: OrderId, version: Long): UUID =
        jdbc.sql("SELECT id FROM outbox_event WHERE aggregate_id = :id AND aggregate_version = :v")
            .param("id", id.value).param("v", version)
            .query(UUID::class.java).single()

    private fun count(where: String): Int =
        jdbc.sql("SELECT count(*) FROM outbox_event WHERE $where").query(Int::class.java).single()

    private fun awaitConsumed(n: Int) {
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received >= n }
    }
}
