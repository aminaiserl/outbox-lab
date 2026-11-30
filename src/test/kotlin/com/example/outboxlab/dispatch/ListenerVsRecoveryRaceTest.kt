package com.example.outboxlab.dispatch

import com.example.outboxlab.LabReset
import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue.Fault
import com.example.outboxlab.application.port.`in`.DispatchOutbox
import com.example.outboxlab.application.port.`in`.DispatchResult
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.consumer.VerifyingConsumer
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/**
 * F8 (ADR-0004): the S2 listener (`dispatchOne`) and the recovery poller (`dispatchBatch`)
 * race for the same event. Because both go through the same claim primitive, whoever is
 * second either skips the locked row or finds it PUBLISHED — exactly one send.
 *
 * Interleaving is forced with a SLOW send: the first path holds the row lock for the whole
 * send (claim model (a)); the test waits until its transaction is visibly open in
 * `pg_stat_activity` before starting the second path.
 */
@SpringBootTest(properties = ["outbox.strategy=none"])
@Import(TestcontainersConfiguration::class)
class ListenerVsRecoveryRaceTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val dispatch: DispatchOutbox,
    @Autowired private val queue: FaultInjectingQueue,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {

    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `F8 - recovery poller is mid-send, the listener skips the event`() {
        val eventId = placeOne()
        queue.inject(Fault.Slow(1_500))

        val recovery = CompletableFuture.supplyAsync { dispatch.dispatchBatch(10) }
        awaitOpenClaim()

        assertFalse(dispatch.dispatchOne(eventId), "listener must skip the row the poller holds")
        assertFalse(recovery.isDone, "listener returned without waiting for the poller's lock")
        assertEquals(1, recovery.get(5, TimeUnit.SECONDS).published)

        queue.clear()
        assertFalse(dispatch.dispatchOne(eventId), "a late listener finds it PUBLISHED")
        assertExactlyOneDelivery()
    }

    @Test
    fun `F8 - listener is mid-send, the recovery poller skips the event`() {
        val eventId = placeOne()
        queue.inject(Fault.Slow(1_500))

        val listener = CompletableFuture.supplyAsync { dispatch.dispatchOne(eventId) }
        awaitOpenClaim()

        assertEquals(DispatchResult.EMPTY, dispatch.dispatchBatch(10))
        assertFalse(listener.isDone)
        assertEquals(true, listener.get(5, TimeUnit.SECONDS))

        queue.clear()
        assertEquals(DispatchResult.EMPTY, dispatch.dispatchBatch(10))
        assertExactlyOneDelivery()
    }

    private fun placeOne(): UUID {
        val id = placeOrder.place(PlaceOrderCommand("c", 100))
        return jdbc.sql("SELECT id FROM outbox_event WHERE aggregate_id = :id")
            .param("id", id.value).query(UUID::class.java).single()
    }

    /** A claim transaction holding its lock while the send is in progress shows up as 'idle in transaction'. */
    private fun awaitOpenClaim() {
        await().atMost(Duration.ofSeconds(5)).until {
            jdbc.sql(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'",
            ).query(Int::class.java).single() >= 1
        }
    }

    private fun assertExactlyOneDelivery() {
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received >= 1 }
        val consumed = consumer.snapshot()
        assertEquals(1, consumed.received)
        assertEquals(0, consumed.duplicates)
    }
}
