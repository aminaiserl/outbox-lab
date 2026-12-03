package com.example.outboxlab.dispatch

import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.out.persistence.ClaimProperties
import com.example.outboxlab.adapter.out.persistence.JdbcOutboxRepository
import com.example.outboxlab.adapter.out.persistence.NotifyProperties
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.DispatchOutbox
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.application.port.out.OutboxEvent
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
import tools.jackson.databind.json.JsonMapper
import java.time.Duration
import java.time.OffsetDateTime
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.concurrent.thread
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * Deterministic interleavings of two dispatchers. Dispatcher A claims and *holds* its
 * transaction open on another thread; dispatcher B claims meanwhile. Each test pins one
 * argument from ADR-0003/0005 that the stress test can only sample.
 *
 * Control modes (E5, E5b) use their own repository instance with a switch turned off.
 */
@SpringBootTest(properties = ["outbox.strategy=none"])
@Import(TestcontainersConfiguration::class)
class ClaimConcurrencyTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val dispatch: DispatchOutbox,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val json: JsonMapper,
    @Autowired private val tx: TransactionTemplate,
) {

    private val correct get() = claims(ClaimProperties())

    @BeforeEach
    fun reset() {
        jdbc.sql("TRUNCATE orders, outbox_event").update()
        consumer.reset()
    }

    @Test
    fun `F7 - a concurrent dispatcher skips the held row and takes the others`() {
        val (o1, o2, o3) = List(3) { place() }
        val repo = correct

        HeldClaim(tx) { repo.claimBatch(1) }.use { a ->
            assertEquals(listOf(eventId(o1, 1)), a.claimed().ids())

            val b = tx.execute { repo.claimBatch(10) }

            assertEquals(setOf(eventId(o2, 1), eventId(o3, 1)), b.ids().toSet())
        }
    }

    @Test
    fun `ADR-0005 - while A holds Placed, B cannot claim Cancelled of the same order`() {
        val o7 = placeAndCancel()
        val other = place()
        val repo = correct

        HeldClaim(tx, finish = { held -> held.forEach { repo.markPublished(it.id) } }) { repo.claimBatch(1) }.use { a ->
            assertEquals(listOf(eventId(o7, 1)), a.claimed().ids())

            // A has not committed: B still sees Placed#7 as PENDING → Cancelled#7 not eligible.
            val b = tx.execute { repo.claimBatch(10) }
            assertEquals(listOf(eventId(other, 1)), b.ids())

            a.commit()
        }

        // After A commits PUBLISHED, the successor becomes eligible.
        val after = tx.execute { repo.claimBatch(10) }
        assertTrue(eventId(o7, 2) in after.ids())
    }

    @Test
    fun `E5b control - without strict ordering, B claims Cancelled while Placed is still in flight`() {
        val o7 = placeAndCancel()
        val unordered = claims(ClaimProperties(strictOrdering = false))

        HeldClaim(tx) { unordered.claimBatch(1) }.use { a ->
            assertEquals(listOf(eventId(o7, 1)), a.claimed().ids())

            val b = tx.execute { unordered.claimBatch(10) }

            // B may now send v2 before A sends v1: the violation ADR-0005 prevents.
            assertEquals(listOf(eventId(o7, 2)), b.ids())
        }
    }

    @Test
    fun `E5 control - without SKIP LOCKED, B blocks on A's row until A commits`() {
        val (o1, o2, o3) = List(3) { place() }
        val blocking = claims(ClaimProperties(skipLocked = false))

        HeldClaim(tx, finish = { held -> held.forEach { blocking.markPublished(it.id) } }) { blocking.claimBatch(1) }.use { a ->
            assertEquals(listOf(eventId(o1, 1)), a.claimed().ids())

            val b = CompletableFuture.supplyAsync { tx.execute { blocking.claimBatch(10) } }

            await().atMost(Duration.ofSeconds(5)).until { backendsWaitingOnLocks() >= 1 }
            assertFalse(b.isDone, "B should be blocked on A's row lock")

            a.commit()

            // B wakes up, re-checks A's row (now PUBLISHED, so it drops out) and returns the rest.
            assertEquals(setOf(eventId(o2, 1), eventId(o3, 1)), b.get(5, TimeUnit.SECONDS).ids().toSet())
        }
    }

    /**
     * F11: T1 starts first but commits last. Its created_at (transaction start) is older than
     * an event that has already been published — so a "created_at > last seen" high-water-mark
     * poller would have moved past it forever. Polling by status does not care.
     */
    @Test
    fun `F11 - an event committed late, with an older timestamp, is still delivered`() {
        val late = HeldClaim(tx) { placeOrder.place(PlaceOrderCommand("late", 100)) }
        val lateId = late.claimed()

        val early = place()
        assertEquals(1, dispatch.dispatchBatch(10).published) // only the committed one is visible

        late.commit()

        assertTrue(
            createdAt(lateId) < publishedAt(early),
            "late event must be older than an already-published one, or the scenario proves nothing",
        )
        assertEquals(1, dispatch.dispatchBatch(10).published)
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received >= 2 }
        DeliveryInvariants.assertNoLoss(jdbc, consumer.snapshot())
    }

    // --- helpers -------------------------------------------------------------------------

    private fun claims(props: ClaimProperties) = JdbcOutboxRepository(jdbc, json, props, events = {}, notify = NotifyProperties())

    private fun place(): OrderId = placeOrder.place(PlaceOrderCommand("c", 100))

    private fun placeAndCancel(): OrderId = place().also { cancelOrder.cancel(CancelOrderCommand(it, "x")) }

    private fun List<OutboxEvent>.ids() = map { it.id }

    private fun eventId(id: OrderId, version: Long): UUID =
        jdbc.sql("SELECT id FROM outbox_event WHERE aggregate_id = :id AND aggregate_version = :v")
            .param("id", id.value).param("v", version)
            .query(UUID::class.java).single()

    private fun createdAt(id: OrderId): OffsetDateTime =
        jdbc.sql("SELECT min(created_at) FROM outbox_event WHERE aggregate_id = :id")
            .param("id", id.value).query(OffsetDateTime::class.java).single()

    private fun publishedAt(id: OrderId): OffsetDateTime =
        jdbc.sql("SELECT max(published_at) FROM outbox_event WHERE aggregate_id = :id")
            .param("id", id.value).query(OffsetDateTime::class.java).single()

    private fun backendsWaitingOnLocks(): Int =
        jdbc.sql(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'",
        ).query(Int::class.java).single()
}

/**
 * Runs [claim] in a transaction on its own thread and keeps that transaction open (locks
 * held, writes uncommitted) until [commit]. [finish] runs inside the same transaction just
 * before it commits — e.g. marking the claimed rows PUBLISHED.
 */
private class HeldClaim<T : Any>(
    tx: TransactionTemplate,
    private val finish: (T) -> Unit = {},
    claim: () -> T,
) : AutoCloseable {
    private val result = CompletableFuture<T>()
    private val release = CountDownLatch(1)
    private val worker = thread(name = "held-claim") {
        try {
            tx.executeWithoutResult {
                val r = claim()
                result.complete(r)
                release.await(30, TimeUnit.SECONDS)
                finish(r)
            }
        } catch (e: Throwable) {
            result.completeExceptionally(e)
        }
    }

    fun claimed(): T = result.get(10, TimeUnit.SECONDS)

    fun commit() {
        release.countDown()
        worker.join(10_000)
    }

    override fun close() = commit()
}
