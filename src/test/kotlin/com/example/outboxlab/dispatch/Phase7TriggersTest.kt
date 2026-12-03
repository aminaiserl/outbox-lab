package com.example.outboxlab.dispatch

import com.example.outboxlab.LabReset
import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.`in`.trigger.AfterCommitTrigger
import com.example.outboxlab.adapter.`in`.trigger.PollingTrigger
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue.Fault
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.application.port.`in`.PurgeOutbox
import com.example.outboxlab.consumer.VerifyingConsumer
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
import kotlin.test.assertTrue

/** Async S2 hand-off (E10b): the request does not wait; a full pool drops, recovery delivers. */
@SpringBootTest(
    properties = [
        "outbox.strategy=s2", "outbox.polling.recovery-interval-ms=3600000",
        "outbox.handoff.mode=async", "outbox.handoff.threads=1", "outbox.handoff.queue-capacity=1",
    ],
)
@Import(TestcontainersConfiguration::class)
@DirtiesContext
class AsyncHandoffTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val listener: AfterCommitTrigger,
    @Autowired private val recovery: PollingTrigger,
    @Autowired private val queue: FaultInjectingQueue,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {
    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `the hand-off runs off the request thread - a slow queue does not slow the command`() {
        queue.inject(Fault.Slow(1000), times = 1)
        val started = System.nanoTime()

        placeOrder.place(PlaceOrderCommand("c", 100))

        assertTrue((System.nanoTime() - started) / 1_000_000 < 900, "the command did not wait for the send")
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received == 1 }
    }

    @Test
    fun `a full hand-off pool drops work - the recovery poller delivers it, nothing is lost`() {
        val droppedBefore = listener.dropped()
        queue.inject(Fault.Slow(300)) // one worker, one queue slot: the rest is dropped

        repeat(6) { placeOrder.place(PlaceOrderCommand("c-$it", 100)) }

        assertTrue(listener.dropped() - droppedBefore >= 3, "dropped: ${listener.dropped() - droppedBefore}")
        await().atMost(Duration.ofSeconds(5)).until { listener.published() + listener.dropped() - droppedBefore >= 6 }
        recovery.runOnce()
        await().atMost(Duration.ofSeconds(10)).until { consumer.snapshot().distinctEventIds.size == 6 }
        DeliveryInvariants.assertNoLoss(jdbc, consumer.snapshot())
        assertEquals(0, consumer.snapshot().duplicates)
    }
}

/**
 * LISTEN/NOTIFY doorbell (E13). The regular poll is hourly, so anything delivered within
 * seconds was delivered because the bell rang.
 */
@SpringBootTest(properties = ["outbox.strategy=s1", "outbox.polling.interval-ms=3600000", "outbox.notify.enabled=true"])
@Import(TestcontainersConfiguration::class)
@DirtiesContext
class NotifyDoorbellTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val tx: TransactionTemplate,
    @Autowired private val lab: LabReset,
) {
    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `a commit rings the bell - the poller delivers at once instead of at the next tick`() {
        placeOrder.place(PlaceOrderCommand("c", 100))

        await().atMost(Duration.ofSeconds(3)).until { consumer.snapshot().received == 1 }
    }

    @Test
    fun `a rolled-back transaction rings no bell - its NOTIFY is discarded with it`() {
        assertFailsWith<IllegalStateException> {
            tx.executeWithoutResult {
                placeOrder.place(PlaceOrderCommand("c", 100))
                error("rollback")
            }
        }
        placeOrder.place(PlaceOrderCommand("c", 100)) // a real commit, to prove the bell works

        await().atMost(Duration.ofSeconds(3)).until { consumer.snapshot().received == 1 }
        DeliveryInvariants.assertNoPhantoms(jdbc, consumer.snapshot())
    }
}

/** Retention: only old PUBLISHED rows go; PENDING and DEAD stay, however old. */
@SpringBootTest(properties = ["outbox.strategy=none", "outbox.cleanup.retention=1h", "outbox.cleanup.batch-size=2"])
@Import(TestcontainersConfiguration::class)
class OutboxCleanupTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val purge: PurgeOutbox,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {
    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `purges old published events in batches, keeps recent, pending and dead ones`() {
        repeat(9) { placeOrder.place(PlaceOrderCommand("c-$it", 100)) }
        val ids = jdbc.sql("SELECT id FROM outbox_event ORDER BY created_at").query(java.util.UUID::class.java).list()
        fun set(range: IntRange, sql: String) = jdbc.sql("UPDATE outbox_event SET $sql WHERE id IN (:ids)")
            .param("ids", ids.slice(range)).update()
        set(0..4, "status = 'PUBLISHED', published_at = now() - interval '2 hours'") // 5 old: purged (3 batches of 2)
        set(5..5, "status = 'PUBLISHED', published_at = now() - interval '10 minutes'") // recent: kept
        set(6..6, "status = 'DEAD', created_at = now() - interval '2 days'") // dead: kept
        set(7..8, "created_at = now() - interval '2 days'") // pending: kept

        assertEquals(5, purge.purge())

        assertEquals(4, jdbc.sql("SELECT count(*) FROM outbox_event").query(Int::class.java).single())
        assertEquals(0, purge.purge())
    }
}
