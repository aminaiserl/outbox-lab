package com.example.outboxlab.dispatch

import com.example.outboxlab.LabReset
import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.DispatchOutbox
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.application.port.out.OutboxLeases
import com.example.outboxlab.application.service.LeaseOutboxDispatcher
import com.example.outboxlab.consumer.VerifyingConsumer
import com.example.outboxlab.domain.OrderId
import org.awaitility.Awaitility.await
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.annotation.DirtiesContext
import java.time.Duration
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Claim model (b), ADR-0007, driven by hand. */
@SpringBootTest(properties = ["outbox.strategy=none", "outbox.dispatch.claim-model=lease"])
@Import(TestcontainersConfiguration::class)
class LeaseClaimTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val dispatch: DispatchOutbox,
    @Autowired private val leases: OutboxLeases,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {

    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `the lease dispatcher is the one wired, and it delivers and releases the lease`() {
        assertTrue(dispatch is LeaseOutboxDispatcher)
        repeat(3) { place() }

        assertEquals(3, dispatch.dispatchBatch(10).published)

        assertEquals(3, count("status = 'PUBLISHED' AND claimed_by IS NULL AND claimed_until IS NULL"))
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received == 3 }
        DeliveryInvariants.assertNoLoss(jdbc, consumer.snapshot())
    }

    @Test
    fun `F6 under (b) - a dead holder's lease blocks the row until it expires, then it is delivered`() {
        place()
        val dead = UUID.randomUUID()
        assertEquals(1, leases.leaseBatch(10, Duration.ofMillis(300), dead).size) // ... and the holder dies

        assertEquals(0, dispatch.dispatchBatch(10).claimed, "the lease is still valid")

        await().atMost(Duration.ofSeconds(5)).until { dispatch.dispatchBatch(10).published == 1 }
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received == 1 }
    }

    @Test
    fun `an expired lease taken over by another dispatcher - the old holder's mark matches nothing`() {
        place()
        val slow = UUID.randomUUID()
        val event = leases.leaseBatch(10, Duration.ofMillis(1), slow).single()
        Thread.sleep(20) // lease expires while "slow" is still sending

        assertEquals(1, dispatch.dispatchBatch(10).published, "taken over and sent by someone else")
        assertEquals(0, leases.markPublished(listOf(event.id), slow), "the old holder no longer holds it")
        assertEquals(false, leases.markFailed(event.id, slow, 1, Duration.ZERO, "late"))
        assertEquals(1, count("status = 'PUBLISHED' AND attempts = 0"), "the late writes changed nothing")
    }

    @Test
    fun `strict ordering - a successor cannot be leased while its predecessor is pending, even leased`() {
        val id = place()
        cancelOrder.cancel(CancelOrderCommand(id, "x"))
        val holder = UUID.randomUUID()
        val placed = leases.leaseBatch(10, Duration.ofMinutes(1), holder).single()
        assertEquals(1L, placed.aggregateVersion)

        assertEquals(0, dispatch.dispatchBatch(10).claimed, "Cancelled waits for Placed")
        assertNull(leases.leaseOne(versionId(id, 2), Duration.ofMinutes(1), UUID.randomUUID()))

        assertEquals(1, leases.markPublished(listOf(placed.id), holder))
        assertNotNull(leases.leaseOne(versionId(id, 2), Duration.ofMinutes(1), UUID.randomUUID()))
    }

    private fun place(): OrderId = placeOrder.place(PlaceOrderCommand("c", 100))

    private fun versionId(id: OrderId, version: Long): UUID =
        jdbc.sql("SELECT id FROM outbox_event WHERE aggregate_id = :id AND aggregate_version = :v")
            .param("id", id.value).param("v", version).query(UUID::class.java).single()

    private fun count(where: String) =
        jdbc.sql("SELECT count(*) FROM outbox_event WHERE $where").query(Int::class.java).single()
}

/** S2 on claim model (b): the listener's lease must commit although it runs in AFTER_COMMIT (ADR-0004, prediction 3). */
@SpringBootTest(
    properties = [
        "outbox.strategy=s2", "outbox.dispatch.claim-model=lease", "outbox.polling.recovery-interval-ms=3600000",
        // Not autocommit: with it, a write joining the finished transaction would be committed by accident (ADR-0004).
        "spring.datasource.hikari.auto-commit=false",
    ],
)
@Import(TestcontainersConfiguration::class)
@DirtiesContext
class LeaseHandDeliveryTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {
    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `the listener leases, sends and marks in transactions of its own`() {
        val id = placeOrder.place(PlaceOrderCommand("c", 100))

        val status = jdbc.sql("SELECT status FROM outbox_event WHERE aggregate_id = :id")
            .param("id", id.value).query(String::class.java).single()
        assertEquals("PUBLISHED", status)
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received == 1 }
    }
}
