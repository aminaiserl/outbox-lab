package com.example.outboxlab.dispatch

import com.example.outboxlab.LabReset
import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue
import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue.Fault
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
import java.time.Duration
import java.util.UUID
import kotlin.test.assertEquals

/**
 * S0, the control group (ADR-0001): the same faults that S2 survives (see [S2DeliveryTest])
 * lose events here, permanently — there is no second path. This is the loss the outbox
 * exists to prevent. Expected to *violate* the no-loss invariant; the tests assert that.
 */
@SpringBootTest(properties = ["outbox.strategy=s0"])
@Import(TestcontainersConfiguration::class)
class S0LossTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val queue: FaultInjectingQueue,
    @Autowired private val crashPoints: CrashPoints,
    @Autowired private val consumer: VerifyingConsumer,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val lab: LabReset,
) {

    @BeforeEach
    fun reset() = lab.reset()

    @Test
    fun `without faults, S0 delivers`() {
        place()
        await().atMost(Duration.ofSeconds(5)).until { consumer.snapshot().received == 1 }
        DeliveryInvariants.assertNoLoss(jdbc, consumer.snapshot())
    }

    @Test
    fun `F2 - crash between commit and send - the event is lost for good`() {
        crashPoints.arm(CrashPoint.AFTER_COMMIT_BEFORE_SEND)
        val lost = eventId(place())

        assertStaysLost(lost)
    }

    @Test
    fun `F3 - queue unavailable once - the event is lost, the next one goes through`() {
        queue.inject(Fault.Unavailable, times = 1)
        val lost = eventId(place())
        place()

        assertStaysLost(lost, alsoReceived = 1)
    }

    private fun assertStaysLost(event: UUID, alsoReceived: Int = 0) {
        // Nothing else could deliver it under S0; give the consumer ample time to prove it.
        await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2))
            .until { consumer.snapshot().received == alsoReceived }
        assertEquals(setOf(event), DeliveryInvariants.lostEventIds(jdbc, consumer.snapshot()))
    }

    private fun place(): OrderId = placeOrder.place(PlaceOrderCommand("c", 100))

    private fun eventId(id: OrderId): UUID =
        jdbc.sql("SELECT id FROM outbox_event WHERE aggregate_id = :id")
            .param("id", id.value).query(UUID::class.java).single()
}
