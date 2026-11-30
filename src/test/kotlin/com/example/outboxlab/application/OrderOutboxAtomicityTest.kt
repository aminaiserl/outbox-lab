package com.example.outboxlab.application

import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.domain.OrderId
import com.example.outboxlab.domain.OrderNotCancellable
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.transaction.support.TransactionTemplate
import java.util.UUID
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/**
 * F1 — the business write and the outbox write are atomic: both commit or neither does.
 * Checked from both directions: the business side fails, and the outbox side fails.
 * No trigger runs, so rows stay PENDING and can be asserted.
 */
@SpringBootTest(properties = ["outbox.strategy=none"])
@Import(TestcontainersConfiguration::class)
class OrderOutboxAtomicityTest(
    @Autowired private val placeOrder: PlaceOrder,
    @Autowired private val cancelOrder: CancelOrder,
    @Autowired private val jdbc: JdbcClient,
    @Autowired private val tx: TransactionTemplate,
) {

    @BeforeEach
    fun cleanTables() {
        jdbc.sql("TRUNCATE orders, outbox_event").update()
    }

    @Test
    fun `placing an order commits the order and one pending OrderPlaced event`() {
        val id = placeOrder.place(PlaceOrderCommand("c-1", 1500))

        assertEquals(OrderRow("PLACED", 1), order(id))
        assertEquals(listOf(EventRow("OrderPlaced", 1, "PENDING")), events(id))
        assertEquals(id.value.toString(), payloadField(id, 1, "orderId"))
    }

    @Test
    fun `cancelling an order commits the new state and one OrderCancelled event`() {
        val id = placeOrder.place(PlaceOrderCommand("c-1", 1500))

        cancelOrder.cancel(CancelOrderCommand(id, "changed my mind"))

        assertEquals(OrderRow("CANCELLED", 2), order(id))
        assertEquals(
            listOf(EventRow("OrderPlaced", 1, "PENDING"), EventRow("OrderCancelled", 2, "PENDING")),
            events(id),
        )
    }

    @Test
    fun `F1 - rollback after both writes leaves neither the order nor the event`() {
        var id: OrderId? = null

        assertFailsWith<SimulatedFailure> {
            tx.executeWithoutResult {
                id = placeOrder.place(PlaceOrderCommand("c-1", 1500)) // joins the outer transaction
                throw SimulatedFailure()
            }
        }

        assertEquals(null, order(id!!))
        assertEquals(0, countAll("outbox_event"))
    }

    @Test
    fun `F1 - failing outbox write rolls back the state change`() {
        val id = placeOrder.place(PlaceOrderCommand("c-1", 1500))
        // Occupy (aggregate_id, version 2) so that the OrderCancelled insert violates the
        // unique constraint — *after* the orders UPDATE has already been executed.
        jdbc.sql(
            """
            INSERT INTO outbox_event (id, aggregate_type, aggregate_id, aggregate_version, event_type, payload)
            VALUES (:id, 'Order', :aggregateId, 2, 'Squatter', '{}')
            """,
        ).param("id", UUID.randomUUID()).param("aggregateId", id.value).update()

        assertFailsWith<DataIntegrityViolationException> {
            cancelOrder.cancel(CancelOrderCommand(id, "changed my mind"))
        }

        assertEquals(OrderRow("PLACED", 1), order(id))
        assertEquals(
            listOf(EventRow("OrderPlaced", 1, "PENDING"), EventRow("Squatter", 2, "PENDING")),
            events(id),
        )
    }

    @Test
    fun `a rejected command writes nothing`() {
        val id = placeOrder.place(PlaceOrderCommand("c-1", 1500))
        cancelOrder.cancel(CancelOrderCommand(id, "first"))

        assertFailsWith<OrderNotCancellable> { cancelOrder.cancel(CancelOrderCommand(id, "second")) }

        assertEquals(OrderRow("CANCELLED", 2), order(id))
        assertEquals(2, events(id).size)
    }

    private class SimulatedFailure : RuntimeException("simulated failure after both writes")

    private data class OrderRow(val status: String, val version: Long)

    private data class EventRow(val type: String, val version: Long, val status: String)

    private fun order(id: OrderId): OrderRow? =
        jdbc.sql("SELECT status, version FROM orders WHERE id = :id")
            .param("id", id.value)
            .query { rs, _ -> OrderRow(rs.getString("status"), rs.getLong("version")) }
            .optional().orElse(null)

    private fun events(id: OrderId): List<EventRow> =
        jdbc.sql(
            """
            SELECT event_type, aggregate_version, status FROM outbox_event
             WHERE aggregate_id = :id ORDER BY aggregate_version
            """,
        )
            .param("id", id.value)
            .query { rs, _ -> EventRow(rs.getString(1), rs.getLong(2), rs.getString(3)) }
            .list()

    private fun payloadField(id: OrderId, version: Long, field: String): String? =
        jdbc.sql(
            "SELECT payload ->> :field FROM outbox_event WHERE aggregate_id = :id AND aggregate_version = :v",
        )
            .param("field", field).param("id", id.value).param("v", version)
            .query(String::class.java).single()

    private fun countAll(table: String): Int =
        jdbc.sql("SELECT count(*) FROM $table").query(Int::class.java).single()
}
