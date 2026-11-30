package com.example.outboxlab.domain

import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class OrderTest {

    private val id = OrderId.new()

    @Test
    fun `place emits OrderPlaced at version 1`() {
        val change = Order.place(id, "c-1", 1500)

        assertEquals(Order(id, "c-1", 1500, OrderStatus.PLACED, 1), change.order)
        assertEquals(OrderPlaced(id, 1, "c-1", 1500), change.event)
    }

    @Test
    fun `cancel emits OrderCancelled at version 2`() {
        val placed = Order.place(id, "c-1", 1500).order

        val change = placed.cancel("changed my mind")

        assertEquals(OrderStatus.CANCELLED, change.order.status)
        assertEquals(2, change.order.version)
        assertEquals(OrderCancelled(id, 2, "changed my mind"), change.event)
    }

    @Test
    fun `event version always equals the resulting order version`() {
        val placed = Order.place(id, "c-1", 1500)
        val cancelled = placed.order.cancel("x")

        assertEquals(placed.order.version, placed.event.aggregateVersion)
        assertEquals(cancelled.order.version, cancelled.event.aggregateVersion)
    }

    @Test
    fun `a cancelled order cannot be cancelled again`() {
        val cancelled = Order.place(id, "c-1", 1500).order.cancel("x").order

        assertFailsWith<OrderNotCancellable> { cancelled.cancel("again") }
    }

    @Test
    fun `rejects invalid input`() {
        assertFailsWith<IllegalArgumentException> { Order.place(id, " ", 1500) }
        assertFailsWith<IllegalArgumentException> { Order.place(id, "c-1", 0) }
    }
}
