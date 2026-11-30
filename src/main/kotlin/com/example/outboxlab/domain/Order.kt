package com.example.outboxlab.domain

import java.util.UUID

@JvmInline
value class OrderId(val value: UUID) {
    override fun toString() = value.toString()

    companion object {
        fun new() = OrderId(UUID.randomUUID())
    }
}

enum class OrderStatus { PLACED, CANCELLED }

/**
 * The only aggregate in the lab (ADR-0001).
 *
 * [version] is the aggregate version: it equals the version of the last event the order
 * emitted, and it is the optimistic-concurrency token in the `orders` table. Keeping these
 * the same number is what makes `aggregate_version` strictly increasing in commit order,
 * which is a precondition of strict ordering (ADR-0005).
 */
data class Order(
    val id: OrderId,
    val customerId: String,
    val amountCents: Long,
    val status: OrderStatus,
    val version: Long,
) {
    fun cancel(reason: String): OrderChange {
        if (status != OrderStatus.PLACED) throw OrderNotCancellable(id, status)
        val next = copy(status = OrderStatus.CANCELLED, version = version + 1)
        return OrderChange(next, OrderCancelled(id, next.version, reason))
    }

    companion object {
        fun place(id: OrderId, customerId: String, amountCents: Long): OrderChange {
            require(customerId.isNotBlank()) { "customerId must not be blank" }
            require(amountCents > 0) { "amountCents must be positive, was $amountCents" }
            val order = Order(id, customerId, amountCents, OrderStatus.PLACED, version = 1)
            return OrderChange(order, OrderPlaced(id, order.version, customerId, amountCents))
        }
    }
}

/** A state transition: the new state plus the event that must be published for it. */
data class OrderChange(val order: Order, val event: OrderEvent)

class OrderNotCancellable(val orderId: OrderId, val status: OrderStatus) :
    RuntimeException("Order $orderId cannot be cancelled in status $status")
