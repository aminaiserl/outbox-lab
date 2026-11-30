package com.example.outboxlab.domain

sealed interface OrderEvent {
    val orderId: OrderId

    /** Version of the order after this event; strictly increasing per order (ADR-0005). */
    val aggregateVersion: Long
}

data class OrderPlaced(
    override val orderId: OrderId,
    override val aggregateVersion: Long,
    val customerId: String,
    val amountCents: Long,
) : OrderEvent

data class OrderCancelled(
    override val orderId: OrderId,
    override val aggregateVersion: Long,
    val reason: String,
) : OrderEvent
