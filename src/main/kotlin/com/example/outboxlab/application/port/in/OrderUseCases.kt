package com.example.outboxlab.application.port.`in`

import com.example.outboxlab.domain.OrderId

interface PlaceOrder {
    fun place(command: PlaceOrderCommand): OrderId
}

data class PlaceOrderCommand(val customerId: String, val amountCents: Long)

interface CancelOrder {
    fun cancel(command: CancelOrderCommand)
}

data class CancelOrderCommand(val orderId: OrderId, val reason: String)

class OrderNotFound(val orderId: OrderId) : RuntimeException("Order $orderId not found")
