package com.example.outboxlab.application.service

import com.example.outboxlab.application.port.`in`.CancelOrder
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.OrderNotFound
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.application.port.out.OrderRepository
import com.example.outboxlab.application.port.out.OutboxRepository
import com.example.outboxlab.domain.Order
import com.example.outboxlab.domain.OrderId
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional

/**
 * The state change and its outbox row are written in one transaction. That is the whole
 * point of the pattern: there is no state in which one exists without the other.
 */
@Service
class OrderService(
    private val orders: OrderRepository,
    private val outbox: OutboxRepository,
) : PlaceOrder, CancelOrder {

    @Transactional
    override fun place(command: PlaceOrderCommand): OrderId {
        val change = Order.place(OrderId.new(), command.customerId, command.amountCents)
        orders.insert(change.order)
        outbox.append(change.event)
        return change.order.id
    }

    @Transactional
    override fun cancel(command: CancelOrderCommand) {
        val order = orders.findById(command.orderId) ?: throw OrderNotFound(command.orderId)
        val change = order.cancel(command.reason)
        orders.update(change.order, expectedVersion = order.version)
        outbox.append(change.event)
    }
}
