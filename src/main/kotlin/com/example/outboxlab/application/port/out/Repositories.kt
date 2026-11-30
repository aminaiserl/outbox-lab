package com.example.outboxlab.application.port.out

import com.example.outboxlab.domain.Order
import com.example.outboxlab.domain.OrderEvent
import com.example.outboxlab.domain.OrderId

interface OrderRepository {
    fun insert(order: Order)

    fun findById(id: OrderId): Order?

    /**
     * Persists [order] only if the stored version is still [expectedVersion].
     * @throws ConcurrentOrderModification otherwise.
     */
    fun update(order: Order, expectedVersion: Long)
}

class ConcurrentOrderModification(val orderId: OrderId, val expectedVersion: Long) :
    RuntimeException("Order $orderId was modified concurrently (expected version $expectedVersion)")

/**
 * Write side of the outbox. MUST be called inside the business transaction: the event row
 * commits or rolls back together with the state change that produced it (F1).
 */
interface OutboxRepository {
    fun append(event: OrderEvent)
}
