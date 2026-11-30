package com.example.outboxlab.adapter.out.persistence

import com.example.outboxlab.application.port.out.ConcurrentOrderModification
import com.example.outboxlab.application.port.out.OrderRepository
import com.example.outboxlab.domain.Order
import com.example.outboxlab.domain.OrderId
import com.example.outboxlab.domain.OrderStatus
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.stereotype.Repository
import java.util.UUID

@Repository
class JdbcOrderRepository(private val jdbc: JdbcClient) : OrderRepository {

    override fun insert(order: Order) {
        jdbc.sql(
            """
            INSERT INTO orders (id, customer_id, amount_cents, status, version)
            VALUES (:id, :customerId, :amountCents, :status, :version)
            """,
        )
            .param("id", order.id.value)
            .param("customerId", order.customerId)
            .param("amountCents", order.amountCents)
            .param("status", order.status.name)
            .param("version", order.version)
            .update()
    }

    override fun findById(id: OrderId): Order? =
        jdbc.sql("SELECT id, customer_id, amount_cents, status, version FROM orders WHERE id = :id")
            .param("id", id.value)
            .query { rs, _ ->
                Order(
                    id = OrderId(rs.getObject("id", UUID::class.java)),
                    customerId = rs.getString("customer_id"),
                    amountCents = rs.getLong("amount_cents"),
                    status = OrderStatus.valueOf(rs.getString("status")),
                    version = rs.getLong("version"),
                )
            }
            .optional()
            .orElse(null)

    override fun update(order: Order, expectedVersion: Long) {
        val updated = jdbc.sql(
            """
            UPDATE orders
               SET status = :status, version = :version, updated_at = now()
             WHERE id = :id AND version = :expectedVersion
            """,
        )
            .param("id", order.id.value)
            .param("status", order.status.name)
            .param("version", order.version)
            .param("expectedVersion", expectedVersion)
            .update()
        if (updated == 0) throw ConcurrentOrderModification(order.id, expectedVersion)
    }
}
