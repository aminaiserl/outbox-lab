package com.example.outboxlab.dispatch

import com.example.outboxlab.LabReset
import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.application.port.`in`.PlaceOrder
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.domain.OrderId
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.test.annotation.DirtiesContext
import org.springframework.transaction.PlatformTransactionManager
import org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRED
import org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW
import org.springframework.transaction.support.TransactionSynchronization
import org.springframework.transaction.support.TransactionSynchronizationManager
import org.springframework.transaction.support.TransactionTemplate
import kotlin.test.assertEquals

/**
 * ADR-0004, prediction 3: "A DB write in AFTER_COMMIT without REQUIRES_NEW is silently never
 * committed." Each test performs the write the S2 listener performs (mark the event
 * PUBLISHED) from an afterCommit callback and observes the outcome afterwards.
 *
 * Finding: the prediction holds only for pools that are *not* in autocommit mode. With the
 * Spring Boot / Hikari default (`auto-commit: true`) the REQUIRED write joins the finished
 * transaction, runs in an implicit PostgreSQL transaction, and is then committed *by
 * accident* when DataSourceTransactionManager restores `autoCommit = true` during cleanup
 * (JDBC: switching autocommit on commits pending work). Either way the write is outside any
 * transaction the code controls; only REQUIRES_NEW is correct in both configurations.
 */
abstract class AfterCommitWriteProbe(
    private val placeOrder: PlaceOrder,
    private val jdbc: JdbcClient,
    private val txManager: PlatformTransactionManager,
    private val lab: LabReset,
) {
    @BeforeEach
    fun reset() = lab.reset()

    /** Places an order, then marks its event PUBLISHED from afterCommit with [propagation]. Returns the resulting status. */
    protected fun statusAfterWriteInAfterCommit(propagation: Int): String {
        var placed: OrderId? = null
        TransactionTemplate(txManager).executeWithoutResult {
            val id = placeOrder.place(PlaceOrderCommand("c", 100)).also { placed = it }
            TransactionSynchronizationManager.registerSynchronization(
                object : TransactionSynchronization {
                    override fun afterCommit() {
                        TransactionTemplate(txManager).apply { propagationBehavior = propagation }.executeWithoutResult {
                            jdbc.sql("UPDATE outbox_event SET status = 'PUBLISHED' WHERE aggregate_id = :id")
                                .param("id", id.value).update()
                        }
                    }
                },
            )
        }
        // Read in a fresh transaction, so this also works when the pool is not in autocommit mode.
        return TransactionTemplate(txManager).execute {
            jdbc.sql("SELECT status FROM outbox_event WHERE aggregate_id = :id")
                .param("id", placed!!.value).query(String::class.java).single()
        }
    }
}

@SpringBootTest(properties = ["outbox.strategy=none"])
@Import(TestcontainersConfiguration::class)
class AfterCommitPropagationTest(
    @Autowired placeOrder: PlaceOrder,
    @Autowired jdbc: JdbcClient,
    @Autowired txManager: PlatformTransactionManager,
    @Autowired lab: LabReset,
) : AfterCommitWriteProbe(placeOrder, jdbc, txManager, lab) {

    @Test
    fun `REQUIRES_NEW in afterCommit commits its write`() {
        assertEquals("PUBLISHED", statusAfterWriteInAfterCommit(PROPAGATION_REQUIRES_NEW))
    }

    @Test
    fun `REQUIRED in afterCommit, autocommit pool (Boot default) - committed by accident on autocommit restore`() {
        assertEquals("PUBLISHED", statusAfterWriteInAfterCommit(PROPAGATION_REQUIRED))
    }
}

@SpringBootTest(properties = ["outbox.strategy=none", "spring.datasource.hikari.auto-commit=false"])
@Import(TestcontainersConfiguration::class)
@DirtiesContext
class AfterCommitPropagationWithoutAutoCommitTest(
    @Autowired placeOrder: PlaceOrder,
    @Autowired jdbc: JdbcClient,
    @Autowired txManager: PlatformTransactionManager,
    @Autowired lab: LabReset,
) : AfterCommitWriteProbe(placeOrder, jdbc, txManager, lab) {

    @Test
    fun `REQUIRES_NEW in afterCommit commits its write`() {
        assertEquals("PUBLISHED", statusAfterWriteInAfterCommit(PROPAGATION_REQUIRES_NEW))
    }

    @Test
    fun `REQUIRED in afterCommit, non-autocommit pool - silently lost (rolled back when the connection returns)`() {
        assertEquals("PENDING", statusAfterWriteInAfterCommit(PROPAGATION_REQUIRED))
    }
}
