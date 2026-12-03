package com.example.outboxlab.adapter.`in`.trigger

import com.example.outboxlab.adapter.out.persistence.NotifyProperties
import org.postgresql.PGConnection
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.SmartLifecycle
import org.springframework.stereotype.Component
import java.sql.Connection
import javax.sql.DataSource

/**
 * `LISTEN/NOTIFY` doorbell for the poller (E13): ADR-0004's option (i), which S2 rejected in
 * favour of hand-delivery. The bell carries no event and no claim — it only makes the poller
 * drain now, through the usual batch claim. So it can never cause a duplicate or an ordering
 * problem, and a missed bell (listener down, connection lost) costs only latency: the regular
 * ticks still run.
 *
 * Holds one pooled connection for as long as it runs (LISTEN is per session).
 */
@Component
@ConditionalOnProperty(name = ["outbox.notify.enabled"], havingValue = "true")
class NotifyDoorbell(
    private val dataSource: DataSource,
    private val poller: PollingTrigger,
    private val props: NotifyProperties,
) : SmartLifecycle {

    private val log = LoggerFactory.getLogger(javaClass)
    @Volatile private var running = false
    private var thread: Thread? = null

    override fun start() {
        running = true
        thread = Thread.ofPlatform().name("outbox-doorbell").daemon().start(::listen)
    }

    private fun listen() {
        while (running) {
            try {
                dataSource.connection.use { connection -> listenOn(connection) }
            } catch (e: Exception) {
                if (running) log.warn("Doorbell connection lost, reconnecting: {}", e.toString())
                Thread.sleep(1000)
            }
        }
    }

    private fun listenOn(connection: Connection) {
        connection.autoCommit = true
        connection.createStatement().use { it.execute("LISTEN ${props.channel}") }
        val pg = connection.unwrap(PGConnection::class.java)
        while (running) {
            val notifications = pg.getNotifications(500) // blocks up to 500 ms
            if (!notifications.isNullOrEmpty()) poller.wake()
        }
    }

    override fun stop() {
        running = false
        thread?.join(2000)
    }

    override fun isRunning() = running

    // Start after the poller (its executor must exist), stop before it.
    override fun getPhase() = Int.MAX_VALUE - 1
}
