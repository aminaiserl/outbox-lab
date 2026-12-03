package com.example.outboxlab.experiment

import com.example.outboxlab.TestcontainersConfiguration
import com.example.outboxlab.adapter.out.persistence.OutboxBacklogMetrics
import com.example.outboxlab.application.port.`in`.CancelOrderCommand
import com.example.outboxlab.application.port.`in`.PlaceOrderCommand
import com.example.outboxlab.consumer.Receipt
import com.example.outboxlab.dispatch.DeliveryInvariants
import org.springframework.jdbc.core.simple.JdbcClient
import org.springframework.jdbc.datasource.DriverManagerDataSource
import java.time.Duration
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.math.ceil

sealed interface Load {
    val label: String

    /** Open-loop: order k is due at k / rate, whether or not earlier orders have finished. */
    data class Steady(val ordersPerSecond: Int, val duration: Duration) : Load {
        override val label get() = "steady $ordersPerSecond orders/s × ${duration.seconds} s"
    }

    /** Closed-loop: the writers issue [orders] as fast as they can. */
    data class Burst(val orders: Int) : Load {
        override val label get() = "burst of $orders orders"
    }
}

/** Something done to the running lab [at] this long after load start; [mark] names the moment. */
class Step(val at: Duration, val mark: String, val action: (Lab) -> Unit)

/** One configuration of one experiment. Every order is `place` then `cancel`: two events, versions 1 and 2. */
class Variant(
    val label: String,
    val properties: Map<String, String>,
    val load: Load,
    val writers: Int = 4,
    val setup: (Lab) -> Unit = {},
    val timeline: List<Step> = emptyList(),
    /** Customer id of order k — lets a fault rule pick out specific orders (E11). */
    val customer: (Int) -> String = { "c-$it" },
    /** How long order k's `place` transaction stays open after its writes (E12). 0 = commit at once. */
    val holdOpenMs: (Int) -> Long = { 0 },
    val drainTimeout: Duration = Duration.ofSeconds(30),
    /** Variant-specific metrics, computed before the lab is closed; they override standard ones. */
    val extras: (Run) -> Map<String, String> = { emptyMap() },
) {
    val strategy: String get() = properties.getValue("outbox.strategy")
}

data class Sample(val atNanos: Long, val pending: Long, val oldestPendingAgeMs: Long, val lockWaiters: Int)

/** Everything one variant run observed. All times are `System.nanoTime()`. */
class Run(
    val variant: Variant,
    val lab: Lab,
    val loadStart: Long,
    val loadEnd: Long,
    val drainEnd: Long,
    val drained: Boolean,
    val starts: Map<Pair<UUID, Long>, Long>,
    val useCaseNanos: List<Long>,
    val failedCommands: Int,
    val samples: List<Sample>,
    val marks: Map<String, Long>,
    val receipts: List<Receipt>,
) {
    /** Command issued → first receipt, per delivered event we have a start time for. */
    fun latenciesMs(include: (Receipt) -> Boolean = { true }): List<Double> =
        receipts.filter(include).mapNotNull { r ->
            starts[r.aggregateId to r.aggregateVersion]?.let { (r.atNanos - it) / 1e6 }
        }
}

object Runner {

    private val postgres = TestcontainersConfiguration.postgres

    /**
     * Observation path that does not touch the application's pool: a fresh connection per
     * query, so sampling never competes with the system for connections (E10a measures that).
     */
    private val observer = JdbcClient.create(DriverManagerDataSource(postgres.jdbcUrl, postgres.username, postgres.password))
    private val backlog = OutboxBacklogMetrics(observer)

    fun run(variant: Variant): Map<String, String> {
        println("  ▶ ${variant.label}: ${variant.load.label}, ${variant.writers} writers")
        Lab.start(variant.properties).use { lab ->
            val run = execute(variant, lab)
            val result = measure(run) + variant.extras(run)
            println("    ${result.entries.joinToString { "${it.key}=${it.value}" }}")
            return result
        }
    }

    private fun execute(variant: Variant, lab: Lab): Run {
        variant.setup(lab)
        // Rows a setup seeded (E15) were never sent to this consumer; draining must not wait for them.
        val seeded = deliverable()
        val starts = ConcurrentHashMap<Pair<UUID, Long>, Long>()
        val useCase = ConcurrentLinkedQueue<Long>()
        val failed = AtomicInteger()
        val samples = ConcurrentLinkedQueue<Sample>()
        val marks = ConcurrentHashMap<String, Long>()

        val sampler = Executors.newSingleThreadScheduledExecutor { r -> Thread(r, "lab-sampler").apply { isDaemon = true } }
        sampler.scheduleAtFixedRate({ samples += sample() }, 0, 200, TimeUnit.MILLISECONDS)

        val loadStart = System.nanoTime()
        val timeline = Executors.newSingleThreadScheduledExecutor()
        variant.timeline.forEach { step ->
            timeline.schedule({ step.action(lab); marks[step.mark] = System.nanoTime() }, step.at.toMillis(), TimeUnit.MILLISECONDS)
        }

        fun issue(k: Int) {
            val t0 = System.nanoTime()
            val id = try {
                val command = PlaceOrderCommand(variant.customer(k), 100L + k)
                val hold = variant.holdOpenMs(k)
                if (hold > 0) {
                    lab.tx.execute { lab.placeOrder.place(command).also { Thread.sleep(hold) } }!!
                } else {
                    lab.placeOrder.place(command)
                }
            } catch (_: Exception) {
                failed.incrementAndGet(); return
            }
            val t1 = System.nanoTime()
            starts[id.value to 1L] = t0; useCase += t1 - t0
            try {
                lab.cancelOrder.cancel(CancelOrderCommand(id, "experiment"))
            } catch (_: Exception) {
                failed.incrementAndGet(); return
            }
            starts[id.value to 2L] = t1; useCase += System.nanoTime() - t1
        }

        val next = AtomicInteger()
        Executors.newFixedThreadPool(variant.writers).use { writers ->
            repeat(variant.writers) {
                writers.submit {
                    while (true) {
                        val k = next.getAndIncrement()
                        when (val load = variant.load) {
                            is Load.Burst -> if (k >= load.orders) break
                            is Load.Steady -> {
                                val due = loadStart + k * 1_000_000_000L / load.ordersPerSecond
                                if (due - loadStart >= load.duration.toNanos()) break
                                val wait = due - System.nanoTime()
                                if (wait > 0) TimeUnit.NANOSECONDS.sleep(wait)
                            }
                        }
                        issue(k)
                    }
                }
            }
        }
        val loadEnd = System.nanoTime()
        timeline.shutdown()
        timeline.awaitTermination(10, TimeUnit.MINUTES)

        val (drained, drainEnd) = awaitDrained(variant, lab, seeded)
        sampler.shutdownNow()
        return Run(
            variant, lab, loadStart, loadEnd, drainEnd, drained, starts, useCase.toList(), failed.get(),
            samples.sortedBy { it.atNanos }, marks, lab.consumer.receipts(),
        )
    }

    private fun sample(): Sample {
        val b = backlog.read()
        val lockWaiters = observer.sql("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'")
            .query(Int::class.java).single()
        return Sample(System.nanoTime(), b.pending, b.oldestPendingAgeMs, lockWaiters)
    }

    /**
     * S1/S2: nothing pending and every deliverable event received. S0 and `none` never empty the
     * outbox (nothing marks rows), so for them: the consumer has gone quiet for a second.
     */
    private fun deliverable(): Int =
        observer.sql("SELECT count(*) FROM outbox_event WHERE status <> 'DEAD'").query(Int::class.java).single()

    private fun awaitDrained(variant: Variant, lab: Lab, seeded: Int): Pair<Boolean, Long> {
        val deadline = System.nanoTime() + variant.drainTimeout.toNanos()
        var lastCount = -1
        var quietSince = System.nanoTime()
        while (System.nanoTime() < deadline) {
            val received = lab.consumer.snapshot().distinctEventIds.size
            val done = when (variant.strategy) {
                "s1", "s2" -> {
                    backlog.read().pending == 0L && received >= deliverable() - seeded
                }
                else -> {
                    if (received != lastCount) { lastCount = received; quietSince = System.nanoTime() }
                    System.nanoTime() - quietSince > 1_000_000_000L
                }
            }
            if (done) return true to System.nanoTime()
            Thread.sleep(100)
        }
        return false to System.nanoTime()
    }

    private fun measure(run: Run): Map<String, String> {
        val lab = run.lab
        val consumed = lab.consumer.snapshot()
        val committed = observer.sql("SELECT count(*) FROM outbox_event").query(Int::class.java).single()
        val dead = observer.sql("SELECT count(*) FROM outbox_event WHERE status = 'DEAD'").query(Int::class.java).single()
        val lost = DeliveryInvariants.lostEventIds(observer, consumed).size
        val latency = run.latenciesMs()
        val useCaseMs = run.useCaseNanos.map { it / 1e6 }
        val runSeconds = (run.drainEnd - run.loadStart) / 1e9
        val lastReceipt = run.receipts.maxOfOrNull { it.atNanos }
        val acquire = lab.metrics.find("hikaricp.connections.acquire").timer()
        val listener = lab.listener?.published()
        val poller = lab.poller?.published()

        return linkedMapOf(
            "events" to "$committed",
            "delivered" to "${consumed.distinctEventIds.size}",
            "lost" to "$lost",
            "dead" to "$dead",
            "dup" to "${consumed.duplicates}",
            "dup %" to pct(consumed.duplicates, consumed.distinctEventIds.size),
            "order viol" to "${consumed.orderingViolations}",
            "gaps" to "${consumed.gaps}",
            "p50 ms" to ms(percentile(latency, 0.50)),
            "p99 ms" to ms(percentile(latency, 0.99)),
            "max ms" to ms(latency.maxOrNull()),
            "ev/s" to (lastReceipt?.let { "%.0f".format(consumed.distinctEventIds.size / ((it - run.loadStart) / 1e9)) } ?: "—"),
            "cmd p50 ms" to ms(percentile(useCaseMs, 0.50)),
            "cmd p99 ms" to ms(percentile(useCaseMs, 0.99)),
            "cmd failed" to "${run.failedCommands}",
            "polls/s" to (lab.poller?.let { "%.1f".format(it.polls() / runSeconds) } ?: "—"),
            "empty polls/s" to (lab.poller?.let { "%.1f".format(it.emptyPolls() / runSeconds) } ?: "—"),
            "leases lost" to (lab.leaseDispatcher?.leasesLost()?.toString() ?: "—"),
            "dropped" to (lab.listener?.dropped()?.toString() ?: "—"),
            "listener share" to if (listener != null && poller != null) pct(listener.toInt(), (listener + poller).toInt()) else "—",
            "pool wait max ms" to ms(acquire?.max(TimeUnit.MILLISECONDS)),
            "pool timeouts" to "%.0f".format(lab.counter("hikaricp.connections.timeout")),
            "oldest pending max s" to "%.1f".format((run.samples.maxOfOrNull { it.oldestPendingAgeMs } ?: 0) / 1000.0),
            "lock waiters max" to "${run.samples.maxOfOrNull { it.lockWaiters } ?: 0}",
            "drained" to if (run.drained) "yes" else "NO (timeout)",
        )
    }

    fun percentile(values: List<Double>, p: Double): Double? {
        if (values.isEmpty()) return null
        val sorted = values.sorted()
        return sorted[(ceil(p * sorted.size).toInt() - 1).coerceIn(0, sorted.lastIndex)]
    }

    fun ms(value: Double?): String = when {
        value == null -> "—"
        value >= 100 -> "%.0f".format(value)
        else -> "%.1f".format(value)
    }

    fun pct(part: Int, whole: Int): String = if (whole == 0) "—" else "%.1f %%".format(100.0 * part / whole)
}
