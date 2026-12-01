package com.example.outboxlab.experiment

import com.example.outboxlab.adapter.out.queue.FaultInjectingQueue.Fault
import com.example.outboxlab.dispatch.DeliveryInvariants
import com.example.outboxlab.faults.CrashPoint
import org.junit.jupiter.api.MethodOrderer
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestMethodOrder
import java.time.Duration
import java.util.UUID

/**
 * The experiment matrix of `docs/lab-plan.md`. Measures; asserts nothing (methodology).
 * Each hypothesis below was written before the experiment was first run; the interpretation
 * of the numbers lives in `docs/findings.md`.
 *
 * Run all: `./gradlew experiment` (≈ 15 min). One: `./gradlew experiment --tests '*ExperimentMatrix.e7*'`.
 * E9 and the async half of E10 need Phase 7 (lease claim (b), async listener).
 */
@Tag("experiment")
@TestMethodOrder(MethodOrderer.MethodName::class)
class ExperimentMatrix {

    @Test
    fun e00_loss_under_faults() = Report.run(
        Experiment(
            "E0", "Loss under faults: S0 vs S1 vs S2",
            "With 5 % simulated crashes between commit and send (F2) and 5 % queue unavailability (F3), " +
                "S0 loses ≈ 10 % of events (both faults hit its only path; F2 does not exist for S1, which has no " +
                "after-commit step). S1 and S2 lose none; their failed sends show up as retries, not loss.",
            listOf("events", "delivered", "lost", "dead", "dup", "crashes", "p99 ms", "max ms", "drained"),
        ),
        listOf(s0(), s1(1000), s2()).map { props ->
            Variant(
                label(props), props, STEADY,
                setup = {
                    it.crashPoints.armRandomly(CrashPoint.AFTER_COMMIT_BEFORE_SEND, 0.05)
                    it.queue.inject(Fault.Unavailable, probability = 0.05)
                },
                extras = { mapOf("crashes" to "${it.lab.crashPoints.crashes()}") },
            )
        },
    )

    @Test
    fun e01_latency_slow_poller() = Report.run(
        Experiment(
            "E1", "Delivery latency: S1 (1 s) vs S2",
            "S1 p50 ≈ 500 ms (interval / 2), p99 ≈ 1 s. S2 delivers inside the request: p50 of a few ms, " +
                "and its command latency (cmd p50) grows by the send. S2's listener share ≈ 100 %.",
            LATENCY_COLUMNS,
        ),
        listOf(Variant("S1 1 s", s1(1000), STEADY), Variant("S2", s2(), STEADY)),
    )

    @Test
    fun e02_latency_fast_poller() = Report.run(
        Experiment(
            "E2", "Delivery latency: S1 (100 ms, 10 ms) vs S2",
            "Shortening the interval narrows the gap (S1 100 ms: p50 ≈ 50 ms) but S1 pays in empty polls: " +
                "at 40 events/s and a 10 ms interval, most polls find nothing (empty polls/s ≈ polls/s).",
            LATENCY_COLUMNS,
        ),
        listOf(
            Variant("S1 100 ms", s1(100), STEADY),
            Variant("S1 10 ms", s1(10), STEADY),
            Variant("S2", s2(), STEADY),
        ),
    )

    @Test
    fun e03_burst_throughput() = Report.run(
        Experiment(
            "E3", "Burst throughput: S1 vs S2",
            "Under a burst, throughput converges: both are bound by database round trips per event. S1 batches " +
                "(one claim per 100 events) and may even be faster; S2 pays a claim transaction per event and " +
                "lengthens every command.",
            listOf("events", "ev/s", "p50 ms", "p99 ms", "cmd p50 ms", "cmd p99 ms", "pool wait max ms", "listener share", "drained"),
        ),
        listOf(
            Variant("S1 100 ms", s1(100), BURST, writers = 8),
            Variant("S2", s2(), BURST, writers = 8),
        ),
    )

    @Test
    fun e04_concurrent_dispatchers() = Report.run(
        Experiment(
            "E4", "Three competing dispatchers",
            "With SKIP LOCKED and strict ordering: 0 duplicates (no double claims), 0 ordering violations, " +
                "work spread over all three workers. Under S2 the three recovery pollers (50 ms) also race the listener.",
            listOf("events", "dup", "order viol", "lost", "ev/s", "p99 ms", "per worker", "listener share", "drained"),
        ),
        listOf(
            Variant("S1 100 ms × 3", s1(100, dispatchers = 3), BURST, writers = 8, extras = ::perWorker),
            Variant("S2 + recovery 50 ms × 3", s2(50, dispatchers = 3), BURST, writers = 8, extras = ::perWorker),
        ),
    )

    @Test
    fun e05_without_skip_locked() = Report.run(
        Experiment(
            "E5", "Control: SKIP LOCKED removed",
            "Without SKIP LOCKED the three workers queue on each other's row locks (lock waiters > 0). After the " +
                "holder commits, a waiter re-checks its rows, finds them PUBLISHED and gets a short or empty batch: " +
                "throughput falls toward one dispatcher's, polls are wasted. Still no duplicates — correctness holds, " +
                "only concurrency is lost.",
            listOf("events", "ev/s", "p99 ms", "polls/s", "empty polls/s", "lock waiters max", "dup", "order viol", "per worker", "drained"),
        ),
        listOf(
            Variant("SKIP LOCKED", s1(100, dispatchers = 3), BURST, writers = 8, extras = ::perWorker),
            Variant("plain FOR UPDATE", s1(100, dispatchers = 3) + ("outbox.claim.skip-locked" to "false"), BURST, writers = 8, extras = ::perWorker),
            Variant("1 dispatcher (reference)", s1(100), BURST, writers = 8),
        ),
    )

    @Test
    fun e05b_without_strict_ordering() = Report.run(
        Experiment(
            "E5b", "Control: strict ordering disabled",
            "Without the NOT EXISTS predecessor check, Placed and Cancelled of one order can land in different " +
                "workers' batches; ordering violations > 0. With it: exactly 0.",
            listOf("events", "order viol", "dup", "lost", "ev/s", "drained"),
        ),
        listOf(
            Variant("strict ordering", s1(100, dispatchers = 3), BURST, writers = 8),
            Variant("no ordering check", s1(100, dispatchers = 3) + ("outbox.claim.strict-ordering" to "false"), BURST, writers = 8),
        ),
    )

    @Test
    fun e06_s2_crash_recovery() = Report.run(
        Experiment(
            "E6", "S2: crashes after commit, recovered by the poller",
            "With 5 % crashes before the hand-delivery, nothing is lost. Each crashed event waits for the recovery " +
                "poller: uniformly 0–5 s, mean ≈ 2.5 s. Its Cancelled sibling waits too (not eligible while Placed is " +
                "pending, ADR-0004), so ≈ 2 slow events per crash.",
            listOf("events", "lost", "crashes", "slow events", "slow mean ms", "p50 ms", "p99 ms", "max ms", "listener share", "drained"),
        ),
        listOf(
            Variant(
                "S2, recovery 5 s", s2(), STEADY,
                setup = { it.crashPoints.armRandomly(CrashPoint.AFTER_COMMIT_BEFORE_SEND, 0.05) },
                extras = { run ->
                    val slow = run.latenciesMs().filter { it > SLOW_PATH_MS }
                    mapOf(
                        "crashes" to "${run.lab.crashPoints.crashes()}",
                        "slow events" to "${slow.size}",
                        "slow mean ms" to Runner.ms(slow.average().takeIf { slow.isNotEmpty() }),
                    )
                },
            ),
        ),
    )

    @Test
    fun e07_outage_drain() = Report.run(
        Experiment(
            "E7", "Queue outage for 30 s: drain time",
            "Both strategies lose nothing and drain afterwards, but the trigger hardly matters: drain time is set by " +
                "the backoff the oldest events have reached when the queue returns. After 30 s of failures an event is " +
                "at attempt 9 with a 25.6 s delay, so the backlog takes up to ≈ 25 s to drain under S1 and S2 alike.",
            listOf("events", "lost", "dead", "dup", "drain s", "max attempts", "oldest pending max s", "p99 ms", "max ms", "drained"),
        ),
        listOf("S1 1 s" to s1(1000), "S2" to s2()).map { (label, props) ->
            Variant(
                label, props, Load.Steady(20, Duration.ofSeconds(40)),
                timeline = listOf(
                    Step(Duration.ofSeconds(5), "outage") { it.queue.inject(Fault.Unavailable) },
                    Step(Duration.ofSeconds(35), "recovered") { it.queue.clear() },
                ),
                drainTimeout = Duration.ofSeconds(90),
                extras = { run ->
                    val recovered = run.marks.getValue("recovered")
                    val lastOld = run.receipts
                        .filter { r -> run.starts[r.aggregateId to r.aggregateVersion]?.let { it < recovered } == true }
                        .maxOfOrNull { it.atNanos }
                    mapOf(
                        "drain s" to (lastOld?.let { "%.1f".format((it - recovered) / 1e9) } ?: "—"),
                        "max attempts" to "${run.lab.jdbc.sql("SELECT max(attempts) FROM outbox_event").query(Int::class.java).single()}",
                    )
                },
            )
        },
    )

    @Test
    fun e08_ack_lost_duplicates() = Report.run(
        Experiment(
            "E8", "Lost acknowledgements: duplicates",
            "With 5 % of acknowledgements lost, ≈ 5 % of events arrive twice (5.3 %: a retry can lose its ack " +
                "again) under both S1 and S2. The trigger is irrelevant — duplicates come from the claim model's " +
                "send-then-mark gap, which both share. Zero loss.",
            listOf("events", "delivered", "dup", "dup %", "lost", "p99 ms", "drained"),
        ),
        listOf("S1 1 s" to s1(1000), "S2" to s2()).map { (label, props) ->
            Variant(label, props, STEADY, setup = { it.queue.inject(Fault.AckLost, probability = 0.05) })
        },
    )

    @Test
    fun e10a_slow_queue_double_hold() = Report.run(
        Experiment(
            "E10a", "Slow queue (20 ms/send): synchronous S2 and the double connection hold",
            "ADR-0004, predictions 1 and 2. S2 adds the send to every command. Each S2 command holds two " +
                "connections (business, still bound in AFTER_COMMIT, plus the claim): with 4 writers and a pool of " +
                "10 that fits; with 12 writers, 10 commands each hold one connection and wait for a second — a stall " +
                "until connection-timeout (5 s), pool timeouts > 0, and the timed-out hand-offs fall to recovery. " +
                "S1 keeps commands fast but delivers at one dispatcher's pace (≤ 50 events/s), so latency grows instead.",
            listOf("events", "lost", "cmd p50 ms", "cmd p99 ms", "cmd failed", "pool wait max ms", "pool timeouts", "listener share", "p99 ms", "ev/s", "drained"),
        ),
        listOf(
            Variant("S2, 4 writers", s2(), Load.Burst(300), writers = 4, setup = ::slowQueue, drainTimeout = Duration.ofSeconds(60)),
            Variant("S2, 12 writers", s2(), Load.Burst(300), writers = 12, setup = ::slowQueue, drainTimeout = Duration.ofSeconds(60)),
            Variant("S1 1 s, 12 writers", s1(1000), Load.Burst(300), writers = 12, setup = ::slowQueue, drainTimeout = Duration.ofSeconds(60)),
        ),
    )

    @Test
    fun e11_poison_event() = Report.run(
        Experiment(
            "E11", "A poison event",
            "One order's Placed is always rejected. It is retried with backoff for ≈ 51 s (0.1 + 0.2 + … + 25.6 s), " +
                "then goes DEAD; its Cancelled is held back that long, then delivered — 1 gap at the consumer. " +
                "All other orders are unaffected (their p99 equals the no-fault baseline of E1).",
            listOf("events", "lost", "dead", "gaps", "poisoned v2 s", "others p99 ms", "others max ms", "drained"),
        ),
        listOf("S1 1 s" to s1(1000), "S2" to s2()).map { (label, props) ->
            Variant(
                label, props, STEADY,
                customer = { if (it == 0) POISON else "c-$it" },
                setup = { it.queue.inject(Fault.Reject) { m -> m.aggregateVersion == 1L && m.payload.contains(POISON) } },
                drainTimeout = Duration.ofSeconds(120),
                extras = { run ->
                    val poisoned = run.lab.jdbc.sql("SELECT aggregate_id FROM outbox_event WHERE status = 'DEAD'")
                        .query(UUID::class.java).list().toSet()
                    val v2 = run.latenciesMs { it.aggregateId in poisoned && it.aggregateVersion == 2L }
                    val others = run.latenciesMs { it.aggregateId !in poisoned }
                    mapOf(
                        "poisoned v2 s" to (v2.singleOrNull()?.let { "%.1f".format(it / 1000) } ?: "—"),
                        "others p99 ms" to Runner.ms(Runner.percentile(others, 0.99)),
                        "others max ms" to Runner.ms(others.maxOrNull()),
                    )
                },
            )
        },
    )

    @Test
    fun e12_watermark_poller() {
        var watermark: WatermarkPoller? = null
        val lateCommits = Load.Steady(30, Duration.ofSeconds(20))
        val holdEveryTenth: (Int) -> Long = { if (it % 10 == 0) 300 else 0 }
        Report.run(
            Experiment(
                "E12", "Late commits: watermark poller vs status poller",
                "Every 10th order's transaction stays open 300 ms after its insert, while 3 writers keep committing. " +
                    "A poller that tracks max(created_at) moves past those rows before they become visible and never " +
                    "reads them: it misses a share of the late commits. The status-based S1 poller misses nothing.",
                listOf("events", "delivered", "lost", "drained"),
            ),
            listOf(
                Variant(
                    "watermark poller (50 ms)", mapOf("outbox.strategy" to "none"), lateCommits, writers = 3,
                    holdOpenMs = holdEveryTenth,
                    setup = { watermark = WatermarkPoller(it.jdbc) },
                    extras = { run ->
                        Thread.sleep(500) // let it read the last commits
                        val seen = watermark!!.seen().also { watermark!!.close() }
                        val committed = DeliveryInvariants.committedEventIds(run.lab.jdbc)
                        mapOf("delivered" to "${seen.size}", "lost" to "${(committed - seen).size}")
                    },
                ),
                Variant("S1 status poller (100 ms)", s1(100), lateCommits, writers = 3, holdOpenMs = holdEveryTenth),
            ),
        )
    }

    private companion object {
        // Sized for the lab machine (docs/findings.md, environment): its Dockerised PostgreSQL
        // saturates at ≈ 120–250 transactions/s, and an S2 order costs four. Steady load must
        // stay well below that, or every latency number measures queueing in the database.
        val STEADY = Load.Steady(20, Duration.ofSeconds(20))
        val BURST = Load.Burst(1000)
        const val POISON = "poison"
        const val SLOW_PATH_MS = 200.0

        val LATENCY_COLUMNS = listOf(
            "events", "p50 ms", "p99 ms", "max ms", "cmd p50 ms", "cmd p99 ms", "polls/s", "empty polls/s", "listener share", "drained",
        )

        fun s0() = mapOf("outbox.strategy" to "s0")

        fun s1(intervalMs: Long, dispatchers: Int = 1) = mapOf(
            "outbox.strategy" to "s1",
            "outbox.polling.interval-ms" to "$intervalMs",
            "outbox.polling.dispatchers" to "$dispatchers",
        )

        fun s2(recoveryIntervalMs: Long = 5000, dispatchers: Int = 1) = mapOf(
            "outbox.strategy" to "s2",
            "outbox.polling.recovery-interval-ms" to "$recoveryIntervalMs",
            "outbox.polling.dispatchers" to "$dispatchers",
        )

        fun label(props: Map<String, String>) = when (props["outbox.strategy"]) {
            "s0" -> "S0"
            "s1" -> "S1 ${props["outbox.polling.interval-ms"]} ms"
            else -> "S2"
        }

        fun perWorker(run: Run) = mapOf("per worker" to (run.lab.poller?.publishedByWorker()?.joinToString(" / ") ?: "—"))

        fun slowQueue(lab: Lab) = lab.queue.inject(Fault.Slow(20))
    }
}
