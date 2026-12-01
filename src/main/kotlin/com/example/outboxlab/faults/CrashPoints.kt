package com.example.outboxlab.faults

import org.springframework.stereotype.Component
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/**
 * Simulated crashes (ADR-0001: no real process kills — the in-memory queue would die with
 * the JVM). Code under test calls [hit] at a named point; when the point is armed, it throws
 * [SimulatedCrash], and the caller must abandon its in-flight work exactly as a dead process
 * would: nothing after the point happens, nothing is retried in-process.
 *
 * Lab instrumentation, like the FaultInjectingQueue: only adapters may use it.
 */
@Component
class CrashPoints {

    private class Arming(val remaining: AtomicInteger?, val probability: Double)

    private val armed = ConcurrentHashMap<CrashPoint, Arming>()
    private val crashes = AtomicLong()

    /** The next [times] hits of [point] crash. */
    fun arm(point: CrashPoint, times: Int = 1) {
        require(times > 0)
        armed[point] = Arming(AtomicInteger(times), 1.0)
    }

    /** Every hit of [point] crashes with [probability], until disarmed (experiments, E0/E6). */
    fun armRandomly(point: CrashPoint, probability: Double) {
        require(probability in 0.0..1.0)
        armed[point] = Arming(null, probability)
    }

    fun disarmAll() = armed.clear()

    /** Crashes simulated so far. */
    fun crashes(): Long = crashes.get()

    fun hit(point: CrashPoint) {
        val arming = armed[point] ?: return
        val crash = when (val remaining = arming.remaining) {
            null -> ThreadLocalRandom.current().nextDouble() < arming.probability
            else -> (remaining.getAndDecrement() > 0).also { if (!it) armed.remove(point, arming) }
        }
        if (crash) {
            crashes.incrementAndGet()
            throw SimulatedCrash(point)
        }
    }
}

enum class CrashPoint {
    /** The business transaction has committed; the after-commit listener has not sent yet (F2). */
    AFTER_COMMIT_BEFORE_SEND,
}

class SimulatedCrash(val point: CrashPoint) : RuntimeException("simulated crash at $point")
