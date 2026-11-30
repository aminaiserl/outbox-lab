package com.example.outboxlab.faults

import org.springframework.stereotype.Component
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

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

    private val armed = ConcurrentHashMap<CrashPoint, AtomicInteger>()

    /** The next [times] hits of [point] crash. */
    fun arm(point: CrashPoint, times: Int = 1) {
        require(times > 0)
        armed[point] = AtomicInteger(times)
    }

    fun disarmAll() = armed.clear()

    fun hit(point: CrashPoint) {
        val remaining = armed[point] ?: return
        if (remaining.getAndDecrement() > 0) throw SimulatedCrash(point)
        armed.remove(point, remaining)
    }
}

enum class CrashPoint {
    /** The business transaction has committed; the after-commit listener has not sent yet (F2). */
    AFTER_COMMIT_BEFORE_SEND,
}

class SimulatedCrash(val point: CrashPoint) : RuntimeException("simulated crash at $point")
