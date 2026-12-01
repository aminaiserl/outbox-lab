package com.example.outboxlab.adapter.`in`.trigger

import com.example.outboxlab.adapter.out.persistence.OutboxEventAppended
import com.example.outboxlab.application.port.`in`.DispatchOutbox
import com.example.outboxlab.application.port.out.MessageQueue
import com.example.outboxlab.application.port.out.QueueMessage
import com.example.outboxlab.faults.CrashPoint
import com.example.outboxlab.faults.CrashPoints
import com.example.outboxlab.faults.SimulatedCrash
import io.micrometer.core.instrument.FunctionCounter
import io.micrometer.core.instrument.MeterRegistry
import org.slf4j.LoggerFactory
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.stereotype.Component
import org.springframework.transaction.event.TransactionPhase
import org.springframework.transaction.event.TransactionalEventListener
import java.util.concurrent.atomic.AtomicLong

/**
 * Strategy S2 (ADR-0004): after the business transaction commits, hand-deliver *this* event
 * through the same claim primitive the recovery poller uses. Runs synchronously on the
 * request thread (E10 compares an async variant).
 *
 * Never throws: the business transaction is already committed, so an exception here would
 * only make a successful request look failed. Anything that goes wrong is left to the
 * recovery poller — that is what it is for.
 */
@Component
@ConditionalOnProperty(name = ["outbox.strategy"], havingValue = "s2")
class AfterCommitTrigger(
    private val dispatch: DispatchOutbox,
    private val crashPoints: CrashPoints,
    metrics: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val published = AtomicLong()
    private val notSent = AtomicLong()

    init {
        FunctionCounter.builder("outbox.dispatch.published", published) { it.get().toDouble() }
            .tag("path", "listener").register(metrics)
        FunctionCounter.builder("outbox.handoff.not.sent", notSent) { it.get().toDouble() }.register(metrics)
    }

    /** Events this listener sent itself (the S2 listener-vs-recovery share, Phase 6). */
    fun published(): Long = published.get()

    /** Hand-offs that ended without a send: not eligible, lost a race, failed, or crashed. */
    fun notSent(): Long = notSent.get()

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    fun onAppended(appended: OutboxEventAppended) {
        try {
            crashPoints.hit(CrashPoint.AFTER_COMMIT_BEFORE_SEND)
            // false = not eligible (predecessor pending), already sent, held by the recovery
            // poller (F8), or the send failed and was scheduled for retry.
            if (dispatch.dispatchOne(appended.event.id)) published.incrementAndGet() else notSent.incrementAndGet()
        } catch (crash: SimulatedCrash) {
            notSent.incrementAndGet()
            log.warn("{} — event {} left for the recovery poller", crash.message, appended.event.id)
        } catch (e: Exception) {
            notSent.incrementAndGet()
            log.warn("Hand-delivery of {} failed, left for the recovery poller: {}", appended.event.id, e.toString())
        }
    }
}

/**
 * Strategy S0 — the control group (ADR-0001). Publishes straight from the after-commit hook;
 * nothing ever reads the outbox, so any failure between commit and send is a permanent loss.
 * The outbox rows are still written (the service always writes them), but here they serve
 * only as the ledger of what *should* have been delivered.
 */
@Component
@ConditionalOnProperty(name = ["outbox.strategy"], havingValue = "s0")
class NaiveAfterCommitPublisher(
    private val queue: MessageQueue,
    private val crashPoints: CrashPoints,
    metrics: MeterRegistry,
) {
    private val log = LoggerFactory.getLogger(javaClass)
    private val published = AtomicLong()
    private val lost = AtomicLong()

    init {
        FunctionCounter.builder("outbox.dispatch.published", published) { it.get().toDouble() }
            .tag("path", "naive").register(metrics)
        FunctionCounter.builder("outbox.naive.lost", lost) { it.get().toDouble() }.register(metrics)
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    fun onAppended(appended: OutboxEventAppended) {
        val e = appended.event
        try {
            crashPoints.hit(CrashPoint.AFTER_COMMIT_BEFORE_SEND)
            queue.publish(QueueMessage(e.id, e.aggregateId, e.aggregateVersion, e.eventType, e.payload))
            published.incrementAndGet()
        } catch (failure: Exception) {
            lost.incrementAndGet()
            log.error("S0: event {} is LOST ({})", e.id, failure.toString())
        }
    }
}
