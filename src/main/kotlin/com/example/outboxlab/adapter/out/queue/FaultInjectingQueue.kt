package com.example.outboxlab.adapter.out.queue

import com.example.outboxlab.application.port.out.MessageQueue
import com.example.outboxlab.application.port.out.QueueMessage
import org.springframework.context.annotation.Primary
import org.springframework.stereotype.Component
import java.util.concurrent.ThreadLocalRandom

/**
 * Decorator in front of [InMemoryMessageQueue] that misbehaves on request (ADR-0002). With
 * no faults injected it is a transparent pass-through, so it is always in the chain and
 * experiments can switch faults on and off at runtime.
 *
 * Each fault is described only by its effect on the publish call — which is all the
 * dispatcher can ever observe (ADR-0001):
 *
 * | Fault       | Stored? | publish()          | Scenario |
 * |-------------|---------|--------------------|----------|
 * | Unavailable | no      | throws             | F3       |
 * | AckLost     | yes     | throws             | F4       |
 * | Slow(ms)    | yes     | returns, late      | F10      |
 * | Reject      | no      | throws             | F9       |
 */
@Primary
@Component
class FaultInjectingQueue(private val delegate: InMemoryMessageQueue) : MessageQueue {

    sealed interface Fault {
        data object Unavailable : Fault
        data object AckLost : Fault
        data class Slow(val millis: Long) : Fault
        data object Reject : Fault
    }

    private class Rule(
        val fault: Fault,
        val matches: (QueueMessage) -> Boolean,
        val probability: Double,
        var remaining: Int?,
    )

    private val rules = mutableListOf<Rule>()

    /**
     * Applies [fault] to messages that [matches], with the given [probability], at most [times]
     * times (null = until [clear]). The first applicable rule wins.
     */
    fun inject(
        fault: Fault,
        times: Int? = null,
        probability: Double = 1.0,
        matches: (QueueMessage) -> Boolean = { true },
    ) = synchronized(rules) {
        require(probability in 0.0..1.0)
        require(times == null || times > 0)
        rules += Rule(fault, matches, probability, times)
    }

    fun clear() = synchronized(rules) { rules.clear() }

    override fun publish(message: QueueMessage) {
        when (val fault = faultFor(message)) {
            null -> delegate.publish(message)
            Fault.Unavailable -> throw QueueUnavailableException()
            Fault.AckLost -> {
                delegate.publish(message)
                throw AcknowledgementLostException()
            }
            is Fault.Slow -> {
                Thread.sleep(fault.millis)
                delegate.publish(message)
            }
            Fault.Reject -> throw MessageRejectedException(message.eventType)
        }
    }

    private fun faultFor(message: QueueMessage): Fault? = synchronized(rules) {
        val rule = rules.firstOrNull { rule ->
            rule.matches(message) && (rule.probability >= 1.0 || ThreadLocalRandom.current().nextDouble() < rule.probability)
        } ?: return null
        rule.remaining?.let { left ->
            if (left <= 1) rules.remove(rule) else rule.remaining = left - 1
        }
        rule.fault
    }
}

sealed class QueueException(message: String) : RuntimeException(message)

class QueueUnavailableException : QueueException("queue unavailable")

class AcknowledgementLostException : QueueException("acknowledgement lost (message may have been stored)")

class MessageRejectedException(eventType: String) : QueueException("message rejected: $eventType")
