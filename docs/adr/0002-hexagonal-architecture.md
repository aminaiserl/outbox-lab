# ADR-0002: Hexagonal architecture, queue as SPI, plain JDBC

Status: accepted · 2026-11-30

## Decision

Single Gradle module, layered by package:

```
com.example.outboxlab
├── domain/                  Order, OrderEvent — pure Kotlin, no Spring, no SQL
├── application/
│   ├── port/in/             PlaceOrder, CancelOrder, DispatchOutbox (use cases)
│   ├── port/out/            OrderRepository, OutboxRepository, MessageQueue (SPI)
│   └── service/             OrderService, OutboxDispatcher
├── adapter/
│   ├── in/web/              OrderController
│   ├── in/trigger/          PollingTrigger, AfterCommitTrigger, RecoveryPoller
│   ├── out/persistence/     JDBC repositories
│   └── out/queue/           InMemoryMessageQueue, FaultInjectingQueue
└── consumer/                VerifyingConsumer (measurement instrument)
```

Dependency rule: `domain` ← `application` ← `adapter`. Never the other way.
Enforced by `architecture/ArchitectureTest` (ArchUnit).

**Triggers are driving adapters.** Polling, after-commit and recovery are all just inbound
adapters invoking the same `DispatchOutbox` use case. This is what keeps the strategy
comparison fair: strategies differ only in *when* the use case is invoked.

**Queue SPI contract** — the most important line of code in the lab:

```kotlin
interface MessageQueue {
    /**
     * Returns normally ONLY if the queue has accepted the message.
     * Throws otherwise — but an exception does NOT prove the message
     * was not stored (the acknowledgement may have been lost).
     */
    fun publish(message: QueueMessage)
}
```

Implementations: `InMemoryMessageQueue` (FIFO, always correct) and `FaultInjectingQueue`,
a decorator with modes `UNAVAILABLE`, `ACK_LOST` (store, then throw), `SLOW(ms)`, `REJECT`.

**Persistence: plain JDBC (`JdbcClient`), no JPA.** The outbox depends on exact control of
SQL (`FOR UPDATE SKIP LOCKED`, DB-side `now()`) and of flush/commit timing, which JPA hides.

## Pragmatic compromises

- Packages, not Gradle modules — module ceremony teaches nothing about the outbox.
- `@Transactional` is allowed on application services. Abstracting transactions behind a
  custom port is purist overhead for a lab.
- How S2's trigger learns about a new event without the application layer depending on
  Spring events: the persistence adapter publishes an `OutboxEventAppended` Spring event on
  insert (inside the business transaction), and the `AfterCommitTrigger` (S2) and
  `NaiveAfterCommitPublisher` (S0) adapters listen with `@TransactionalEventListener(AFTER_COMMIT)`.
- Crashes are simulated with named `CrashPoints` (package `faults`), usable by adapters only.
