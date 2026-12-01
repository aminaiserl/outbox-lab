# ADR-0006: Retry with capped exponential backoff; DEAD events do not block successors

Status: accepted · 2026-11-30

## Context

A failed send leaves the row `PENDING` (ADR-0003). Without bookkeeping, it is retried on
every poll forever, and a permanently failing event (poison) holds back every later event
of its aggregate (ADR-0005, head-of-line blocking). ADR-0005 left the poison policy open.

## Decision

**Retry.** Every failed send is retried — the queue SPI gives no reliable way to tell
transient from permanent failures (an exception does not even prove non-delivery). Inside
the claim transaction, still holding the row lock:

```
attempts        += 1
last_error       = <exception>
next_attempt_at  = clock_timestamp() + min(base · 2^(attempts−1), cap)
status           = 'DEAD' if attempts >= max-attempts
```

Defaults: base 100 ms, cap 30 s, max-attempts 10 (`outbox.retry.*`). No jitter: a single
JVM with a handful of dispatchers cannot produce a meaningful retry storm. The claim query
additionally requires `next_attempt_at <= now()`.

`clock_timestamp()` rather than `now()`: `now()` is the start of the claim transaction, so
with a slow send (F10) the backoff would already be partly consumed when the row unlocks.

**Batches continue past a failure.** A batch holds at most one event per aggregate
(ADR-0005), so a failed event cannot be overtaken by its own successor within the batch,
and an unrelated poisoned event must not stall the others.

**Poison policy: skip.** Only `PENDING` predecessors block a successor. Once `Placed#7` is
`DEAD`, `Cancelled#7` becomes eligible and is delivered.

## Consequences

- Liveness over order: the consumer can receive `OrderCancelled#7` without ever receiving
  `OrderPlaced#7`. The `VerifyingConsumer` counts this as a **gap** (not an ordering
  violation — nothing is delivered *before* its predecessor; the predecessor never comes).
  Consumers must tolerate events for aggregates they have not seen.
- Head-of-line blocking still exists *while* the predecessor is retrying: the aggregate is
  stalled for the sum of all backoffs (≈ 51 s with the defaults) before it is released.
  **Phase 6 (E7, E11):** only with a poller much faster than the backoff. A retry happens at
  the first poll *after* the backoff expires, so the effective delay is `max(backoff, poll
  interval)`: measured 58 s under S1 (1 s) and 90 s under S2 (5 s recovery).
- "No loss" now means: every committed event is consumed **or** is `DEAD`. `DEAD` rows are
  a visible, queryable loss by policy; they are replayed by resetting `status`, `attempts`
  and `next_attempt_at` (manually, no tooling in the lab).
- Replaying a `DEAD` predecessor after its successor went out *will* produce an ordering
  violation at the consumer. That is the price of the skip policy and is accepted.
- With `ACK_LOST`, retries create duplicates (F4). Retrying is what turns an ambiguous
  failure into at-least-once.
