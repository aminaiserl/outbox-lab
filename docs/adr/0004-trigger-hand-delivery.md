# ADR-0004: S2 trigger — the after-commit listener hand-delivers the event

Status: accepted · 2026-11-30

## Context

In strategy S2, Spring invokes a listener after the business transaction commits. Options:

- **(i) Doorbell** — listener only wakes the dispatcher, which runs the generic batch claim.
- **(ii) Hand-delivery** — listener dispatches *this specific event* immediately.

## Decision

**(ii) Hand-delivery.**

## Consequences

**Two send paths now exist** (listener and recovery poller). To keep them from producing
extra duplicates, both MUST go through the same claim primitive. The dispatcher core exposes:

```
dispatchOne(eventId)   // used by the listener
dispatchBatch(limit)   // used by poller (S1) and recovery poller (S2)
```

Both apply the same rules: `status = 'PENDING'`, ordering eligibility (ADR-0005),
`FOR UPDATE SKIP LOCKED`. Whoever loses a race skips; whoever arrives after a successful
send sees `PUBLISHED` and does nothing.

**The listener runs synchronously on the request thread** (initial setting). Predictions to
verify in Phase 5:

1. Send latency is added to HTTP response latency. **Confirmed (E1):** command p50 13.7 → 29.9 ms.
2. **Double connection hold.** In `AFTER_COMMIT`, Spring has committed the business
   transaction but has *not yet released its connection*. The claim transaction
   (`REQUIRES_NEW`) needs a second connection. So each request briefly holds two
   connections; with 10 concurrent requests and a pool of 10, every request can hold one
   and wait for another → stall until `connection-timeout`. Combined with ADR-0003 and a
   slow queue this should be easy to reproduce.
   **Confirmed (E10a):** 12 writers, pool 10, 20 ms sends → command p50 4965 ms (the 5 s
   `connection-timeout`), 193 pool timeouts, 4 events/s; with 4 writers, normal. A cliff, not
   a slope: under synchronous S2 the pool must exceed 2 × concurrent requests.
3. A DB write in `AFTER_COMMIT` without `REQUIRES_NEW` is silently never committed.
   **Phase 5 finding — only partly true** (`AfterCommitPropagationTest`): with the Spring
   Boot/Hikari default `auto-commit: true`, the write joins the finished transaction, runs
   in an implicit PostgreSQL transaction, and is then committed *by accident* when
   `DataSourceTransactionManager` restores autocommit during cleanup (JDBC: enabling
   autocommit commits pending work). With `auto-commit: false` it is rolled back when the
   connection returns to the pool — the predicted silent loss. In both cases the write is
   outside any transaction the code controls (no rollback on error, commit point depends on
   pool config), so every claim runs in `REQUIRES_NEW` (`OutboxDispatcher`).

`@Async` listener is a follow-up experiment (E10): it removes (1) and (2) but introduces an
executor queue that can drop work — which the recovery poller must then cover.
**Confirmed (E10b, Phase 7)**, as `outbox.handoff.mode=async` (bounded pool, dropping on
overflow): under E10a's load, command p50 5046 → 161 ms, pool timeouts 221 → 0; 414 hand-offs
were dropped and the recovery poller delivered them, 0 lost. Async is the recommended mode
whenever concurrent requests can approach the pool size.

**Interaction with strict ordering (ADR-0005):** if the listener for `Cancelled#7` finds
`Placed#7` still pending, `Cancelled#7` is not eligible; the listener does nothing and the
recovery poller delivers it later. Prediction: under faults, S2's latency for a whole
aggregate degrades to the recovery interval.
