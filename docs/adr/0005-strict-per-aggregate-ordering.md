# ADR-0005: Strict per-aggregate ordering at dispatch

Status: accepted · 2026-11-30

## Context

Without precautions, concurrent dispatchers (`SKIP LOCKED` lets worker B take the *next*
row while A holds the first) and retries (A's send fails, B's succeeds) deliver events of
the same order out of sequence — e.g. `OrderCancelled#7` before `OrderPlaced#7`.

Options: (1) let it happen and detect at the consumer; (2) prevent it at dispatch.

## Decision

**(2).** An event is eligible for claiming only if no *older* event of the same aggregate is
still unsent:

```sql
SELECT e.* FROM outbox_event e
 WHERE e.status = 'PENDING'
   AND NOT EXISTS (
       SELECT 1 FROM outbox_event older
        WHERE older.aggregate_id = e.aggregate_id
          AND older.aggregate_version < e.aggregate_version
          AND older.status = 'PENDING')        -- DEAD does not block, see ADR-0006
 ORDER BY e.created_at
 LIMIT :n
 FOR UPDATE SKIP LOCKED;
```

Why this is safe under concurrency (READ COMMITTED, asserted by a smoke test): while worker
A holds the lock on `Placed#7`, its status change is uncommitted, so worker B still sees it
as `PENDING` → `Cancelled#7` is not eligible. Only after A commits `PUBLISHED` does
`Cancelled#7` become eligible.

## Preconditions (must hold, or the guarantee is void)

- `aggregate_version` is strictly increasing per aggregate and assigned under the
  aggregate's concurrency control (optimistic `version` column on `orders`), so two
  concurrent `cancel`s cannot produce versions out of commit order.
- The queue is FIFO and consumed by a single consumer. Ordering is guaranteed *at
  dispatch*; anything after the queue can still reorder. The `VerifyingConsumer` keeps
  checking versions, as verification rather than as a mechanism.

## Consequences

- Parallelism exists only *across* aggregates.
- **Head-of-line blocking:** a stuck `Placed#7` blocks every later event of order 7.
- **Poison policy:** when `Placed#7` becomes `DEAD`, does `Cancelled#7` stay blocked forever
  (order preserved, liveness lost) or get released (liveness preserved, order broken)?
  There is no answer that keeps both. Decided in ADR-0006: released (skip).
- Duplicates stay in order (`Placed, Placed, Cancelled`) because the successor cannot go
  out until the predecessor is marked `PUBLISHED`.
- Cost: an extra `NOT EXISTS` per candidate row; needs an index on
  `(aggregate_id, aggregate_version) WHERE status = 'PENDING'`.

Unordered dispatch remains available as a control experiment, to show that violations
actually occur without this rule.
