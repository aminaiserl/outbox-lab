# ADR-0007: Claim model (b) — lease, as a switchable alternative

Status: accepted (as an alternative; (a) stays the default) · 2026-12-01

## Context

ADR-0003 chose claim model (a): a row lock held, inside one transaction, for the whole send.
It predicted that (a)'s weakness is a slow queue. A batch of sends then holds a connection for
seconds, and enough dispatchers starve the business requests of connections. ADR-0004/E10a
showed the same pool pressure from the S2 side. The lease, (b), was kept for comparison (E9).

## Decision

Implement (b) behind `outbox.dispatch.claim-model=lease`, as `LeaseOutboxDispatcher` and the
`OutboxLeases` port, with the same eligibility rules as (a): status, due, strict ordering,
SKIP LOCKED.

```sql
-- 1. lease (own transaction, autocommit-short)
UPDATE outbox_event u SET claimed_by = :token, claimed_until = clock_timestamp() + :lease
  FROM (SELECT e.id FROM outbox_event e
         WHERE <eligibility> AND (e.claimed_until IS NULL OR e.claimed_until < clock_timestamp())
         ORDER BY e.created_at, e.aggregate_version LIMIT :n
         FOR UPDATE OF e SKIP LOCKED) c
 WHERE u.id = c.id RETURNING ...;
-- 2. send — no transaction, no connection held
-- 3. mark (own transaction), only if still ours
UPDATE outbox_event SET status = 'PUBLISHED', claimed_by = NULL, claimed_until = NULL
 WHERE id IN (:sent) AND claimed_by = :token AND status = 'PENDING';
```

Each step runs in `REQUIRES_NEW` in the adapter. The S2 listener calls them from AFTER_COMMIT,
where joining the finished business transaction would put the write outside any controlled
transaction (ADR-0004, prediction 3).

## Consequences

Good:
- No connection is held during a send. A slow queue slows delivery, not the business.

Bad:
- **Lease expiry produces duplicates.** If a send outlasts the lease, another dispatcher re-leases
  the row and sends it again. The old holder's mark then matches nothing; it is counted as
  `leasesLost`, not treated as an error. The lease must cover a *whole batch* of sends, because the
  mark happens at the end. That gives a tuning parameter that (a) does not have.
- **A crashed holder blocks its rows until the lease expires.** Under (a) the lock dies with the
  connection immediately (F6, `LeaseClaimTest`).
- Wall-clock reasoning re-enters, through `clock_timestamp()`. It is the database's single clock, so
  clock skew between application nodes still does not matter (F14).
- A stale holder can re-send v1 *after* v2 has gone out. This is a duplicate, not an ordering
  violation: a consumer that deduplicates by event id never sees v1 twice. The verifying consumer
  checks ordering only on first receipt for this reason.

## Measured (E9)

8 dispatchers, batches of 10, 300 ms per send (3 s per batch):

- **Lease 10 s**: 0 duplicates, the same throughput as (a) (19 ev/s), and slightly faster commands
  (cmd p99 84 vs 146 ms).
- **Lease 2 s**: livelock, not a few duplicates. The mark comes after the whole batch, so every
  row's lease has expired by then, and other dispatchers re-lease and re-send almost all of them:
  2001 leases lost, 1981 duplicates, 8 ev/s, not drained in 90 s.
- (a) did not exhaust the pool: 8 dispatchers left 2 of 10 connections, enough for short business
  transactions. (b)'s benefit appears only as the dispatcher count approaches the pool size.

**Rule: `lease-ms` > batch-size × worst send time, with margin.** (a) stays the default.
See [findings](../findings.md#e9-claim-model-a-lock-vs-b-lease-slow-queue).
