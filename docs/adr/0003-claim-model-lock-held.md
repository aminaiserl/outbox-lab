# ADR-0003: Claim model — row lock held for the duration of the send

Status: accepted · 2026-11-30

## Context

A dispatcher must reserve an event before sending it, so that concurrent dispatchers do
not send it twice. Two options were considered:

- **(a) Lock held during send** — one transaction: lock row → send → mark sent → commit.
- **(b) Lease** — short transaction sets `locked_until = now() + lease`; send outside any
  transaction; second short transaction marks it sent.

## Decision

**(a).** One transaction per claim:

```sql
BEGIN;
SELECT ... FROM outbox_event
 WHERE status = 'PENDING' AND <eligibility, see ADR-0005>
 FOR UPDATE SKIP LOCKED;
-- send to queue (outside SQL, inside the transaction)
UPDATE outbox_event SET status = 'PUBLISHED', published_at = now() WHERE id = ...;
COMMIT;
```

## Consequences

Good:
- Crash of a dispatcher releases its locks immediately (the DB connection dies); no lease
  timeout to tune, no lease-expiry duplicates.
- No wall-clock reasoning in the claim; clock skew (F14) is not a concern.

Bad — and to be provoked deliberately:
- A DB connection and an open transaction are held for the entire send. With a slow queue
  (`SLOW(2000)`) and a pool of 10, throughput is capped at ~5 sends/s and the pool can be
  exhausted, starving *business* requests too.
- Long-open transactions hold back vacuum (xmin horizon) — visible as table bloat under load.

Still true under (a):
- **Duplicates are not prevented.** If the send succeeds and the commit fails (or the
  process dies between them), the row is still `PENDING` and will be sent again. Same for
  `ACK_LOST`. At-least-once is inherent; the consumer must deduplicate.

Lease (b) was implemented in Phase 7 as a switchable alternative: [ADR-0007](0007-lease-claim.md), measured in E9.
