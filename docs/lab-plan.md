# Lab plan

Decisions live in [`adr/`](adr/). This file holds what we test, what we measure, and in what order.

## Failure scenarios

| # | Scenario | Expected (S1/S2) | Exposes |
|---|----------|------------------|---------|
| F1 | Business transaction rolls back | No outbox row, no message | Atomicity of business + outbox write |
| F2 | Crash after commit, before listener sends | Recovery poller delivers later | Why S2 needs recovery; S0 loses it |
| F3 | Queue `UNAVAILABLE` | Row stays `PENDING`, retried with backoff | Retry policy, `attempts`, `next_attempt_at` |
| F4 | Queue `ACK_LOST` | Re-sent → duplicate | At-least-once is inherent |
| F5 | Send OK, mark/commit fails | Re-sent → duplicate | Same, from the DB side |
| F6 | Dispatcher dies holding a claim | Lock released with connection | Claim model (ADR-0003) |
| F7 | N concurrent dispatchers | No double claim | `SKIP LOCKED` (remove it as a control) |
| F8 | Listener vs. recovery poller race (S2) | Exactly one sends | Shared claim primitive (ADR-0004) |
| F9 | Poison event (`REJECT`) | `DEAD` after max attempts, successor released | Head-of-line blocking (ADR-0005), skip policy (ADR-0006) |
| F10 | Queue `SLOW(ms)` | Throughput degrades gracefully? | Pool exhaustion, double connection hold |
| F11 | Late-committing transactions | No skipped events | Why we never poll by high-water mark |
| F12 | Retries / parallel workers vs. ordering | No violations with strict ordering | ADR-0005 (disable it as a control) |
| F13 | Graceful shutdown mid-batch | No loss, no stuck rows | Lifecycle |
| F15 | Outbox table growth | Stable poll latency | Cleanup, partial index, vacuum |

(F14, clock skew, is irrelevant under claim model (a) — see ADR-0003.)

## Methodology

- **Correctness tests** (Testcontainers, deterministic fault points) assert invariants
  (no loss, no phantoms, no ordering violations), never timings.
- **Measurements** (experiment runner, Phase 6: `./gradlew experiment`) report numbers and assert nothing.
  Results: [`experiment-results.md`](experiment-results.md); interpretation: [`findings.md`](findings.md).
- Every experiment gets a written hypothesis *before* it is run.

## Experiment matrix

Metrics: e2e latency p50/p99, throughput, duplicates, lost (must be 0 for S1/S2),
ordering violations, oldest-pending age, empty polls/s, S2 listener-vs-recovery share,
drain time after a fault, HTTP latency, pool wait time.

| Exp | Strategies | Dispatchers | Load | Fault / variation | Hypothesis (to be refined) |
|-----|-----------|-------------|------|-------------------|----------------------------|
| E0 | S0 vs S1 vs S2 | 1 | steady | F2, F3 | S0 loses events; S1/S2 lose none |
| E1 | S1(1s) vs S2 | 1 | steady | none | S2 p50 latency ≪ S1; S1 ≈ interval/2 |
| E2 | S1(100ms) vs S2 | 1 | steady | none | Gap narrows, S1 pays in empty polls |
| E3 | S1 vs S2 | 1 | burst | none | Throughput converges |
| E4 | S1 vs S2 | 3 | burst | none | 0 double claims, 0 ordering violations |
| E5 | S1 | 3 | burst | `SKIP LOCKED` removed | Workers block on each other (`FOR UPDATE` waits) — throughput drops |
| E5b | S1 | 3 | burst | strict ordering disabled | Ordering violations > 0 |
| E6 | S2 | 1 | steady | F2 | 0 lost; affected latency ≈ recovery interval |
| E7 | S1 vs S2 | 1 | steady | F3 for 30 s | Both drain; compare drain time |
| E8 | S1 vs S2 | 1 | steady | F4 at 5 % | Duplicate rate ≈ 5 % for both — trigger irrelevant |
| E9 | S1 (a) vs (b) | 8 | burst | F10 300 ms | (a) exhausts pool; (b) gives lease-expiry duplicates — run ✅: (a) did not exhaust; lease < batch = livelock |
| E10 | S2 sync vs async | 1 | burst | F10 | Sync: HTTP latency + double-hold stall (E10a ✅); async: dropped hand-offs, recovered (E10b ✅) |
| E11 | S1 vs S2 | 1 | steady | F9 | Only the poisoned aggregate stalls, for ≈ sum of backoffs (51 s default); then 1 gap |
| E12 | watermark vs status poller | 1 | 3 writers | F11 | Watermark poller loses events |
| E13 | S1 vs S1 + NOTIFY vs S2 | 1 | steady | none | Doorbell gives S1 near-S2 latency |
| E14 | S1 per-row vs batched mark | 1 | steady, burst | none | Batching removes the N-round-trip ceiling |
| E15 | S1 | 1 | steady | F15: 300 000 PUBLISHED rows | No effect on poll latency (partial index) |

## Phases

| Phase | Content | Done when |
|-------|---------|-----------|
| 0 | Gradle, Boot, Flyway, Compose, Testcontainers smoke test, ADRs | ✅ |
| 1 | Domain (`Order`), schema, atomic order+outbox write, ArchUnit rules | ✅ |
| 2 | Queue SPI + in-memory queue, dispatcher core (claim (a)), S1 poller, verifying consumer | ✅ |
| 3 | Concurrency: N dispatchers, strict ordering, F7/F11/F12, E5/E5b controls | ✅ |
| 4 | Retries, backoff, `DEAD`, poison policy decision (ADR-0006), `FaultInjectingQueue` | ✅ |
| 5 | S2 hand-delivery + recovery poller, S0 baseline, fault points, F2/F8 | ✅ |
| 6 | Micrometer metrics, experiment runner, run matrix, write up findings | ✅ ([findings](findings.md)) |
| 7 | Optional: batched mark (findings #1), lease claim (b) + E9, async S2 + E10, `LISTEN/NOTIFY` trigger, cleanup, tracing | ✅ except tracing ([findings](findings.md#phase-7-the-follow-ups)) |
