# Findings

Phase 6: the experiment matrix of [`lab-plan.md`](lab-plan.md), run once with `./gradlew experiment`
(15 min 40 s). Raw tables, with the hypotheses as written before the run:
[`experiment-results.md`](experiment-results.md). Code: `src/test/kotlin/.../experiment/`.

Each experiment ran once. The numbers are single samples, not distributions. Read them as
*orders of magnitude and directions*, which is all ADR-0001 promises for latency.

## Environment: the number that explains most of the others

| | |
|---|---|
| Host | 4 cores, 8 GB, macOS |
| Database | PostgreSQL 18 in Docker Desktop 20.10 (hyperkit VM: 2 vCPU, 3.8 GB) |
| JDBC round trip (`SELECT 1`, host → container) | **≈ 10 ms** |
| Statement inside a transaction / commit | ≈ 14 ms / ≈ 12 ms |
| `pgbench -N`, 4 clients, inside the container | ≈ 120 tps (≈ 250 with `synchronous_commit=off`) |

A 10 ms round trip is roughly the latency of a database in another region, so this lab behaves
like a *high-latency* deployment. The first E1 attempt at 50 orders/s saturated the database:
an S2 order costs 4 transactions, and every latency number measured queueing. The load was
reduced to 20 orders/s steady (40 events/s) and 1000-order bursts. **Absolute numbers transfer to
nothing; the comparisons between variants do.**

## Summary

| | Verdict | One line |
|---|---|---|
| E0 loss | ✅ confirmed | S0 lost 9 % (72/800); S1 and S2 lost 0 |
| E1 latency, S1 1 s | ⚠️ direction confirmed, size not | S2 p50 21 ms vs S1 1.4 s, not 0.5 s: polls cost N round trips |
| E2 fast poller | ❌ empty-poll prediction rejected | A slow round trip throttles the poller: only 4.4 of 35 polls/s were empty |
| E3 burst | ✅ throughput converges | S1 108 ev/s vs S2 83; S1's backlog drives its latency to 6.7 s |
| E4 3 dispatchers | ✅ correctness · ⚠️ scaling | 0 dup, 0 violations; 3 workers give only +20 % over 1 |
| E5 no SKIP LOCKED | ⚠️ partly | Correct, but throughput fell only 6 %; the cost is latency and fairness |
| E5b no ordering | ✅ confirmed | 131 ordering violations vs 0 |
| E6 S2 crashes | ✅ confirmed | 0 lost; 71 slow events for 35 crashes, mean 3.5 s |
| E7 30 s outage | ⚠️ partly | No loss; drain took 13 s (S1) / 10 s (S2), not 25 s: retries quantise to the poll |
| E8 lost acks | ⚠️ slightly above | 6.5 % / 6.6 % duplicates vs 5.3 % predicted; identical for S1 and S2 |
| E10a double hold | ✅ confirmed, emphatically | 12 writers: commands take 5 s (= connection-timeout), 193 pool timeouts, 4 ev/s |
| E11 poison | ✅ isolation · ⚠️ duration | Others unaffected, 1 gap; stall 58 s (S1) / 90 s (S2), not 51 s |
| E12 watermark | ✅ confirmed | The watermark poller missed 61 of 1200 events (≈ every late commit); the status poller missed 0 |
| E9, E10 async | → Phase 7 | See [Phase 7](#phase-7-the-follow-ups) below |

## The cross-cutting finding: a poll costs one round trip per event

The dispatcher (claim model (a), ADR-0003) marks each event with its own `UPDATE`, right after
sending it. A batch of N events therefore costs about N + 2 round trips. At 10 ms each, that is
about 100 events/s per dispatcher, *whatever the interval*. The effect shows up in several results:

- **E1**: S1's p50 is 1.4 s, not interval / 2. The poller runs at a *fixed delay*, so its period is
  1 s plus the duration of the previous poll. An event also waits for its position in the batch.
- **E3/E5**: a single dispatcher saturates at about 110 ev/s and builds a backlog (p50 6.7 s).
- **E4**: three dispatchers add only 20 % (130 ev/s). They share one 2-vCPU database, and
  every one of them still pays a round trip per event.

**Consequence.** Marking all published events of a batch with one `UPDATE … WHERE id = ANY(:ids)`
in the same transaction keeps the semantics of claim model (a), because everything still commits
or rolls back together. It turns N round trips into one. This is the single most valuable change
the lab has found: a Phase 7 candidate, with E1/E3 as before/after.

## Per experiment

### E0: loss under faults
S0 lost 72 events: 37 from simulated crashes and about 35 from queue unavailability. That is 9 %
of 800, as predicted. S1 and S2 lost none. Their failed sends became retries, which shows in the tail
(S1 p99 6.4 s, S2 p99 10.7 s). S2's tail is longer because a failed hand-delivery waits for the
5 s recovery poller. *The outbox converts loss into latency.*

### E1/E2: latency
- S2 delivers inside the request: p50 17–21 ms, 99.8 % of events by the listener. It pays for this
  in the command: cmd p50 13.7 → 29.9 ms (ADR-0004, prediction 1, confirmed).
- S1 at 100 ms reaches p50 158 ms, and at 10 ms reaches p50 36 ms, close to S2. The predicted
  price, a flood of empty polls, did not appear: the 10 ms poller managed only 35 polls/s, and
  only 4.4 of them were empty. With a 10 ms round trip a poll takes ≥ 20 ms, so the interval stops
  mattering. The poller throttles itself, and most polls find something. **On a low-latency
  database this prediction would likely hold. It is an environment effect, not a refutation of the
  mechanism.**
- S2's max (6 s in E1) is the occasional event that the listener could not take and the 5 s recovery
  poller delivered.

### E3: burst
Throughput converged as predicted (S1 108 ev/s, S2 83 ev/s). They are limited by different things:
S1 by its single dispatcher's round trips, S2 by the writers, each paying a second transaction per
event (cmd p50 87 vs 42 ms). Under S1 the burst becomes a *backlog* (latency p50 6.7 s). Under S2 it
becomes *slower commands*. That is the trade in one row: who absorbs the burst, the consumer's
freshness or the caller's latency.

### E4: three dispatchers
There were 0 duplicates and 0 ordering violations, and all three workers did real work
(750 / 570 / 680). **Unpredicted:** with the S2 recovery pollers running every 50 ms, the listener's
share fell to 42 %. Under burst the listener must wait for a second connection (the double hold,
see E10a; pool wait max 315 ms in E3). Meanwhile the recovery pollers, already holding connections,
claim the freshly committed rows first. This is harmless, since SKIP LOCKED gave 0 duplicates, but it
means an aggressive recovery interval turns S2 into a poller.

### E5: SKIP LOCKED removed
Correctness held (0 dup, 0 violations), and lock waits appeared (max 2 waiters). Throughput fell
only 6 % (128 → 120 ev/s), because parallelism was barely helping anyway (see above). The visible
costs were p99 latency, 2.6 s → 6.8 s, and fairness: work split 717 / 1052 / 231, with one worker
mostly blocked. *SKIP LOCKED buys latency and even load here, not throughput.* On a database with
spare capacity the throughput cost should be larger. That is not measurable on this machine.

### E5b: strict ordering disabled
There were 131 ordering violations among 1000 orders, against 0 with the check. Throughput rose
slightly (133 → 150 ev/s): the `NOT EXISTS` check costs about 10 %. That is the price of ADR-0005.

### E6: S2 crash recovery
There was no loss. 35 crashes produced 71 slow events (> 200 ms), mean 3.5 s, max 9.3 s. When
Placed's hand-delivery crashes, its Cancelled is not eligible either (ADR-0004), and the two can never
share a recovery batch. So Cancelled waits for a *second* tick, up to 10 s; that is the max.
Crashes that hit Cancelled delay only Cancelled. The per-event cause is not recorded, so the
split is inferred, not measured.

### E7: 30 s queue outage
There was no loss, no DEAD event and no duplicate. Drain time was 13.1 s (S1) and 10.0 s (S2), not the
predicted ≈ 25 s. The hypothesis assumed an event is retried the moment its backoff expires. In fact
a retry happens at the *next poll after* it expires, so short backoffs stretch to the poll
interval and the attempt count grows more slowly: 8 attempts under S1 (1 s ticks), 6 under S2 (5 s
ticks), instead of 9. **The effective backoff is `max(backoff, poll interval)`**. This shortens drain
after an outage, but it also changes how quickly `max-attempts` is reached (see E11).

### E8: lost acknowledgements
There were 52 and 53 duplicates per 800 events (6.5 %, 6.6 %) for S1 and S2. Both were the same,
which confirms that the trigger is irrelevant, but both were above the expected 5.3 % (≈ 42 ± 6).
Two runs at +1.6 σ each is weak evidence of a real excess. A rerun with more events should
precede any explanation. Zero loss.

### E10a: slow queue and the double connection hold
This is ADR-0004's prediction 2, confirmed in its strongest form. With 4 writers, S2 behaved normally.
With 12 writers and a pool of 10:
- the command p50 was **4965 ms**: practically the 5 s `connection-timeout`;
- there were 193 pool timeouts, 36 commands failed outright (no connection for the business
  transaction), and delivery collapsed to 4 ev/s;
- the hand-offs that timed out fell to the recovery poller (listener share 57 %), so nothing was lost.

S1 under the same load kept commands fast (p50 45 ms) and delivered at 34 ev/s, its single
dispatcher sending at 20 ms per event. The double hold is not a slowdown. It is a **cliff at
writers ≥ pool size**. Any S2 deployment must size the pool to more than 2 × concurrent requests,
or move the hand-off off the request thread (E10 async, Phase 7).

### E11: poison event
The skip policy worked: 1 DEAD, 1 gap, and the poisoned order's Cancelled was delivered afterwards.
Other orders were untouched (S1 p99 2.2 s, the same as E1; S2 p99 23 ms). The stall was 58 s under S1
and **90 s** under S2, not 51 s. This is the same quantisation as E7: every retry waits for the next
poll, and under S2 that is the 5 s recovery interval. **ADR-0006's "≈ 51 s to DEAD" holds only
for a poller much faster than the backoff.** Under S2 the real number is closer to
`max-attempts × recovery interval` for the early attempts.

### E12: watermark poller
The watermark poller missed 61 of 1200 events; the status poller missed none. Every 10th order
(60 orders) held its transaction open for 300 ms, and the missing count matches those late commits
almost exactly: with a 50 ms poll, a 300 ms hold is always overtaken. This is F11 shown as a number:
**never poll an outbox by a monotonic watermark on a transaction-start timestamp**.

## What changes because of this

1. **Batch the mark** (Phase 7 candidate): one `UPDATE` per batch, not per event. This is the
   largest available gain, and it does not change any guarantee.
2. **ADR-0004**: predictions 1 and 2 confirmed by measurement (E1, E10a). Pool size must exceed
   twice the concurrent writers under synchronous S2.
3. **ADR-0006**: the time to DEAD depends on the poll interval, not only on the backoff (E7, E11).
4. **S2 recovery interval**: too slow, and every failure costs seconds, twice per aggregate (E6).
   Too fast, and it competes with the listener (E4). The default of 5 s is defensible. 50 ms is not.
5. Open: the E8 duplicate excess (re-run with more events). E9 and async E10: see Phase 7 below.

---

# Phase 7: the follow-ups

Run 2026-12-01 with `./gradlew experiment --tests '*ExperimentMatrix.e09*' …` (E9, E10b, E13–E15).
Raw tables: [`experiment-results.md`](experiment-results.md).

**The machine was about 2.5× slower than during Phase 6.** Other load on the host meant one
dispatcher with the per-row mark reached 44 ev/s here, against 108 in Phase 6 E3. So Phase 7
numbers can't be compared with Phase 6 numbers, only with each other within one experiment,
where every variant ran minutes apart under the same conditions.

## Summary

| | Verdict | One line |
|---|---|---|
| E14 batched mark | ✅ confirmed | Burst: 44 → 64 ev/s (now writer-bound), p50 15.9 s → 0.33 s; steady S1 1 s: p50 11.2 s → 1.2 s |
| E9 lock vs lease | ❌ two predictions wrong | Lease 2 s against a 3 s batch is a livelock, not "tail duplicates": 1981 dup, never drained. (a) did not exhaust the pool |
| E10b async hand-off | ✅ confirmed | cmd p50 5046 → 161 ms, pool timeouts 221 → 0; 414 dropped hand-offs, all recovered, 0 lost |
| E13 NOTIFY doorbell | ✅ latency · ⚠️ cost | S1 1 s p50 1301 → 160 ms, p99 below S2's; but cmd p50 +37 ms, not "one NOTIFY" |
| E15 table growth | ✅ confirmed | 300 000 PUBLISHED rows: claim reads 1 index page; latency differences change sign between runs |
| Tracing | — not done | No tracing backend in the lab to look at traces with |

### E14: batching the mark
Findings #1, implemented as `outbox.dispatch.batch-mark` (default on) in `OutboxDispatcher`. Sends
happen one by one inside the claim transaction. Then a single `UPDATE … WHERE id IN (:ids)` marks
the batch before the commit. Claim model (a)'s guarantee is unchanged: everything commits or
rolls back together.

- **Burst, S1 100 ms**: throughput rose from 44 to 64 ev/s. 64 is what 8 writers produce at
  cmd p50 114 ms, so the dispatcher is no longer the bottleneck. With a dispatcher that keeps up,
  there is no backlog: **p50 15.9 s → 0.33 s, p99 19.0 s → 0.99 s**.
- **Steady, S1 1 s**: on this slow day the per-row dispatcher managed only 26 of the offered 40
  ev/s, so it fell behind (p50 11.2 s). With batching it kept up (p50 1.2 s). The predicted ≈ 0.6 s
  did not appear. The poll period is 1 s plus the poll itself, and a poll is still one claim, N
  in-memory sends and a commit on a slow machine. E13's S1 1 s variant, also batched, gives the
  same 1.3 s.

This was the largest gain in the lab, as predicted, and it costs nothing in guarantees.

### E9: claim model (a) lock vs (b) lease, slow queue
8 dispatchers, batches of 10, 300 ms per send, so a batch takes 3 s.

- **(a) lock: no pool exhaustion.** The prediction ("8 + 4 > 10, commands wait seconds") was
  wrong arithmetic. 8 dispatchers each hold one connection and leave 2 free. The writers'
  transactions last tens of milliseconds, so 4 writers share 2 connections with a worst wait of
  145 ms. (a) starves the business only when dispatchers ≥ pool size, the same cliff shape E10a
  showed. Throughput was 19 ev/s, near the ceiling of 8 × 10 / 3 s ≈ 27.
- **(b) lease 2 s: livelock.** I expected only the tail of each batch to expire. But the mark
  runs once, *after the whole batch*, at about 3 s, so every row's lease has expired by then. With
  8 dispatchers polling every 100 ms, almost every expired row is re-leased by someone else, sent
  again, and lost again at that dispatcher's own end-of-batch mark. The result was 2001 leases
  lost and 1981 duplicates. Throughput fell to 8 ev/s and the run did not drain in 90 s. The 8
  "lost" events were only undelivered when the run timed out: blocked v2s behind v1s that never
  got marked. They were not truly lost. **A lease shorter than a batch is not a degraded mode.
  It is a failure mode.**
- **(b) lease 10 s**: 0 duplicates, the same 19 ev/s as (a), and slightly faster commands
  (cmd p99 84 vs 146 ms, pool wait max 59 vs 145 ms). That is the expected benefit of not holding
  connections, but it is small here, because (a) had spare connections.
- No ordering violations in any variant. Re-sends of v1 after v2 count as duplicates (ADR-0007).

Consequence for ADR-0007: the lease must exceed *batch size × worst send time*, with margin.
Alternatively, the mark could be per event under (b), at the cost E14 just removed. (a) remains
the default. (b) pays off only when the dispatcher count approaches the pool size.

### E10b: asynchronous S2 hand-off
`outbox.handoff.mode=async`: 2 threads and a 100-slot queue, and rejected work is dropped. Same
load as E10a (12 writers, pool 10, 20 ms sends).

- Sync reproduced E10a: cmd p50 5046 ms, 221 pool timeouts, 44 failed commands.
- Async: **cmd p50 161 ms, 0 pool timeouts, 0 failed commands**. The double hold is gone.
- As predicted, the 2 workers could not keep up. 414 hand-offs were dropped and the listener
  delivered only 11.8 %. The recovery poller delivered the rest, so 0 were lost. Delivery p50 was
  7.4 s, against sync's 5.1 s, which was itself inflated by the stall.

Under overload, async S2 degrades to S1 with a 5 s interval, and the business stays healthy.
Sync S2 degrades by taking the business down. Async is the right default for S2 whenever the
writers can approach the pool size.

### E13: LISTEN/NOTIFY doorbell for S1
`outbox.notify.enabled`: `append` issues `pg_notify` in the business transaction. PostgreSQL
delivers the notification only on commit, so a rollback rings no bell. `NotifyDoorbell` holds one
connection in `LISTEN` and calls `PollingTrigger.wake()`.

- S1 1 s: p50 1301 → **160 ms**, p99 2717 → **476 ms**. That p99 beats S2 (758 ms), whose tail
  includes recovery-poller deliveries.
- Polls rose from 0.8 to 9.9/s, about one per commit-burst. Wakes collapse while a poll runs.
- **The cost was larger than predicted:** cmd p50 65 → 102 ms. `NOTIFY` takes a global lock at
  commit, so concurrent commits queue behind each other. At 40 commits/s on a slow database that
  is visible. That is why it stays opt-in.

A 1 s safety-net poll plus a doorbell gives most of S2's latency without S2's hand-off on the
request thread. The price is a dedicated connection and serialised commits.

### E15: table growth (F15)
The first run reported "not drained". That was a harness bug: the drain check counted the 300 000
seeded rows as deliverable. After the fix (rows that exist before the load are excluded), the
rerun added the claim query's plan:

| | p50 / p99 ms (run 1) | p50 / p99 ms (run 2) | claim plan (run 2) | pages read |
|---|---|---|---|---|
| empty table | 206 / 508 | 247 / 1923 | bitmap heap scan | 5 |
| 300 000 PUBLISHED | 281 / 1009 | 224 / 1027 | index scan on `outbox_event_pending_created_idx` | 1 |

The latency difference changes sign between runs, so it is noise. The plan settles the question:
the partial index contains only PENDING rows, so the claim reads one page whatever the table
holds. Growth costs disk and vacuum, not poll latency. `OutboxPurger`
(`outbox.cleanup.enabled`, batched `DELETE` of PUBLISHED rows older than the retention) is
housekeeping, not a performance fix. (The `lost` counter in the raw output counts the seeded rows
too; E15 does not report it.)

## What changes because of Phase 7

1. **Batched mark is on by default.** This is the main result of the lab.
2. **ADR-0007**: the lease must cover a whole batch. Shorter is a livelock, not a few duplicates.
3. **ADR-0004**: run S2's hand-off asynchronously whenever concurrency can approach the pool size.
4. A **doorbell** is the cheap alternative to S2 when commit throughput can afford `NOTIFY`.
5. Cleanup is for disk, not speed.
