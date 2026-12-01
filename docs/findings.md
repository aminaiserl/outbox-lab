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
| E9, E10 async | — deferred | They need lease claim (b) and an async listener (Phase 7) |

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
5. Open: the E8 duplicate excess (re-run with more events); E9 and async E10 (Phase 7).
