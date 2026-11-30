# ADR-0001: Lab scope, domain and strategies

Status: accepted · 2026-11-30

## Context

This is an engineering laboratory for the Transactional Outbox pattern, not a product.
Its value is in observing reliability, concurrency and failure behaviour, so every piece
of scope must either be measured or make something measurable.

## Decision

**Domain:** a single aggregate `Order` with two commands, `place` and `cancel`, emitting
`OrderPlaced` (version 1) and `OrderCancelled` (version 2). Two event types on one aggregate
are the minimum needed to observe ordering behaviour.

**Strategies under comparison:**

| Id | Name | Source of truth | Delivery trigger | Recovery |
|----|------|-----------------|------------------|----------|
| S0 | Naive after-commit (baseline) | none | `AFTER_COMMIT` listener publishes directly | none |
| S1 | Polling dispatcher | outbox table | scheduled poller | — (poller is the only path) |
| S2 | Event-triggered dispatch | outbox table | `AFTER_COMMIT` listener hand-delivers the event | slow recovery poller |

S0 exists only as a control group, to show the loss the outbox prevents.

**Broker:** none. An in-memory queue behind an SPI port (ADR-0002), with a fault-injecting
decorator. We study delivery mechanics, not broker behaviour.

**Invariants checked by every correctness test** (S1, S2; S0 is expected to violate the first):
1. *No loss* — every committed outbox event is consumed at least once.
2. *No phantoms* — nothing is consumed without a committed order behind it.
Duplicates are allowed, but counted.

## Out of scope

CDC/Debezium, real brokers, schema registry, multi-service deployment, real process kills
(the in-memory queue would die with the JVM; crashes are simulated via fault points).

## Consequences

- Network-level effects (partial writes, TCP resets) are not observable; only their effect
  on the publish call (success / exception / ambiguous) is modelled.
- Results about *latency* are relative between strategies, not absolute.
