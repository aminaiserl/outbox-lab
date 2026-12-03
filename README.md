# outbox-lab

An engineering laboratory for the Transactional Outbox pattern in Kotlin / Spring Boot,
comparing polling dispatch against event-triggered dispatch with recovery.

- Decisions: [`docs/adr/`](docs/adr/)
- Failure scenarios, experiment matrix, phases: [`docs/lab-plan.md`](docs/lab-plan.md)
- Results and what they mean: [`docs/experiment-results.md`](docs/experiment-results.md), [`docs/findings.md`](docs/findings.md)

## Stack

Kotlin 2.3 · Spring Boot 4.1 · Java 21 · PostgreSQL 18 · Flyway · plain JDBC ·
Testcontainers · in-memory message queue (no real broker, by design — ADR-0001).

## Running

```bash
./gradlew test               # needs Docker; tests start their own PostgreSQL
docker compose up -d         # PostgreSQL for running the app by hand
./gradlew bootRun
./gradlew experiment          # experiment matrix; reports numbers, asserts nothing
```
