CREATE TABLE orders (
    id           uuid        PRIMARY KEY,
    customer_id  text        NOT NULL,
    amount_cents bigint      NOT NULL CHECK (amount_cents > 0),
    status       text        NOT NULL CHECK (status IN ('PLACED', 'CANCELLED')),
    -- Optimistic-concurrency token AND the aggregate version of the last event (ADR-0005).
    version      bigint      NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- No foreign key to orders: the outbox is aggregate-agnostic (aggregate_type), and the
-- dispatcher must never need to touch business tables.
CREATE TABLE outbox_event (
    id                uuid        PRIMARY KEY,
    aggregate_type    text        NOT NULL,
    aggregate_id      uuid        NOT NULL,
    aggregate_version bigint      NOT NULL,
    event_type        text        NOT NULL,
    payload           jsonb       NOT NULL,
    status            text        NOT NULL DEFAULT 'PENDING'
                                  CHECK (status IN ('PENDING', 'PUBLISHED', 'DEAD')),
    -- Retry bookkeeping, used from Phase 4 on.
    attempts          int         NOT NULL DEFAULT 0,
    next_attempt_at   timestamptz NOT NULL DEFAULT now(),
    last_error        text,
    -- Transaction start time, not commit time (F11).
    created_at        timestamptz NOT NULL DEFAULT now(),
    published_at      timestamptz,
    -- One event per aggregate version: a second writer with a stale version fails here.
    CONSTRAINT outbox_event_aggregate_version_uq UNIQUE (aggregate_id, aggregate_version)
);

-- Candidate scan for the dispatcher: only pending rows, in creation order.
CREATE INDEX outbox_event_pending_created_idx
    ON outbox_event (created_at) WHERE status = 'PENDING';

-- The NOT EXISTS "older pending sibling" check of strict ordering (ADR-0005). The unique
-- index above could serve it too; this one stays small because sent rows drop out (F15).
CREATE INDEX outbox_event_pending_aggregate_idx
    ON outbox_event (aggregate_id, aggregate_version) WHERE status = 'PENDING';
