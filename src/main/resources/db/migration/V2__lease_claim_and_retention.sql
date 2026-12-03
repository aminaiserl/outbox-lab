-- Phase 7.

-- Claim model (b), ADR-0007: a claim is a lease written to the row in its own short
-- transaction, instead of a row lock held for the whole send. Both null = not leased.
-- Unused (always null) under claim model (a).
ALTER TABLE outbox_event
    ADD COLUMN claimed_by    uuid,
    ADD COLUMN claimed_until timestamptz;

-- Retention (cleanup job): find old PUBLISHED rows without scanning the PENDING ones.
CREATE INDEX outbox_event_published_idx ON outbox_event (published_at) WHERE status = 'PUBLISHED';
