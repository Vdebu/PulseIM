-- A pending event is created in the same transaction as a new message.
-- No backfill: pre-existing messages were already visible through history.
CREATE TABLE message_outbox (
    event_id TEXT PRIMARY KEY CHECK (event_id ~ '^[0-9a-f]{32}$'),
    message_id BIGINT NOT NULL UNIQUE REFERENCES messages(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    available_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    attempts BIGINT NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    lease_token TEXT,
    lease_until TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    last_failure_at TIMESTAMPTZ,
    CHECK ((lease_token IS NULL) = (lease_until IS NULL)),
    CHECK (published_at IS NULL OR lease_token IS NULL)
);
CREATE INDEX message_outbox_pending ON message_outbox(available_at, event_id)
WHERE published_at IS NULL;
