-- Delivery receipts: one per source message and channel, with its attempts and
-- outcome. The host owns retention and erasure.
CREATE TABLE {{schema}}.delivery_receipts (
    scope_id uuid NOT NULL,
    id uuid NOT NULL DEFAULT uuidv7(),
    subject_id uuid NOT NULL,
    source_id uuid NOT NULL,
    category text NOT NULL CHECK (octet_length(category) BETWEEN 1 AND 255),
    channel text NOT NULL CHECK (octet_length(channel) BETWEEN 1 AND 64),
    status text NOT NULL CHECK (status IN ('queued', 'sending', 'sent', 'failed', 'rate_limited', 'no_contact', 'disabled', 'read_only', 'test_environment')),
    attempts integer NOT NULL CHECK (attempts >= 0),
    last_error_code text CHECK (last_error_code ~ '^[a-z][a-z0-9_]{0,63}$'),
    address text CHECK (octet_length(address) BETWEEN 1 AND 320),
    sent_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope_id, id),
    UNIQUE (scope_id, source_id, channel),
    CHECK ((status = 'sent') = (sent_at IS NOT NULL)),
    CHECK (status NOT IN ('sending', 'sent') OR address IS NOT NULL)
);
CREATE INDEX delivery_receipts_subject_idx ON {{schema}}.delivery_receipts (scope_id, subject_id, created_at, id);
CREATE INDEX delivery_receipts_created_at_idx ON {{schema}}.delivery_receipts (scope_id, created_at, id);
