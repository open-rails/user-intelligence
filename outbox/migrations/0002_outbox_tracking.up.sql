-- Email engagement tracking (signed open pixel, tracked CTA click redirect)
-- and analytics indexes on the outbox. Sensitive messages never keep tracking
-- tokens, destination URLs, or open/click counts.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.outbox
    ADD COLUMN tracking_token text CHECK (octet_length(tracking_token) BETWEEN 1 AND 128),
    ADD COLUMN tracked_url text CHECK (octet_length(tracked_url) BETWEEN 1 AND 2048),
    ADD COLUMN opened_at timestamptz,
    ADD COLUMN open_count integer NOT NULL DEFAULT 0 CHECK (open_count >= 0),
    ADD COLUMN clicked_at timestamptz,
    ADD COLUMN click_count integer NOT NULL DEFAULT 0 CHECK (click_count >= 0),
    ADD CONSTRAINT outbox_sensitive_no_tracking CHECK (
        NOT sensitive OR (
            tracking_token IS NULL
            AND tracked_url IS NULL
            AND opened_at IS NULL
            AND open_count = 0
            AND clicked_at IS NULL
            AND click_count = 0
        )
    ),
    ADD CONSTRAINT outbox_opened_consistent CHECK ((open_count > 0) = (opened_at IS NOT NULL)),
    ADD CONSTRAINT outbox_clicked_consistent CHECK ((click_count > 0) = (clicked_at IS NOT NULL));

CREATE UNIQUE INDEX outbox_tracking_token_idx
    ON {{schema}}.outbox (tracking_token)
    WHERE tracking_token IS NOT NULL;

CREATE INDEX outbox_scope_created_idx
    ON {{schema}}.outbox (scope, created_at DESC, category, channel, status);

CREATE INDEX outbox_scope_failed_idx
    ON {{schema}}.outbox (scope, updated_at DESC)
    WHERE status = 'failed';

CREATE INDEX outbox_scope_sent_user_idx
    ON {{schema}}.outbox (scope, user_id, sent_at)
    WHERE status = 'sent' AND user_id IS NOT NULL AND NOT sensitive;
