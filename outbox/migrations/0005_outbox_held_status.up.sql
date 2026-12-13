-- Support held (dry-run) and discarded delivery statuses and fast held-queue listing.
-- Held and discarded rows keep due_at IS NULL under the existing status/due_at check.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.outbox
    DROP CONSTRAINT IF EXISTS outbox_status_check,
    ADD CONSTRAINT outbox_status_check CHECK (
        status IN (
            'queued',
            'sending',
            'sent',
            'failed',
            'suppressed',
            'suppressed_holdout',
            'aborted',
            'held',
            'discarded'
        )
    );

CREATE INDEX IF NOT EXISTS outbox_scope_held_idx
    ON {{schema}}.outbox (scope, created_at DESC, id DESC)
    WHERE status = 'held';
