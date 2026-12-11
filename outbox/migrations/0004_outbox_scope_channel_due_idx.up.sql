-- Composite partial index for scope-filtered and channel-filtered worker claim queries.
-- {{schema}} is the schema the host names for this library.
CREATE INDEX IF NOT EXISTS outbox_scope_channel_due_idx
    ON {{schema}}.outbox (scope, channel, due_at)
    WHERE due_at IS NOT NULL;
