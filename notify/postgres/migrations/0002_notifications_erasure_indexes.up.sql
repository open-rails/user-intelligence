-- Partial and covering indexes for paging account- and app-erased recipients.
-- {{schema}} is the schema the host names for this library.
CREATE INDEX IF NOT EXISTS notification_recipients_erased_idx
    ON {{schema}}.notification_recipients (scope, audience, recipient)
    WHERE erased_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS notification_app_erasures_app_idx
    ON {{schema}}.notification_app_erasures (scope, audience, app_id, recipient);
