-- Tighten notifications_unread_idx to exclude dismissed and withdrawn rows
-- so active unread inbox queries scan a smaller partial index.
-- {{schema}} is the schema the host names for this library.
DROP INDEX IF EXISTS {{schema}}.notifications_unread_idx;
CREATE INDEX notifications_unread_idx
    ON {{schema}}.notifications (scope, audience, recipient, created_at DESC, id DESC)
    WHERE read_at IS NULL AND dismissed_at IS NULL AND NOT withdrawn;
