-- Add optional Discord user snowflake to notification_recipients.
-- Raw Discord snowflakes live in the PII-scoped recipient table, never in
-- zero-PII profiles.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.notification_recipients
    ADD COLUMN discord_user_id text CHECK (discord_user_id ~ '^[0-9]{17,22}$');

CREATE INDEX notification_recipients_discord_idx
    ON {{schema}}.notification_recipients (scope, discord_user_id)
    WHERE discord_user_id IS NOT NULL AND erased_at IS NULL;

COMMENT ON COLUMN {{schema}}.notification_recipients.discord_user_id IS 'Optional 17-22 digit Discord user snowflake for opt-in DM delivery; cleared on erasure.';
