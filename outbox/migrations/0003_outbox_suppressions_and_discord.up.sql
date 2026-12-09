-- Extend outbox for opt-in Discord DM delivery, message classification,
-- experiment/guardrail metadata, and a PII-minimized unified suppression ledger.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.outbox
    DROP CONSTRAINT IF EXISTS outbox_channel_check,
    DROP CONSTRAINT IF EXISTS outbox_status_check,
    ADD CONSTRAINT outbox_channel_check CHECK (channel IN ('email', 'sms', 'discord_dm')),
    ADD CONSTRAINT outbox_status_check CHECK (status IN ('queued', 'sending', 'sent', 'failed', 'suppressed', 'suppressed_holdout', 'aborted')),
    ADD COLUMN classification text NOT NULL DEFAULT 'transactional' CHECK (classification IN ('transactional', 'marketing', 'outreach')),
    ADD COLUMN experiment_key text CHECK (octet_length(experiment_key) BETWEEN 1 AND 128),
    ADD COLUMN guardrails jsonb CHECK (guardrails IS NULL OR (jsonb_typeof(guardrails) = 'object' AND octet_length(guardrails::text) <= 4096));

CREATE INDEX outbox_freq_cap_idx
    ON {{schema}}.outbox (scope, user_id, channel, classification, sent_at DESC)
    WHERE status = 'sent' AND user_id IS NOT NULL;

CREATE INDEX outbox_holdout_analytics_idx
    ON {{schema}}.outbox (scope, created_at DESC, experiment_key, status)
    WHERE status IN ('sent', 'suppressed_holdout') AND user_id IS NOT NULL;

-- Unified, PII-minimized suppression ledger across email, SMS, and Discord DM.
-- Destinations are stored only as scoped SHA-256 digests (never raw emails,
-- phone numbers, or Discord snowflakes).
CREATE TABLE {{schema}}.suppressions (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    channel text NOT NULL CHECK (channel IN ('email', 'sms', 'discord_dm')),
    user_id text CHECK (octet_length(user_id) BETWEEN 1 AND 512),
    destination_hash bytea CHECK (octet_length(destination_hash) = 32),
    reason text NOT NULL CHECK (reason IN ('unsubscribe', 'hard_bounce', 'spam_complaint', 'sms_stop', 'discord_dm_closed', 'manual')),
    source text NOT NULL DEFAULT '' CHECK (octet_length(source) <= 128),
    created_at timestamptz NOT NULL DEFAULT now(),
    lifted_at timestamptz,
    PRIMARY KEY (scope, id),
    CHECK (user_id IS NOT NULL OR destination_hash IS NOT NULL)
);

CREATE UNIQUE INDEX suppressions_active_user_idx
    ON {{schema}}.suppressions (scope, channel, user_id, reason)
    WHERE lifted_at IS NULL AND user_id IS NOT NULL;

CREATE UNIQUE INDEX suppressions_active_dest_idx
    ON {{schema}}.suppressions (scope, channel, destination_hash, reason)
    WHERE lifted_at IS NULL AND destination_hash IS NOT NULL;

CREATE INDEX suppressions_scope_active_idx
    ON {{schema}}.suppressions (scope, created_at DESC, id DESC)
    WHERE lifted_at IS NULL;

CREATE INDEX suppressions_user_all_idx
    ON {{schema}}.suppressions (scope, user_id)
    WHERE user_id IS NOT NULL;

CREATE INDEX suppressions_dest_all_idx
    ON {{schema}}.suppressions (scope, destination_hash)
    WHERE destination_hash IS NOT NULL;

COMMENT ON TABLE {{schema}}.suppressions IS 'PII-minimized delivery suppression ledger keyed by user_id and/or scoped SHA-256 destination digest.';
COMMENT ON COLUMN {{schema}}.suppressions.destination_hash IS 'SHA-256 of scope + NUL + channel + NUL + normalized destination address.';
