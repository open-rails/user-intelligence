-- Add Discord DM opt-in consent, consent audit metadata, IANA timezone,
-- account-merge pointer, and JSONB/timezone lookup indexes to profiles.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.profiles
    ADD COLUMN consent_discord_dm boolean NOT NULL DEFAULT false,
    ADD COLUMN consented_at timestamptz,
    ADD COLUMN consent_source text NOT NULL DEFAULT '' CHECK (octet_length(consent_source) <= 128),
    ADD COLUMN timezone text NOT NULL DEFAULT '' CHECK (octet_length(timezone) <= 64),
    ADD COLUMN merged_into_user_id uuid;

CREATE INDEX profiles_timezone_idx
    ON {{schema}}.profiles (scope, timezone)
    WHERE erased_at IS NULL AND timezone <> '';

CREATE INDEX profiles_traits_gin_idx
    ON {{schema}}.profiles USING gin (traits jsonb_path_ops)
    WHERE erased_at IS NULL;

COMMENT ON COLUMN {{schema}}.profiles.consent_discord_dm IS 'Explicit opt-in flag for Discord DM delivery (never stores raw Discord snowflakes).';
COMMENT ON COLUMN {{schema}}.profiles.consented_at IS 'Timestamp when consent preferences were last updated.';
COMMENT ON COLUMN {{schema}}.profiles.consent_source IS 'Origin of the latest consent change (e.g. one_click_unsubscribe, api, signup).';
COMMENT ON COLUMN {{schema}}.profiles.timezone IS 'Validated IANA timezone identifier (e.g. America/New_York); empty when unset.';
COMMENT ON COLUMN {{schema}}.profiles.merged_into_user_id IS 'Optional canonical user UUID when this profile was merged into another account.';
