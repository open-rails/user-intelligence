-- Unified customer profiles: bounded non-PII traits, billing snapshot,
-- per-channel and per-topic opt-in consent, proactive outreach guardrails,
-- and erasure tombstones.
-- {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.profiles (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    user_id uuid NOT NULL,
    traits jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(traits) = 'object' AND octet_length(traits::text) <= 16384),
    billing_status text NOT NULL DEFAULT '' CHECK (octet_length(billing_status) <= 64),
    billing_plan_key text NOT NULL DEFAULT '' CHECK (octet_length(billing_plan_key) <= 128),
    billing_active boolean NOT NULL DEFAULT false,
    billing_updated_at timestamptz,
    consent_email_marketing boolean NOT NULL DEFAULT false,
    consent_sms_marketing boolean NOT NULL DEFAULT false,
    consent_proactive_outreach boolean NOT NULL DEFAULT false,
    consent_topics jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(consent_topics) = 'object' AND octet_length(consent_topics::text) <= 8192),
    last_proactive_at timestamptz,
    proactive_count_30d integer NOT NULL DEFAULT 0 CHECK (proactive_count_30d >= 0),
    proactive_send_times timestamptz[] NOT NULL DEFAULT '{}'::timestamptz[],
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    erased_at timestamptz,
    PRIMARY KEY (scope, user_id)
);

CREATE INDEX profiles_billing_active_idx
    ON {{schema}}.profiles (scope, billing_plan_key, updated_at DESC)
    WHERE erased_at IS NULL AND billing_active = true;

CREATE INDEX profiles_proactive_eligible_idx
    ON {{schema}}.profiles (scope, last_proactive_at NULLS FIRST)
    WHERE erased_at IS NULL AND consent_proactive_outreach = true;

COMMENT ON TABLE {{schema}}.profiles IS 'Unified customer profiles holding bounded non-PII traits, billing state, per-channel/topic consent, proactive outreach counters, and erasure tombstones.';
COMMENT ON COLUMN {{schema}}.profiles.scope IS 'Tenant or site namespace, as the inbox''s.';
COMMENT ON COLUMN {{schema}}.profiles.traits IS 'Bounded non-PII JSONB customer traits; never stores emails, phones, raw IPs, or credentials.';
COMMENT ON COLUMN {{schema}}.profiles.proactive_send_times IS 'Rolling 30-day timestamps of proactive outreach sends used to maintain exact proactive_count_30d.';
COMMENT ON COLUMN {{schema}}.profiles.erased_at IS 'Set on account erasure; clears all traits/billing/consent/counters and fences future writes.';
