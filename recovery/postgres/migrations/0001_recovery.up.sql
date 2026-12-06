-- Event-driven purchase recovery: per-channel marketing consents, scheduled
-- recovery jobs with attribution, and payment-failure velocity tracking.
-- {{schema}} is the schema the host names for this library.

CREATE TABLE {{schema}}.marketing_consents (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    user_id uuid NOT NULL,
    channel text NOT NULL CHECK (channel IN ('email', 'discord', 'sms')),
    opted_in boolean NOT NULL,
    source text NOT NULL DEFAULT '' CHECK (octet_length(source) <= 128),
    disclosure_version text NOT NULL DEFAULT '' CHECK (octet_length(disclosure_version) <= 128),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, user_id, channel),
    CHECK (channel <> 'sms' OR NOT opted_in OR octet_length(disclosure_version) > 0)
);

CREATE TABLE {{schema}}.recovery_jobs (
    id uuid NOT NULL DEFAULT uuidv7(),
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    user_id uuid NOT NULL,
    rule_kind text NOT NULL CHECK (rule_kind IN ('abandoned_checkout', 'failed_first_payment', 'browse_abandonment')),
    channel text NOT NULL CHECK (channel IN ('email', 'discord', 'sms', 'inbox')),
    dedupe_key text NOT NULL CHECK (octet_length(dedupe_key) BETWEEN 1 AND 256),
    status text NOT NULL CHECK (status IN (
        'scheduled',
        'processing',
        'sent',
        'suppressed_purchased',
        'suppressed_entitled',
        'suppressed_consent',
        'suppressed_cap',
        'suppressed_abuse',
        'failed'
    )),
    due_at timestamptz NOT NULL,
    checkout_session_id text CHECK (checkout_session_id IS NULL OR octet_length(checkout_session_id) <= 256),
    product_keys text[] NOT NULL DEFAULT '{}'::text[],
    decline_cause text CHECK (decline_cause IS NULL OR octet_length(decline_cause) <= 128),
    decline_reason text CHECK (decline_reason IS NULL OR octet_length(decline_reason) <= 128),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(payload) = 'object' AND octet_length(payload::text) <= 8192),
    sent_at timestamptz,
    suppressed_reason text CHECK (suppressed_reason IS NULL OR octet_length(suppressed_reason) <= 256),
    recovered_at timestamptz,
    recovered_checkout_session_id text CHECK (recovered_checkout_session_id IS NULL OR octet_length(recovered_checkout_session_id) <= 256),
    recovered_amount bigint CHECK (recovered_amount IS NULL OR recovered_amount >= 0),
    recovered_currency text CHECK (recovered_currency IS NULL OR octet_length(recovered_currency) BETWEEN 1 AND 16),
    attribution_kind text CHECK (attribution_kind IS NULL OR attribution_kind IN ('direct_link', 'window_7d')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, id),
    UNIQUE (scope, dedupe_key)
);

CREATE INDEX recovery_jobs_due_idx
    ON {{schema}}.recovery_jobs (status, due_at)
    WHERE status = 'scheduled';
CREATE INDEX recovery_jobs_user_status_idx
    ON {{schema}}.recovery_jobs (scope, user_id, status, sent_at DESC);
CREATE INDEX recovery_jobs_scope_created_idx
    ON {{schema}}.recovery_jobs (scope, created_at DESC);

CREATE TABLE {{schema}}.recovery_payment_failures (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    user_id uuid NOT NULL,
    dedupe_key text NOT NULL CHECK (octet_length(dedupe_key) BETWEEN 1 AND 256),
    decline_cause text NOT NULL DEFAULT '' CHECK (octet_length(decline_cause) <= 128),
    decline_reason text NOT NULL DEFAULT '' CHECK (octet_length(decline_reason) <= 128),
    suspected_abuse boolean NOT NULL DEFAULT false,
    occurred_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, id),
    UNIQUE (scope, dedupe_key)
);

CREATE INDEX recovery_payment_failures_user_time_idx
    ON {{schema}}.recovery_payment_failures (scope, user_id, occurred_at DESC);

COMMENT ON TABLE {{schema}}.marketing_consents IS 'Per-channel marketing opt-in consent (email, discord, sms). SMS opt-in requires a non-empty disclosure_version.';
COMMENT ON TABLE {{schema}}.recovery_jobs IS 'Event-driven purchase recovery jobs with entitlement/purchase suppression and 7-day attribution.';
COMMENT ON TABLE {{schema}}.recovery_payment_failures IS 'Live failed payment attempt log used by the card-tester velocity guard (15m / 24h windows).';
