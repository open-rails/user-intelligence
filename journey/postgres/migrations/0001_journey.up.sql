-- High-intent buying funnel telemetry and anonymous visitor-to-user stitching.
-- {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.journey_events (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    occurred_at timestamptz NOT NULL DEFAULT now(),
    kind text NOT NULL CHECK (kind IN (
        'page_viewed',
        'cta_clicked',
        'auth_started',
        'auth_completed',
        'checkout_created',
        'checkout_abandoned',
        'checkout_paid',
        'payment_failed'
    )),
    user_id uuid,
    visitor_hash text CHECK (visitor_hash ~ '^[0-9a-f]{64}$'),
    external_id text CHECK (octet_length(external_id) BETWEEN 1 AND 256),
    signed_in boolean NOT NULL DEFAULT false,
    country text NOT NULL DEFAULT '' CHECK (country = '' OR country ~ '^[A-Z]{2}$'),
    device_class text NOT NULL DEFAULT 'unknown' CHECK (device_class IN ('mobile', 'desktop', 'unknown')),
    path text NOT NULL DEFAULT '' CHECK (octet_length(path) <= 512),
    product_key text NOT NULL DEFAULT '' CHECK (octet_length(product_key) <= 128),
    checkout_session_id text NOT NULL DEFAULT '' CHECK (octet_length(checkout_session_id) <= 256),
    utm_source text NOT NULL DEFAULT '' CHECK (octet_length(utm_source) <= 256),
    utm_medium text NOT NULL DEFAULT '' CHECK (octet_length(utm_medium) <= 256),
    utm_campaign text NOT NULL DEFAULT '' CHECK (octet_length(utm_campaign) <= 256),
    referrer text NOT NULL DEFAULT '' CHECK (octet_length(referrer) <= 512),
    affiliate text NOT NULL DEFAULT '' CHECK (octet_length(affiliate) <= 256),
    properties jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(properties) = 'object' AND octet_length(properties::text) <= 8192),
    PRIMARY KEY (scope, id),
    CHECK (user_id IS NOT NULL OR visitor_hash IS NOT NULL)
);

CREATE UNIQUE INDEX journey_events_external_idx
    ON {{schema}}.journey_events (scope, external_id)
    WHERE external_id IS NOT NULL;
CREATE INDEX journey_events_scope_time_idx
    ON {{schema}}.journey_events (scope, occurred_at DESC, id DESC);
CREATE INDEX journey_events_user_idx
    ON {{schema}}.journey_events (scope, user_id, occurred_at DESC, id DESC)
    WHERE user_id IS NOT NULL;
CREATE INDEX journey_events_visitor_unlinked_idx
    ON {{schema}}.journey_events (scope, visitor_hash, occurred_at DESC)
    WHERE user_id IS NULL AND visitor_hash IS NOT NULL;
CREATE INDEX journey_events_unlinked_occurred_idx
    ON {{schema}}.journey_events (occurred_at)
    WHERE user_id IS NULL;
CREATE INDEX journey_events_linked_occurred_idx
    ON {{schema}}.journey_events (occurred_at)
    WHERE user_id IS NOT NULL;

CREATE TABLE {{schema}}.journey_visitor_links (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    visitor_hash text NOT NULL CHECK (visitor_hash ~ '^[0-9a-f]{64}$'),
    user_id uuid NOT NULL,
    linked_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, visitor_hash)
);

CREATE INDEX journey_visitor_links_user_idx
    ON {{schema}}.journey_visitor_links (scope, user_id);

COMMENT ON TABLE {{schema}}.journey_events IS 'Passive high-intent buying funnel events. Stores SHA-256 visitor hashes and coarse country/device buckets; never stores raw visitor tokens, raw IPs, or raw user agents.';
COMMENT ON COLUMN {{schema}}.journey_events.scope IS 'Tenant or site namespace, as the inbox''s.';
COMMENT ON COLUMN {{schema}}.journey_events.visitor_hash IS 'Hex SHA-256 of scope || '':'' || first-party visitor token.';
COMMENT ON COLUMN {{schema}}.journey_events.external_id IS 'Optional idempotency key for server-side billing events (e.g. OpenRails evt_...).';
COMMENT ON TABLE {{schema}}.journey_visitor_links IS 'First-link-wins anonymous visitor_hash to user_id stitching table.';
