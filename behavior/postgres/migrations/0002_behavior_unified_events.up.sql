-- Unify behavioral and buying-funnel event streams on behavior_events with
-- idempotency, multi-currency value, search/recommendation attribution, and
-- funnel dimensions, plus a safe one-time backfill from legacy journey tables.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.behavior_events
    ADD COLUMN idempotency_key text CHECK (idempotency_key IS NULL OR octet_length(idempotency_key) BETWEEN 1 AND 256),
    ADD COLUMN value_currency text CHECK (value_currency IS NULL OR value_currency ~ '^[A-Z]{3}$'),
    ADD COLUMN request_id text CHECK (request_id IS NULL OR octet_length(request_id) BETWEEN 1 AND 128),
    ADD COLUMN position integer CHECK (position IS NULL OR (position >= 1 AND position <= 10000)),
    ADD COLUMN result_count integer CHECK (result_count IS NULL OR (result_count >= 0 AND result_count <= 1000000)),
    ADD COLUMN signed_in boolean NOT NULL DEFAULT false,
    ADD COLUMN country text NOT NULL DEFAULT '' CHECK (country = '' OR country ~ '^[A-Z]{2}$'),
    ADD COLUMN device_class text NOT NULL DEFAULT 'unknown' CHECK (device_class IN ('mobile', 'desktop', 'unknown')),
    ADD COLUMN path text NOT NULL DEFAULT '' CHECK (octet_length(path) <= 512),
    ADD COLUMN product_key text NOT NULL DEFAULT '' CHECK (octet_length(product_key) <= 128),
    ADD COLUMN checkout_session_id text NOT NULL DEFAULT '' CHECK (octet_length(checkout_session_id) <= 256),
    ADD COLUMN utm_source text NOT NULL DEFAULT '' CHECK (octet_length(utm_source) <= 256),
    ADD COLUMN utm_medium text NOT NULL DEFAULT '' CHECK (octet_length(utm_medium) <= 256),
    ADD COLUMN utm_campaign text NOT NULL DEFAULT '' CHECK (octet_length(utm_campaign) <= 256),
    ADD COLUMN referrer text NOT NULL DEFAULT '' CHECK (octet_length(referrer) <= 512),
    ADD COLUMN affiliate text NOT NULL DEFAULT '' CHECK (octet_length(affiliate) <= 256),
    ADD CONSTRAINT behavior_events_currency_requires_value CHECK (value_currency IS NULL OR value IS NOT NULL);

CREATE UNIQUE INDEX behavior_events_idempotency_idx
    ON {{schema}}.behavior_events (scope, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE INDEX behavior_events_request_idx
    ON {{schema}}.behavior_events (scope, request_id)
    WHERE request_id IS NOT NULL;

CREATE INDEX behavior_events_search_analytics_idx
    ON {{schema}}.behavior_events (scope, occurred_at DESC)
    WHERE kind = 'search_performed';

CREATE INDEX behavior_events_conversion_attr_idx
    ON {{schema}}.behavior_events (scope, user_id, occurred_at DESC)
    WHERE user_id IS NOT NULL AND value IS NOT NULL;

CREATE INDEX behavior_events_scope_time_idx
    ON {{schema}}.behavior_events (scope, occurred_at DESC, id DESC);

CREATE INDEX behavior_events_visitor_unlinked_idx
    ON {{schema}}.behavior_events (scope, visitor_hash, occurred_at DESC)
    WHERE user_id IS NULL AND visitor_hash IS NOT NULL;

CREATE INDEX behavior_visitor_links_linked_at_idx
    ON {{schema}}.behavior_visitor_links (linked_at, scope, visitor_hash);

DO $$
BEGIN
    IF to_regclass($q${{schema}}.journey_visitor_links$q$) IS NOT NULL THEN
        EXECUTE $sql$
            INSERT INTO {{schema}}.behavior_visitor_links (scope, visitor_hash, user_id, linked_at)
            SELECT scope, decode(visitor_hash, 'hex'), user_id, linked_at
            FROM {{schema}}.journey_visitor_links
            ON CONFLICT (scope, visitor_hash) DO NOTHING
        $sql$;
    END IF;

    IF to_regclass($q${{schema}}.journey_events$q$) IS NOT NULL THEN
        EXECUTE $sql$
            INSERT INTO {{schema}}.behavior_events (
                scope, id, occurred_at, kind, user_id, visitor_hash,
                idempotency_key, signed_in, country, device_class,
                path, product_key, checkout_session_id,
                utm_source, utm_medium, utm_campaign, referrer, affiliate,
                properties
            )
            SELECT
                scope, id, occurred_at, kind, user_id,
                CASE WHEN visitor_hash IS NOT NULL THEN decode(visitor_hash, 'hex') END,
                external_id, signed_in, country, device_class,
                path, product_key, checkout_session_id,
                utm_source, utm_medium, utm_campaign, referrer, affiliate,
                properties
            FROM {{schema}}.journey_events
            ON CONFLICT DO NOTHING
        $sql$;
    END IF;
END $$;
