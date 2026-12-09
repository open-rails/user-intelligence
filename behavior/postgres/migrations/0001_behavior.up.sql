-- Unified customer behavioral event plane and anonymous visitor-to-user stitching.
-- {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.behavior_events (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    occurred_at timestamptz NOT NULL DEFAULT now(),
    kind text NOT NULL CHECK (kind ~ '^[a-z][a-z0-9_.]{1,63}$'),
    user_id uuid,
    visitor_hash bytea CHECK (visitor_hash IS NULL OR octet_length(visitor_hash) = 32),
    subject_system text CHECK (subject_system ~ '^[a-z][a-z0-9_-]{0,63}$'),
    subject_type text CHECK (subject_type ~ '^[a-z][a-z0-9_-]{0,63}$'),
    subject_id text CHECK (octet_length(subject_id) BETWEEN 1 AND 512),
    surface text NOT NULL DEFAULT '' CHECK (octet_length(surface) <= 64),
    value double precision CHECK (value IS NULL OR (value <> 'NaN'::double precision AND value <> 'Infinity'::double precision AND value <> '-Infinity'::double precision)),
    properties jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(properties) = 'object' AND octet_length(properties::text) <= 8192),
    PRIMARY KEY (scope, id),
    CHECK (user_id IS NOT NULL OR visitor_hash IS NOT NULL),
    CHECK ((subject_system IS NULL) = (subject_type IS NULL) AND (subject_type IS NULL) = (subject_id IS NULL))
);

CREATE INDEX behavior_events_user_idx
    ON {{schema}}.behavior_events (scope, user_id, occurred_at DESC, id DESC)
    WHERE user_id IS NOT NULL;

CREATE INDEX behavior_events_subject_idx
    ON {{schema}}.behavior_events (scope, subject_system, subject_type, subject_id, occurred_at DESC)
    WHERE subject_id IS NOT NULL;

CREATE INDEX behavior_events_visitor_idx
    ON {{schema}}.behavior_events (scope, visitor_hash, occurred_at DESC)
    WHERE visitor_hash IS NOT NULL;

CREATE INDEX behavior_events_unlinked_occurred_idx
    ON {{schema}}.behavior_events (occurred_at)
    WHERE user_id IS NULL;

CREATE INDEX behavior_events_linked_occurred_idx
    ON {{schema}}.behavior_events (occurred_at)
    WHERE user_id IS NOT NULL;

CREATE TABLE {{schema}}.behavior_visitor_links (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    visitor_hash bytea NOT NULL CHECK (octet_length(visitor_hash) = 32),
    user_id uuid NOT NULL,
    linked_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, visitor_hash)
);

CREATE INDEX behavior_visitor_links_user_idx
    ON {{schema}}.behavior_visitor_links (scope, user_id);

COMMENT ON TABLE {{schema}}.behavior_events IS 'Unified customer behavioral event stream (content engagement, searches, reports, and buying-funnel events). Stores 32-byte scope-salted SHA-256 visitor_hash and PII-stripped JSONB properties; never stores raw visitor tokens or raw IPs.';
COMMENT ON COLUMN {{schema}}.behavior_events.scope IS 'Tenant or site namespace, as the inbox''s.';
COMMENT ON COLUMN {{schema}}.behavior_events.visitor_hash IS '32-byte SHA-256 of scope || '':'' || high-entropy first-party visitor token.';
COMMENT ON COLUMN {{schema}}.behavior_events.value IS 'Optional finite numeric metric such as completion ratio (0..1) or dwell seconds.';
COMMENT ON TABLE {{schema}}.behavior_visitor_links IS 'First-link-wins anonymous 32-byte visitor_hash to user_id stitching table.';
