-- Operator-configured named click-funnels per scope.
-- {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.journey_funnels (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    slug text NOT NULL CHECK (slug ~ '^[a-z0-9]([a-z0-9_-]{0,126}[a-z0-9])?$'),
    name text NOT NULL CHECK (octet_length(name) BETWEEN 1 AND 128),
    description text NOT NULL DEFAULT '' CHECK (octet_length(description) <= 1024),
    window_seconds integer NOT NULL DEFAULT 0 CHECK (window_seconds >= 0),
    steps jsonb NOT NULL CHECK (
        jsonb_typeof(steps) = 'array'
        AND jsonb_array_length(steps) BETWEEN 2 AND 10
        AND octet_length(steps::text) <= 16384
    ),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, id),
    UNIQUE (scope, slug)
);

CREATE INDEX journey_funnels_scope_created_idx
    ON {{schema}}.journey_funnels (scope, created_at ASC, slug ASC);

COMMENT ON TABLE {{schema}}.journey_funnels IS 'Operator-defined named click-funnels evaluated with strict ordered step conversion over journey_events.';
COMMENT ON COLUMN {{schema}}.journey_funnels.slug IS 'URL-safe funnel identifier unique within scope.';
COMMENT ON COLUMN {{schema}}.journey_funnels.window_seconds IS 'Optional max conversion window in seconds from step 1; 0 means full query range.';
COMMENT ON COLUMN {{schema}}.journey_funnels.steps IS 'Ordered JSON array of 2-10 FunnelStepDef matchers.';
