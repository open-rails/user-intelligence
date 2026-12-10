-- Per-scope declarative behavioral event schemas (strict mode + custom signal/property rules).
-- {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.behavior_event_schemas (
    scope text PRIMARY KEY CHECK (octet_length(scope) BETWEEN 1 AND 512),
    strict boolean NOT NULL DEFAULT false,
    rules jsonb NOT NULL DEFAULT '[]'::jsonb,
    updated_at timestamptz NOT NULL DEFAULT now()
);
