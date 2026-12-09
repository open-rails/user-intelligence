-- Lightweight content catalog metadata for popularity rankings, personalized
-- recommendations, and search.
-- {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.catalog_items (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    system text NOT NULL CHECK (system ~ '^[a-z][a-z0-9_-]{0,63}$'),
    kind text NOT NULL CHECK (kind ~ '^[a-z][a-z0-9_-]{0,63}$'),
    id text NOT NULL CHECK (octet_length(id) BETWEEN 1 AND 512),
    title text NOT NULL CHECK (octet_length(title) BETWEEN 1 AND 512),
    description text NOT NULL DEFAULT '' CHECK (octet_length(description) <= 8192),
    tags text[] NOT NULL DEFAULT '{}'::text[],
    creators text[] NOT NULL DEFAULT '{}'::text[],
    language text NOT NULL DEFAULT '' CHECK (octet_length(language) <= 32),
    published_at timestamptz,
    active boolean NOT NULL DEFAULT true,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(metadata) = 'object' AND octet_length(metadata::text) <= 16384),
    updated_at timestamptz NOT NULL DEFAULT now(),
    search_tsv tsvector GENERATED ALWAYS AS (
        to_tsvector('simple', coalesce(title, '') || ' ' || coalesce(description, ''))
    ) STORED,
    PRIMARY KEY (scope, system, kind, id)
);

CREATE INDEX catalog_items_active_kind_published_idx
    ON {{schema}}.catalog_items (scope, system, kind, published_at DESC NULLS LAST, updated_at DESC, id ASC)
    WHERE active = true;

CREATE INDEX catalog_items_tags_gin_idx
    ON {{schema}}.catalog_items USING GIN (tags);

CREATE INDEX catalog_items_creators_gin_idx
    ON {{schema}}.catalog_items USING GIN (creators);

CREATE INDEX catalog_items_search_tsv_gin_idx
    ON {{schema}}.catalog_items USING GIN (search_tsv);

COMMENT ON TABLE {{schema}}.catalog_items IS 'Lightweight content catalog metadata synced by host apps for popularity rankings, personalized recommendations, and search.';
COMMENT ON COLUMN {{schema}}.catalog_items.scope IS 'Tenant or site namespace, as the inbox''s.';
COMMENT ON COLUMN {{schema}}.catalog_items.tags IS 'Normalized lowercase tags for faceted filtering and affinity scoring.';
COMMENT ON COLUMN {{schema}}.catalog_items.creators IS 'Normalized lowercase creator identifiers for affinity scoring.';
COMMENT ON COLUMN {{schema}}.catalog_items.search_tsv IS 'Generated simple full-text search vector over title and description.';
