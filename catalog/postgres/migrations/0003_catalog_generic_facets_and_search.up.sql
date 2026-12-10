-- Generic flat facets, numeric facets, public card payloads, aliases, and
-- multi-language lexical/fuzzy search columns and indexes on catalog_items.
-- {{schema}} is the schema the host names for this library.

ALTER TABLE {{schema}}.catalog_items
    ADD COLUMN aliases text[] NOT NULL DEFAULT '{}'::text[],
    ADD COLUMN facets jsonb NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(facets) = 'object' AND octet_length(facets::text) <= 16384),
    ADD COLUMN numeric_facets jsonb NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(numeric_facets) = 'object' AND octet_length(numeric_facets::text) <= 4096),
    ADD COLUMN card jsonb NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(card) = 'object' AND octet_length(card::text) <= 16384);

-- Schema-local IMMUTABLE PARALLEL SAFE search text normalizer.
-- Preserves Japanese dakuten/handakuten (U+3099/U+309A), Hangul, and all
-- short/non-English titles (no English stopword stripping).
CREATE OR REPLACE FUNCTION {{schema}}.ui_search_normalize(value text) RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT btrim(
        regexp_replace(
            lower(
                normalize(
                    regexp_replace(
                        normalize(
                            regexp_replace(coalesce(value, ''), U&'[\200B\200C\200D\FEFF]', '', 'g'),
                            NFKD
                        ),
                        U&'[\0300-\036F]',
                        '',
                        'g'
                    ),
                    NFC
                )
            ),
            '\s+',
            ' ',
            'g'
        )
    );
$$;

CREATE OR REPLACE FUNCTION {{schema}}.ui_search_terms(
    title text,
    aliases text[],
    tags text[],
    creators text[]
) RETURNS text[]
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT coalesce(array_agg(norm ORDER BY ord), '{}'::text[])
    FROM (
        SELECT {{schema}}.ui_search_normalize(raw_val) AS norm, ord
        FROM unnest(
            ARRAY[coalesce(title, '')]
            || coalesce(aliases, '{}'::text[])
            || coalesce(tags, '{}'::text[])
            || coalesce(creators, '{}'::text[])
        ) WITH ORDINALITY AS t(raw_val, ord)
    ) s
    WHERE norm <> '';
$$;

-- Newline-delimited normalized title + aliases so LIKE '%q%' never spans across
-- adjacent aliases.
CREATE OR REPLACE FUNCTION {{schema}}.ui_search_names(
    title text,
    aliases text[]
) RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT coalesce(string_agg(norm, E'\n' ORDER BY ord), '')
    FROM (
        SELECT {{schema}}.ui_search_normalize(raw_val) AS norm, ord
        FROM unnest(
            ARRAY[coalesce(title, '')]
            || coalesce(aliases, '{}'::text[])
        ) WITH ORDINALITY AS t(raw_val, ord)
    ) s
    WHERE norm <> '';
$$;

CREATE OR REPLACE FUNCTION {{schema}}.ui_search_body(
    title text,
    aliases text[],
    description text,
    tags text[],
    creators text[]
) RETURNS text
LANGUAGE sql
IMMUTABLE
PARALLEL SAFE
AS $$
    SELECT coalesce(string_agg(norm, ' ' ORDER BY ord), '')
    FROM (
        SELECT {{schema}}.ui_search_normalize(raw_val) AS norm, ord
        FROM unnest(
            ARRAY[coalesce(title, '')]
            || coalesce(aliases, '{}'::text[])
            || ARRAY[coalesce(description, '')]
            || coalesce(tags, '{}'::text[])
            || coalesce(creators, '{}'::text[])
        ) WITH ORDINALITY AS t(raw_val, ord)
    ) s
    WHERE norm <> '';
$$;

-- Keep legacy search_tsv intact; add normalized generated columns and weighted
-- simple FTS vector alongside it.
ALTER TABLE {{schema}}.catalog_items
    ADD COLUMN norm_title text GENERATED ALWAYS AS (
        {{schema}}.ui_search_normalize(title)
    ) STORED,
    ADD COLUMN search_terms text[] GENERATED ALWAYS AS (
        {{schema}}.ui_search_terms(title, aliases, tags, creators)
    ) STORED,
    ADD COLUMN names_text text GENERATED ALWAYS AS (
        {{schema}}.ui_search_names(title, aliases)
    ) STORED,
    ADD COLUMN body_text text GENERATED ALWAYS AS (
        {{schema}}.ui_search_body(title, aliases, description, tags, creators)
    ) STORED,
    ADD COLUMN search_weighted_tsv tsvector GENERATED ALWAYS AS (
        setweight(to_tsvector('simple', {{schema}}.ui_search_normalize(title)), 'A') ||
        setweight(to_tsvector('simple', {{schema}}.ui_search_names('', aliases)), 'B') ||
        setweight(to_tsvector('simple', {{schema}}.ui_search_body('', '{}'::text[], description, tags, creators)), 'C')
    ) STORED;

CREATE INDEX catalog_items_facets_gin_idx
    ON {{schema}}.catalog_items USING GIN (facets jsonb_path_ops);

CREATE INDEX catalog_items_search_terms_gin_idx
    ON {{schema}}.catalog_items USING GIN (search_terms);

CREATE INDEX catalog_items_weighted_tsv_gin_idx
    ON {{schema}}.catalog_items USING GIN (search_weighted_tsv);

CREATE INDEX catalog_items_norm_title_prefix_idx
    ON {{schema}}.catalog_items (scope, language, norm_title text_pattern_ops)
    WHERE active = true;

-- Optional PGroonga indexes (when pgroonga extension is installed in the database).
DO $$
DECLARE
    ext_schema text;
BEGIN
    SELECT n.nspname INTO ext_schema
    FROM pg_extension e
    JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pgroonga';

    IF ext_schema IS NOT NULL THEN
        BEGIN
            EXECUTE format(
                $idx$CREATE INDEX catalog_items_search_terms_pgroonga_idx ON {{schema}}.catalog_items USING pgroonga (search_terms) WITH (tokenizer=%L, normalizer=%L)$idx$,
                'TokenBigram',
                'NormalizerNFKC150("unify_kana", true)'
            );
        EXCEPTION WHEN OTHERS THEN
            EXECUTE $idx$CREATE INDEX catalog_items_search_terms_pgroonga_idx ON {{schema}}.catalog_items USING pgroonga (search_terms)$idx$;
        END;

        EXECUTE format(
            $idx$CREATE INDEX catalog_items_body_pgroonga_idx ON {{schema}}.catalog_items USING pgroonga (body_text %I.pgroonga_text_regexp_ops_v2)$idx$,
            ext_schema
        );
    END IF;
END
$$;

-- Optional pg_trgm index (when pg_trgm extension is installed in the database).
DO $$
DECLARE
    ext_schema text;
BEGIN
    SELECT n.nspname INTO ext_schema
    FROM pg_extension e
    JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_trgm';

    IF ext_schema IS NOT NULL THEN
        EXECUTE format(
            $idx$CREATE INDEX catalog_items_body_trgm_idx ON {{schema}}.catalog_items USING gin (body_text %I.gin_trgm_ops)$idx$,
            ext_schema
        );
    END IF;
END
$$;

COMMENT ON COLUMN {{schema}}.catalog_items.aliases IS 'Alternative/localized titles indexed alongside title for exact, prefix, substring, and fuzzy search.';
COMMENT ON COLUMN {{schema}}.catalog_items.facets IS 'Generic flat string-array facets keyed by ValidKey identifiers, indexed via jsonb_path_ops.';
COMMENT ON COLUMN {{schema}}.catalog_items.numeric_facets IS 'Generic numeric facets keyed by ValidKey identifiers for range filtering.';
COMMENT ON COLUMN {{schema}}.catalog_items.card IS 'Public non-PII rendering payload returned directly on RankedItem without re-hydrating the host store.';
