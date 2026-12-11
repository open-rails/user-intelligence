-- Scale indexes for non-active ListByIDs hydration, oldest/title browse sorts,
-- idempotent PGroonga/pg_trgm index creation for databases that enabled
-- extensions after 0003, and removal of unused GIN indexes that add write
-- amplification.
-- {{schema}} is the schema the host names for this library.

CREATE INDEX IF NOT EXISTS catalog_items_scope_id_idx
    ON {{schema}}.catalog_items (scope, id);

CREATE INDEX IF NOT EXISTS catalog_items_scope_published_asc_active_idx
    ON {{schema}}.catalog_items (scope, published_at ASC NULLS LAST, updated_at ASC, system ASC, kind ASC, id ASC)
    WHERE active = true;

CREATE INDEX IF NOT EXISTS catalog_items_scope_norm_title_active_idx
    ON {{schema}}.catalog_items (scope, norm_title ASC, system ASC, kind ASC, id ASC)
    WHERE active = true;

-- Idempotently ensure optional PGroonga indexes exist when pgroonga was
-- installed after migration 0003.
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
                $idx$CREATE INDEX IF NOT EXISTS catalog_items_search_terms_pgroonga_idx ON {{schema}}.catalog_items USING pgroonga (search_terms) WITH (tokenizer=%L, normalizer=%L)$idx$,
                'TokenBigram',
                'NormalizerNFKC150("unify_kana", true)'
            );
        EXCEPTION WHEN OTHERS THEN
            EXECUTE $idx$CREATE INDEX IF NOT EXISTS catalog_items_search_terms_pgroonga_idx ON {{schema}}.catalog_items USING pgroonga (search_terms)$idx$;
        END;

        EXECUTE format(
            $idx$CREATE INDEX IF NOT EXISTS catalog_items_body_pgroonga_idx ON {{schema}}.catalog_items USING pgroonga (body_text %I.pgroonga_text_regexp_ops_v2)$idx$,
            ext_schema
        );
    END IF;
END
$$;

-- Idempotently ensure optional pg_trgm index exists when pg_trgm was installed
-- after migration 0003.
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
            $idx$CREATE INDEX IF NOT EXISTS catalog_items_body_trgm_idx ON {{schema}}.catalog_items USING gin (body_text %I.gin_trgm_ops)$idx$,
            ext_schema
        );
    END IF;
END
$$;

-- Drop dead GIN indexes that cannot accelerate any query:
--   - search_tsv is superseded by search_weighted_tsv and never queried.
--   - blocked_countries is queried with NOT ($N = ANY(...)), which cannot use GIN.
--   - access_tiers is queried with (cardinality(access_tiers) = 0 OR ...), which defeats GIN.
DROP INDEX IF EXISTS {{schema}}.catalog_items_search_tsv_gin_idx;
DROP INDEX IF EXISTS {{schema}}.catalog_items_blocked_countries_gin_idx;
DROP INDEX IF EXISTS {{schema}}.catalog_items_access_tiers_gin_idx;
