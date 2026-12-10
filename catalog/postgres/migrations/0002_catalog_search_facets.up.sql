-- Algolia-style search and recommendation filter facets: access tiers,
-- geo-blocked countries, and active language index on catalog_items.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.catalog_items
    ADD COLUMN access_tiers text[] NOT NULL DEFAULT '{}'::text[],
    ADD COLUMN blocked_countries text[] NOT NULL DEFAULT '{}'::text[];

CREATE INDEX catalog_items_language_idx
    ON {{schema}}.catalog_items (scope, language)
    WHERE active = true AND language <> '';

CREATE INDEX catalog_items_access_tiers_gin_idx
    ON {{schema}}.catalog_items USING GIN (access_tiers);

CREATE INDEX catalog_items_blocked_countries_gin_idx
    ON {{schema}}.catalog_items USING GIN (blocked_countries);

COMMENT ON COLUMN {{schema}}.catalog_items.access_tiers IS 'Normalized lowercase membership/entitlement tiers permitted to view this item; empty means free/public.';
COMMENT ON COLUMN {{schema}}.catalog_items.blocked_countries IS 'Uppercase ISO-3166-1 alpha-2 country codes where this item is geo-blocked.';
