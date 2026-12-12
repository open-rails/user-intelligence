-- Multi-column extended statistics on (scope, system, kind, active) so PostgreSQL
-- does not assume system and kind are independent and underestimate small systems
-- on shared multi-system catalog tables (which otherwise causes Postgres to abandon
-- PGroonga, pg_trgm, and GIN search indexes for sequential pkey filtering).
-- {{schema}} is the schema the host names for this library.
CREATE STATISTICS IF NOT EXISTS {{schema}}.catalog_items_scope_system_kind_active_stats
    (dependencies, ndistinct, mcv)
    ON scope, system, kind, active
    FROM {{schema}}.catalog_items;

ANALYZE {{schema}}.catalog_items;
