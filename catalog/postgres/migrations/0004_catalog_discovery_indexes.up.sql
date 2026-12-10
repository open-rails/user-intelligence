-- Additive index for bounded batch hydration by item ID (ListByIDs) without
-- full-catalog scans.
-- {{schema}} is the schema the host names for this library.
CREATE INDEX catalog_items_scope_id_active_idx
    ON {{schema}}.catalog_items (scope, id)
    WHERE active = true;
