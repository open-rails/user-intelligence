-- Partial indexes for active catalog browse (newest/oldest), kind discovery,
-- and language-agnostic normalized title prefix searches.
-- {{schema}} is the schema the host names for this library.
CREATE INDEX IF NOT EXISTS catalog_items_scope_published_active_idx
    ON {{schema}}.catalog_items (scope, published_at DESC NULLS LAST, updated_at DESC, system, kind, id)
    WHERE active = true;

CREATE INDEX IF NOT EXISTS catalog_items_scope_kind_active_idx
    ON {{schema}}.catalog_items (scope, kind)
    WHERE active = true;

CREATE INDEX IF NOT EXISTS catalog_items_scope_norm_title_prefix_idx
    ON {{schema}}.catalog_items (scope, norm_title text_pattern_ops)
    WHERE active = true;
