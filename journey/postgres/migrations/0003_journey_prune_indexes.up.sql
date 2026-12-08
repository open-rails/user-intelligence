-- Indexes supporting bounded hourly pruning of stale journey_visitor_links.
-- {{schema}} is the schema the host names for this library.
CREATE INDEX IF NOT EXISTS journey_visitor_links_linked_at_idx
    ON {{schema}}.journey_visitor_links (linked_at, scope, visitor_hash);

CREATE INDEX IF NOT EXISTS journey_events_visitor_idx
    ON {{schema}}.journey_events (scope, visitor_hash)
    WHERE visitor_hash IS NOT NULL;
