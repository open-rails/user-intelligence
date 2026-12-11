-- Partial index for visitor-hash GDPR erasure (EraseVisitorHashesTx) without scanning poll_votes.
-- {{schema}} is the schema the host names for this library.
CREATE INDEX IF NOT EXISTS poll_votes_visitor_erasure_idx
    ON {{schema}}.poll_votes (scope, visitor_hash)
    WHERE visitor_hash IS NOT NULL;
