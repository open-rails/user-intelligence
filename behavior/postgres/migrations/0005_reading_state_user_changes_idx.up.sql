-- Index for per-user incremental reading_state change polling (ORDER BY change_seq ASC).
-- {{schema}} is the schema the host names for this library.
CREATE INDEX IF NOT EXISTS reading_state_user_changes_seq_idx
    ON {{schema}}.reading_state (scope, user_id, change_seq ASC);
