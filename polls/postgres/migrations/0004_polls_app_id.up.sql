-- Per-site application isolation for poll_questions while preserving
-- tenant-scoped GDPR erasure across poll_votes.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.poll_questions
    ADD COLUMN IF NOT EXISTS app_id text NOT NULL DEFAULT '' CHECK (octet_length(app_id) <= 512);

CREATE INDEX IF NOT EXISTS poll_questions_scope_app_active_idx
    ON {{schema}}.poll_questions (scope, app_id, language, live_at DESC, id DESC)
    WHERE deleted_at IS NULL AND is_active = true;

CREATE INDEX IF NOT EXISTS poll_questions_scope_app_list_idx
    ON {{schema}}.poll_questions (scope, app_id, live_at DESC, id DESC)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS poll_questions_scope_app_subject_idx
    ON {{schema}}.poll_questions (scope, app_id, subject_system, subject_type, subject_id, live_at DESC, id DESC)
    WHERE deleted_at IS NULL AND subject_id IS NOT NULL;

COMMENT ON COLUMN {{schema}}.poll_questions.app_id IS 'Optional per-site application identifier isolating polls across apps sharing a tenant scope.';
