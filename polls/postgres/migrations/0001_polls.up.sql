-- First-class single-select and multi-select polls.
-- {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.poll_questions (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    question text NOT NULL CHECK (char_length(question) BETWEEN 1 AND 1000),
    language text NOT NULL DEFAULT 'en' CHECK (octet_length(language) BETWEEN 1 AND 32),
    max_choices integer NOT NULL DEFAULT 1 CHECK (max_choices >= 1),
    allow_vote_change boolean NOT NULL DEFAULT false,
    is_active boolean NOT NULL DEFAULT true,
    live_at timestamptz NOT NULL DEFAULT now(),
    closes_at timestamptz,
    subject_system text CHECK (subject_system ~ '^[a-z][a-z0-9_-]{0,63}$'),
    subject_type text CHECK (subject_type ~ '^[a-z][a-z0-9_-]{0,63}$'),
    subject_id text CHECK (octet_length(subject_id) BETWEEN 1 AND 512),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    PRIMARY KEY (scope, id),
    CHECK (closes_at IS NULL OR closes_at > live_at),
    CHECK ((subject_system IS NULL) = (subject_type IS NULL) AND (subject_type IS NULL) = (subject_id IS NULL))
);

CREATE INDEX poll_questions_active_idx
    ON {{schema}}.poll_questions (scope, language, live_at DESC, id DESC)
    WHERE deleted_at IS NULL AND is_active = true;

CREATE INDEX poll_questions_subject_idx
    ON {{schema}}.poll_questions (scope, subject_system, subject_type, subject_id, live_at DESC, id DESC)
    WHERE deleted_at IS NULL AND subject_id IS NOT NULL;

CREATE TABLE {{schema}}.poll_options (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    question_id uuid NOT NULL,
    position integer NOT NULL CHECK (position >= 0),
    label text NOT NULL CHECK (char_length(label) BETWEEN 1 AND 256),
    image_key text NOT NULL DEFAULT '' CHECK (octet_length(image_key) <= 512),
    PRIMARY KEY (scope, id),
    FOREIGN KEY (scope, question_id) REFERENCES {{schema}}.poll_questions (scope, id) ON DELETE CASCADE,
    UNIQUE (scope, question_id, position)
);

CREATE INDEX poll_options_question_idx
    ON {{schema}}.poll_options (scope, question_id, position ASC, id ASC);

CREATE TABLE {{schema}}.poll_votes (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    question_id uuid NOT NULL,
    option_id uuid NOT NULL,
    user_id uuid,
    visitor_hash bytea CHECK (visitor_hash IS NULL OR octet_length(visitor_hash) = 32),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (scope, id),
    FOREIGN KEY (scope, question_id) REFERENCES {{schema}}.poll_questions (scope, id) ON DELETE CASCADE,
    FOREIGN KEY (scope, option_id) REFERENCES {{schema}}.poll_options (scope, id) ON DELETE CASCADE,
    CHECK ((user_id IS NOT NULL AND visitor_hash IS NULL) OR (user_id IS NULL AND visitor_hash IS NOT NULL))
);

CREATE UNIQUE INDEX poll_votes_user_option_idx
    ON {{schema}}.poll_votes (scope, question_id, option_id, user_id)
    WHERE user_id IS NOT NULL;

CREATE UNIQUE INDEX poll_votes_visitor_option_idx
    ON {{schema}}.poll_votes (scope, question_id, option_id, visitor_hash)
    WHERE visitor_hash IS NOT NULL;

CREATE INDEX poll_votes_question_idx
    ON {{schema}}.poll_votes (scope, question_id, option_id);

CREATE INDEX poll_votes_user_erasure_idx
    ON {{schema}}.poll_votes (scope, user_id)
    WHERE user_id IS NOT NULL;

COMMENT ON TABLE {{schema}}.poll_questions IS 'Single-select and multi-select poll questions, standalone or attached to an external subject.';
COMMENT ON COLUMN {{schema}}.poll_questions.scope IS 'Tenant or site namespace, as the inbox''s.';
COMMENT ON COLUMN {{schema}}.poll_questions.max_choices IS 'Maximum distinct options a voter may select (1 = single-select, >1 = multi-select).';
COMMENT ON COLUMN {{schema}}.poll_questions.allow_vote_change IS 'Whether an existing voter may replace their selections while the poll is open.';
COMMENT ON COLUMN {{schema}}.poll_questions.subject_system IS 'Optional system the poll is attached to (e.g. contentkit); no foreign key.';
COMMENT ON COLUMN {{schema}}.poll_questions.subject_type IS 'Optional kind of object the poll is attached to (e.g. post, channel).';
COMMENT ON COLUMN {{schema}}.poll_questions.subject_id IS 'Optional identifier of the attached object.';
COMMENT ON TABLE {{schema}}.poll_options IS 'Ordered selectable choices belonging to a poll question.';
COMMENT ON TABLE {{schema}}.poll_votes IS 'One row per selected option per voter. Stores user_id OR 32-byte scope-salted SHA-256 visitor_hash; never stores raw tokens or raw IPs.';
