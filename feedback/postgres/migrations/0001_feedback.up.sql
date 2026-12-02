-- Customer feedback. {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.feedback (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    customer_id uuid NOT NULL,
    prompt text NOT NULL CHECK (prompt ~ '^[a-z][a-z0-9_-]{0,63}$'),
    subject_system text CHECK (subject_system ~ '^[a-z][a-z0-9_-]{0,63}$'),
    subject_type text CHECK (subject_type ~ '^[a-z][a-z0-9_-]{0,63}$'),
    subject_id text CHECK (octet_length(subject_id) BETWEEN 1 AND 512),
    text text NOT NULL CHECK (char_length(text) <= 5000),
    producer text NOT NULL CHECK (producer ~ '^[a-z][a-z0-9_-]{0,63}$'),
    created_at timestamptz NOT NULL DEFAULT now(),
    erased_at timestamptz,
    PRIMARY KEY (scope, id),
    CHECK ((subject_system IS NULL) = (subject_type IS NULL) AND (subject_type IS NULL) = (subject_id IS NULL)),
    CHECK ((erased_at IS NULL) = (text <> ''))
);
CREATE INDEX feedback_created_idx ON {{schema}}.feedback (scope, created_at DESC, id DESC);
CREATE INDEX feedback_customer_idx ON {{schema}}.feedback (scope, customer_id, created_at DESC, id DESC);
CREATE INDEX feedback_prompt_idx ON {{schema}}.feedback (scope, prompt, created_at DESC, id DESC);
CREATE INDEX feedback_subject_idx ON {{schema}}.feedback (scope, subject_system, subject_type, subject_id, created_at DESC, id DESC)
    WHERE subject_id IS NOT NULL;

COMMENT ON TABLE {{schema}}.feedback IS 'Customers'' own words: one row per answer, appended and never overwritten; erasure blanks the text.';
COMMENT ON COLUMN {{schema}}.feedback.scope IS 'The tenant namespace, as the inbox''s.';
COMMENT ON COLUMN {{schema}}.feedback.id IS 'The answer''s UUIDv7, or an import''s stable UUID.';
COMMENT ON COLUMN {{schema}}.feedback.customer_id IS 'The host''s stable customer UUID, the inbox''s recipient identity.';
COMMENT ON COLUMN {{schema}}.feedback.prompt IS 'What asked, such as cancellation.';
COMMENT ON COLUMN {{schema}}.feedback.subject_system IS 'The system the answer is about, such as openrails; no foreign key.';
COMMENT ON COLUMN {{schema}}.feedback.subject_type IS 'The kind of object it is about there, such as subscription.';
COMMENT ON COLUMN {{schema}}.feedback.subject_id IS 'That object''s ID there, as the customer or producer claimed it.';
COMMENT ON COLUMN {{schema}}.feedback.text IS 'The customer''s free text; empty only once erased.';
COMMENT ON COLUMN {{schema}}.feedback.producer IS 'Who recorded it: customer through the handler, or the host''s importer.';
COMMENT ON COLUMN {{schema}}.feedback.created_at IS 'When the customer answered.';
COMMENT ON COLUMN {{schema}}.feedback.erased_at IS 'When the customer''s erasure blanked the text.';
