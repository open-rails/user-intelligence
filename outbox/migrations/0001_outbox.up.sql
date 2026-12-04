-- The outbox: every message sent through User Intelligence, one row per
-- channel. A queued row is due work; a final row is the record. A sensitive
-- message (a code, a sign-in or reset link) keeps neither address nor content.
-- A final row (sent or failed) is never updated: its updated_at is when it
-- became final, and retention deletes by it.
-- {{schema}} is the schema the host names for this library.
CREATE TABLE {{schema}}.outbox (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    message_id text CHECK (octet_length(message_id) BETWEEN 1 AND 512),
    user_id text CHECK (octet_length(user_id) BETWEEN 1 AND 512),
    channel text NOT NULL CHECK (channel IN ('email', 'sms')),
    category text NOT NULL CHECK (octet_length(category) <= 128 AND category ~ '^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)*$'),
    sensitive boolean NOT NULL,
    address text CHECK (octet_length(address) BETWEEN 1 AND 320),
    content jsonb CHECK (jsonb_typeof(content) = 'object'),
    status text NOT NULL CHECK (status IN ('queued', 'sending', 'sent', 'failed')),
    attempts integer NOT NULL CHECK (attempts >= 0),
    due_at timestamptz,
    error text CHECK (octet_length(error) BETWEEN 1 AND 1024),
    sent_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (scope, id),
    UNIQUE (scope, message_id, channel),
    CHECK ((sensitive = (content IS NULL)) AND (sensitive = (address IS NULL))),
    CHECK ((status IN ('queued', 'sending')) = (due_at IS NOT NULL)),
    CHECK ((status = 'sent') = (sent_at IS NOT NULL))
);
CREATE INDEX outbox_due_idx ON {{schema}}.outbox (due_at) WHERE due_at IS NOT NULL;
CREATE INDEX outbox_user_idx ON {{schema}}.outbox (scope, user_id, created_at DESC, id DESC) WHERE user_id IS NOT NULL;
CREATE INDEX outbox_address_idx ON {{schema}}.outbox (scope, address) WHERE address IS NOT NULL;
CREATE INDEX outbox_final_idx ON {{schema}}.outbox (updated_at) WHERE due_at IS NULL;
