-- Relax outbox.category to allow hyphenated incident/campaign slugs, add
-- threading and authorship metadata to outbox, add category-dedupe and thread
-- indexes, and create outbox_inbound_messages for bidirectional email threads.
-- {{schema}} is the schema the host names for this library.
ALTER TABLE {{schema}}.outbox
    DROP CONSTRAINT IF EXISTS outbox_category_check,
    ADD CONSTRAINT outbox_category_check CHECK (
        octet_length(category) <= 128
        AND category ~ '^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)*$'
    ),
    ADD COLUMN thread_id uuid,
    ADD COLUMN in_reply_to text CHECK (octet_length(in_reply_to) BETWEEN 1 AND 998),
    ADD COLUMN author_kind text NOT NULL DEFAULT 'system' CHECK (author_kind IN ('system', 'human', 'llm')),
    ADD COLUMN author_id text CHECK (octet_length(author_id) BETWEEN 1 AND 255);

CREATE INDEX outbox_category_user_notified_idx
    ON {{schema}}.outbox (scope, category, user_id)
    WHERE user_id IS NOT NULL AND status IN ('queued', 'sending', 'sent', 'held');

CREATE INDEX outbox_thread_idx
    ON {{schema}}.outbox (scope, thread_id, created_at ASC, id ASC)
    WHERE thread_id IS NOT NULL;

-- Mail received from customers. Every text column but external_id is untrusted:
-- the writer truncates it to these limits rather than refuse the mail.
-- matched_by is how the message found its thread; match_conflict is set when
-- another of its claims named a different thread or user.
CREATE TABLE {{schema}}.outbox_inbound_messages (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    id uuid NOT NULL DEFAULT uuidv7(),
    thread_id uuid NOT NULL,
    user_id text CHECK (octet_length(user_id) BETWEEN 1 AND 512),
    category text CHECK (
        octet_length(category) <= 128
        AND category ~ '^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)*$'
    ),
    matched_by text NOT NULL CHECK (matched_by IN ('token', 'explicit', 'header', 'stale_token', 'none')),
    match_conflict boolean NOT NULL,
    from_address text CHECK (octet_length(from_address) BETWEEN 1 AND 998),
    to_address text CHECK (octet_length(to_address) BETWEEN 1 AND 998),
    subject text CHECK (octet_length(subject) BETWEEN 1 AND 998),
    body_text text CHECK (octet_length(body_text) <= 262144),
    body_html text CHECK (octet_length(body_html) <= 262144),
    rfc_message_id text CHECK (octet_length(rfc_message_id) BETWEEN 1 AND 998),
    in_reply_to text CHECK (octet_length(in_reply_to) BETWEEN 1 AND 998),
    references_header text CHECK (octet_length(references_header) BETWEEN 1 AND 8192),
    external_id text CHECK (octet_length(external_id) BETWEEN 1 AND 512),
    received_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (scope, id)
);

CREATE UNIQUE INDEX outbox_inbound_external_id_idx
    ON {{schema}}.outbox_inbound_messages (scope, external_id)
    WHERE external_id IS NOT NULL;

CREATE INDEX outbox_inbound_user_idx
    ON {{schema}}.outbox_inbound_messages (scope, user_id, received_at DESC, id DESC)
    WHERE user_id IS NOT NULL;

CREATE INDEX outbox_inbound_thread_idx
    ON {{schema}}.outbox_inbound_messages (scope, thread_id, received_at ASC, id ASC);

CREATE INDEX outbox_inbound_rfc_message_id_idx
    ON {{schema}}.outbox_inbound_messages (scope, rfc_message_id)
    WHERE rfc_message_id IS NOT NULL;

CREATE INDEX outbox_inbound_from_addr_idx
    ON {{schema}}.outbox_inbound_messages (
        scope,
        lower(coalesce(btrim(substring(from_address FROM '<([^<>]+)>')), from_address))
    )
    WHERE from_address IS NOT NULL;

CREATE INDEX outbox_inbound_created_idx
    ON {{schema}}.outbox_inbound_messages (created_at);
