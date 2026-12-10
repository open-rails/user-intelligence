-- Compact per-user reading/playback state and monotonic change sequence for
-- SaaS-parity reading_state sync-back APIs (GET/DELETE /v1/reading-state,
-- GET /v1/reading-state/changes).
-- {{schema}} is the schema the host names for this library.

CREATE SEQUENCE {{schema}}.reading_state_change_seq;

CREATE TABLE {{schema}}.reading_state (
    scope text NOT NULL CHECK (octet_length(scope) BETWEEN 1 AND 512),
    user_id uuid NOT NULL,
    content_id text NOT NULL CHECK (octet_length(content_id) BETWEEN 1 AND 512),
    content_kind text NOT NULL DEFAULT '' CHECK (octet_length(content_kind) <= 64),
    version_id text NOT NULL DEFAULT '' CHECK (octet_length(version_id) <= 128),
    day date,
    last_seen timestamptz,
    outcome smallint NOT NULL DEFAULT 0,
    furthest integer NOT NULL DEFAULT 0,
    position integer,
    hidden boolean NOT NULL DEFAULT false,
    deleted_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now(),
    change_seq bigint NOT NULL DEFAULT nextval('{{schema}}.reading_state_change_seq'),
    PRIMARY KEY (scope, user_id, content_id)
);

CREATE INDEX reading_state_user_recent_idx
    ON {{schema}}.reading_state (scope, user_id, last_seen DESC NULLS LAST, content_id ASC)
    WHERE deleted_at IS NULL;

CREATE INDEX reading_state_user_hidden_idx
    ON {{schema}}.reading_state (scope, user_id, content_id)
    WHERE deleted_at IS NULL AND hidden = true;

CREATE INDEX reading_state_changes_seq_idx
    ON {{schema}}.reading_state (scope, change_seq ASC);

CREATE INDEX reading_state_changes_updated_idx
    ON {{schema}}.reading_state (scope, updated_at ASC, change_seq ASC);

CREATE INDEX reading_state_deleted_at_idx
    ON {{schema}}.reading_state (deleted_at)
    WHERE deleted_at IS NOT NULL;
