-- The customer inbox. {{schema}} is the schema the host names for this library.

-- One row per recipient that was ever addressed: the lock every write takes and
-- the erasure tombstone. App erasure bumps revision, so a transaction holding an
-- older snapshot cannot lock the row and write past the fence.
CREATE TABLE {{schema}}.notification_recipients (
    scope text NOT NULL,
    audience text NOT NULL CHECK (audience IN ('user', 'operator')),
    recipient uuid NOT NULL,
    erased_at timestamptz,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    -- Marketing consent: one opt-in flag per person, with when it last
    -- changed. Transactional notices ignore it; erasure clears it.
    marketing boolean NOT NULL DEFAULT false,
    marketing_set_at timestamptz,
    PRIMARY KEY (scope, audience, recipient),
    CONSTRAINT notification_recipients_marketing_check CHECK (NOT marketing OR marketing_set_at IS NOT NULL)
);

CREATE TABLE {{schema}}.notifications (
    scope text NOT NULL,
    id text NOT NULL,
    audience text NOT NULL,
    recipient uuid NOT NULL,
    source text NOT NULL,
    source_scope text NOT NULL,
    source_id text NOT NULL,
    source_subject text NOT NULL DEFAULT '',
    visibility text NOT NULL CHECK (visibility IN ('tenant', 'app')),
    app_id text NOT NULL DEFAULT '',
    kind text NOT NULL,
    data jsonb NOT NULL CHECK (jsonb_typeof(data) = 'object'),
    severity text NOT NULL DEFAULT '',
    status text NOT NULL DEFAULT '' CHECK (status IN ('', 'open', 'resolved', 'dismissed')),
    action_requested boolean NOT NULL DEFAULT false,
    producer_revision bigint NOT NULL CHECK (producer_revision > 0),
    producer_hash bytea NOT NULL CHECK (octet_length(producer_hash) = 32),
    withdrawn boolean NOT NULL DEFAULT false,
    revision bigint NOT NULL DEFAULT 1 CHECK (revision > 0),
    created_at timestamptz NOT NULL,
    read_at timestamptz,
    dismissed_at timestamptz,
    resolved_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope, id),
    UNIQUE (scope, audience, recipient, source, source_scope, source_id),
    FOREIGN KEY (scope, audience, recipient) REFERENCES {{schema}}.notification_recipients (scope, audience, recipient),
    CHECK ((visibility = 'app') = (app_id <> '')),
    CHECK (status = '' OR action_requested),
    CHECK ((status IN ('resolved', 'dismissed')) = (resolved_at IS NOT NULL))
);
CREATE INDEX notifications_inbox_idx
    ON {{schema}}.notifications (scope, audience, recipient, created_at DESC, id DESC);
CREATE INDEX notifications_unread_idx
    ON {{schema}}.notifications (scope, audience, recipient, created_at DESC, id DESC)
    WHERE read_at IS NULL;
CREATE INDEX notifications_visible_idx
    ON {{schema}}.notifications (scope, audience, recipient, created_at DESC, id DESC)
    WHERE NOT withdrawn AND dismissed_at IS NULL;
CREATE INDEX notifications_app_idx
    ON {{schema}}.notifications (scope, audience, recipient, visibility, app_id, created_at DESC, id DESC);

-- Permanent per-app erasure fences: the app's items are deleted and delayed
-- publications for it are dropped. Tenant-wide items and other apps survive.
CREATE TABLE {{schema}}.notification_app_erasures (
    scope text NOT NULL,
    audience text NOT NULL,
    recipient uuid NOT NULL,
    app_id text NOT NULL CHECK (app_id <> ''),
    erased_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (scope, audience, recipient, app_id),
    FOREIGN KEY (scope, audience, recipient) REFERENCES {{schema}}.notification_recipients (scope, audience, recipient)
);
