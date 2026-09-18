-- parent: 2 sha256:2598dcb219f8bfaeaf47bdcd27ca9797aed19018657c053befc653b4dfea664a
-- Free-text grouping. The answer text lives in ContentKit; only a digest is
-- kept here, so one text is never stored twice.

-- The current group version of a namespace (a poll question, a feedback
-- space). Re-clustering writes a new version and switches this pointer; the
-- old version's assignments stay untouched.
CREATE TABLE classify_namespaces (
    tenant_id       text NOT NULL,
    namespace       text NOT NULL,
    current_version bigint NOT NULL DEFAULT 1,
    reclustered_at  timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, namespace)
);

CREATE TABLE classify_groups (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id      text NOT NULL,
    namespace      text NOT NULL,
    version        bigint NOT NULL,
    label          text NOT NULL,
    label_key      text NOT NULL,
    canonical_text text NOT NULL DEFAULT '',
    merged_into    uuid REFERENCES classify_groups(id) ON DELETE SET NULL,
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX classify_groups_label_idx
    ON classify_groups (tenant_id, namespace, version, label_key);
CREATE INDEX classify_groups_version_idx
    ON classify_groups (tenant_id, namespace, version);

-- One assignment per item per group version. source_revision is ContentKit's
-- answer revision: an older revision never overwrites a newer assignment.
CREATE TABLE classify_assignments (
    tenant_id       text NOT NULL,
    namespace       text NOT NULL,
    item_id         text NOT NULL,
    version         bigint NOT NULL,
    group_id        uuid NOT NULL REFERENCES classify_groups(id) ON DELETE CASCADE,
    subject_id      text NOT NULL DEFAULT '',
    source_revision bigint NOT NULL,
    confidence      double precision NOT NULL DEFAULT 0,
    model           text NOT NULL DEFAULT '',
    prompt_version  text NOT NULL DEFAULT '',
    text_digest     text NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, namespace, item_id, version)
);

CREATE INDEX classify_assignments_group_idx
    ON classify_assignments (group_id);
CREATE INDEX classify_assignments_subject_idx
    ON classify_assignments (tenant_id, subject_id)
    WHERE subject_id <> '';
-- The deterministic fast path: an identical answer reuses its group without
-- a provider call.
CREATE INDEX classify_assignments_digest_idx
    ON classify_assignments (tenant_id, namespace, version, text_digest);
