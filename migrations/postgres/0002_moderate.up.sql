-- parent: 1 sha256:1aab860a5b23821c07bf488ab3610f963144cf269d4432b04af69057a12e9e9c
-- Moderation: what was submitted, every verdict ever reached on it, the
-- description proposals a verdict can apply, and the operator issues that
-- "please fix" reports collapse into.

-- One screened text. The model sees this text and `actor` (an opaque subject
-- id) and nothing else; erasure deletes the row and cascades.
CREATE TABLE moderation_submissions (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id    text NOT NULL,
    namespace    text NOT NULL,
    subject_type text NOT NULL,
    subject_id   text NOT NULL,
    item_id      text NOT NULL DEFAULT '',
    actor        text NOT NULL DEFAULT '',
    text         text NOT NULL,
    text_digest  text NOT NULL,
    -- Current state, maintained beside the append-only ledger below so the
    -- review queue is one index scan.
    state        text NOT NULL DEFAULT 'held' CHECK (state IN ('approved', 'held', 'rejected')),
    reason       text NOT NULL DEFAULT '',
    reviewer     text NOT NULL DEFAULT '',
    reviewed_at  timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX moderation_submissions_queue_idx
    ON moderation_submissions (tenant_id, namespace, created_at, id)
    WHERE state = 'held';
CREATE INDEX moderation_submissions_actor_idx
    ON moderation_submissions (tenant_id, actor);
CREATE INDEX moderation_submissions_subject_idx
    ON moderation_submissions (tenant_id, namespace, subject_type, subject_id, created_at DESC);

-- Append-only decision ledger. Automatic verdicts carry model + prompt
-- version; a human decision carries reviewer. Nothing updates or deletes a
-- row here; erasure removes the submission and the cascade takes the ledger.
CREATE TABLE moderation_verdicts (
    id             uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    submission_id  uuid NOT NULL REFERENCES moderation_submissions(id) ON DELETE CASCADE,
    decision       text NOT NULL CHECK (decision IN ('approve', 'reject', 'review')),
    reason         text NOT NULL DEFAULT '',
    model          text NOT NULL DEFAULT '',
    prompt_version text NOT NULL DEFAULT '',
    confidence     double precision NOT NULL DEFAULT 0,
    reviewer       text NOT NULL DEFAULT '',
    decided_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX moderation_verdicts_submission_idx
    ON moderation_verdicts (submission_id, decided_at DESC, id DESC);
-- Few-shot source: human decisions, newest first, per namespace.
CREATE INDEX moderation_verdicts_reviewed_idx
    ON moderation_verdicts (decided_at DESC)
    WHERE reviewer <> '';

-- A description proposal is a diff against one subject revision. It applies
-- only while that revision is still current; the host's ProposalApplier does
-- the compare-and-set.
CREATE TABLE moderation_proposals (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    submission_id    uuid NOT NULL UNIQUE REFERENCES moderation_submissions(id) ON DELETE CASCADE,
    tenant_id        text NOT NULL,
    subject_type     text NOT NULL,
    subject_id       text NOT NULL,
    base_revision    bigint NOT NULL,
    base_text        text NOT NULL DEFAULT '',
    proposed_text    text NOT NULL,
    status           text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'applied', 'stale', 'rejected')),
    applied_revision bigint,
    applied_at       timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX moderation_proposals_pending_idx
    ON moderation_proposals (tenant_id, created_at, id)
    WHERE status = 'pending';

-- Operator issues: one open issue per (subject, theme); repeated reports bump
-- report_count instead of inserting a duplicate.
CREATE TABLE operator_issues (
    id            uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id     text NOT NULL,
    subject_type  text NOT NULL,
    subject_id    text NOT NULL,
    theme         text NOT NULL,
    title         text NOT NULL,
    status        text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
    report_count  integer NOT NULL DEFAULT 0,
    first_seen_at timestamptz NOT NULL DEFAULT now(),
    last_seen_at  timestamptz NOT NULL DEFAULT now(),
    closed_at     timestamptz,
    closed_by     text NOT NULL DEFAULT ''
);

CREATE UNIQUE INDEX operator_issues_open_idx
    ON operator_issues (tenant_id, subject_type, subject_id, theme)
    WHERE status = 'open';
CREATE INDEX operator_issues_status_idx
    ON operator_issues (tenant_id, status, last_seen_at DESC);

-- Which submissions reported an issue. Erasure deletes the submission, the
-- link cascades, and report_count is recomputed from what is left.
CREATE TABLE operator_issue_reports (
    issue_id      uuid NOT NULL REFERENCES operator_issues(id) ON DELETE CASCADE,
    submission_id uuid NOT NULL REFERENCES moderation_submissions(id) ON DELETE CASCADE,
    reported_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (issue_id, submission_id)
);
