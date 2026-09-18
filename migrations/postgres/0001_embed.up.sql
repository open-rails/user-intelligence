-- parent: root
-- The semantic index: ContentKit's DocumentSink lands here, the backfill
-- worker turns landed text into vectors, and the query API reads them.
-- Vectors are halfvec: pgvector must be installed on the search_path.
CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;

-- Model registry: the canonical model names this installation embeds with.
-- Vendor model ids never reach the database.
CREATE TABLE embed_models (
    model      text PRIMARY KEY,
    dims       integer NOT NULL CHECK (dims > 0),
    modality   text NOT NULL DEFAULT 'text',
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- One row per (document, model). sink_version is ContentKit's document
-- version and only ever moves forward: it survives a delete as the tombstone
-- that a late upsert cannot resurrect. embedded_version records the version
-- the stored vector was built from, so a stale worker result cannot overwrite
-- a newer delivery.
CREATE TABLE embed_documents (
    tenant_id          text NOT NULL,
    content_kind       text NOT NULL,
    content_id         text NOT NULL,
    content_version_id text NOT NULL DEFAULT '',
    language           text NOT NULL,
    model              text NOT NULL REFERENCES embed_models(model) ON DELETE CASCADE,
    sink_version       bigint NOT NULL,
    deleted            boolean NOT NULL DEFAULT false,
    text               text NOT NULL DEFAULT '',
    text_digest        text NOT NULL DEFAULT '',
    embedding          halfvec,
    embedded_version   bigint,
    embedded_digest    text NOT NULL DEFAULT '',
    embedded_at        timestamptz,
    attempts           integer NOT NULL DEFAULT 0,
    next_attempt_at    timestamptz NOT NULL DEFAULT now(),
    last_error         text,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, content_kind, content_id, content_version_id, language, model)
);

-- The worker's claim scan: documents whose vector is older than the delivered
-- text. Per-model HNSW indexes are built at runtime (embed.EnsureIndexes);
-- they need the model's fixed dimension, which config owns, not this lineage.
CREATE INDEX embed_documents_pending_idx
    ON embed_documents (next_attempt_at, model)
    WHERE deleted = false AND (embedded_version IS NULL OR embedded_version < sink_version);

CREATE INDEX embed_documents_model_idx
    ON embed_documents (model, tenant_id, content_kind, language)
    WHERE deleted = false AND embedding IS NOT NULL;

-- Terminal failures, so the working set stays small and an operator can see
-- what never embedded.
CREATE TABLE embed_dead_letters (
    tenant_id          text NOT NULL,
    content_kind       text NOT NULL,
    content_id         text NOT NULL,
    content_version_id text NOT NULL DEFAULT '',
    language           text NOT NULL,
    model              text NOT NULL,
    sink_version       bigint NOT NULL,
    attempts           integer NOT NULL,
    error              text NOT NULL,
    failed_at          timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, content_kind, content_id, content_version_id, language, model)
);
