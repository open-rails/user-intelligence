// Package embed is the deferred semantic plane: it accepts documents through a
// neutral sink, embeds them with a registered model and answers its own
// semantic queries. ContentKit never calls into it and has no semantic path;
// combining these results with keyword results is the host's job.
package embed

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-rails/user-intelligence/provider"
)

// Ref is a tenant-scoped reference to host content: the work, and optionally
// one of its versions.
type Ref struct {
	TenantID         string
	ContentKind      string
	ContentID        string
	ContentVersionID string
}

// Key identifies one document: a reference in one language.
type Key struct {
	Ref
	Language string
}

// Document is one indexable document. Version orders deliveries of one Key and
// only ever moves forward, tombstones included.
type Document struct {
	Key
	Version  int64
	Title    string
	Aliases  []string
	Keywords []string
}

// maxTextRunes bounds what is sent to the provider; titles and tags are short,
// and a runaway document is a cost incident.
const maxTextRunes = 4000

// Text is what the provider embeds. Empty means the document is not indexable.
func (d Document) Text() string {
	var b strings.Builder
	b.WriteString(strings.TrimSpace(d.Title))
	if s := joinNonEmpty(d.Aliases); s != "" {
		b.WriteString("\naliases: ")
		b.WriteString(s)
	}
	if s := joinNonEmpty(d.Keywords); s != "" {
		b.WriteString("\nkeywords: ")
		b.WriteString(s)
	}
	text := strings.TrimSpace(b.String())
	if r := []rune(text); len(r) > maxTextRunes {
		text = string(r[:maxTextRunes])
	}
	return text
}

func joinNonEmpty(in []string) string {
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return strings.Join(out, ", ")
}

func (k Key) validate(tenant string) error {
	switch {
	case k.TenantID == "":
		return fmt.Errorf("embed: tenant is required")
	case k.TenantID != tenant:
		return fmt.Errorf("embed: reference of tenant %q in an index bound to %q", k.TenantID, tenant)
	case k.ContentKind == "":
		return fmt.Errorf("embed: content kind is required")
	case k.ContentID == "":
		return fmt.Errorf("embed: content id is required")
	case strings.TrimSpace(k.Language) == "":
		return fmt.Errorf("embed: language is required")
	}
	return nil
}

// Model is one registered embedding model. Dims is fixed per model: it sizes
// the halfvec index and is part of a document's digest, so narrowing or
// widening a model re-embeds its documents.
type Model struct {
	Name     string
	Dims     int
	Modality string // "text" (default)
}

// Eligibility is the host's authorization join. Search never returns a
// reference it has not passed; there is no way to disable it.
type Eligibility interface {
	// Allow returns the subset of refs the actor may see, in any order.
	Allow(ctx context.Context, actor string, refs []Ref) ([]Ref, error)
}

// EligibilityFunc adapts a function to the port.
type EligibilityFunc func(ctx context.Context, actor string, refs []Ref) ([]Ref, error)

func (f EligibilityFunc) Allow(ctx context.Context, actor string, refs []Ref) ([]Ref, error) {
	return f(ctx, actor, refs)
}

// Config builds an Index. Models must list every model documents are stored
// for; QueryModel (default: the first) answers Search.
type Config struct {
	Pool        *pgxpool.Pool
	Schema      string
	Tenant      string
	Provider    provider.Embedder
	Models      []Model
	QueryModel  string
	Eligibility Eligibility
	Logger      *slog.Logger
}

// Index is the semantic index of one tenant.
type Index struct {
	pool        *pgxpool.Pool
	schema      string
	tenant      string
	provider    provider.Embedder
	models      []Model
	byName      map[string]Model
	queryModel  Model
	eligibility Eligibility
	log         *slog.Logger

	tables tables
	mu     sync.Mutex
}

type tables struct{ documents, models, deadLetters string }

// New validates the configuration and binds the index to one tenant.
func New(cfg Config) (*Index, error) {
	if cfg.Pool == nil {
		return nil, fmt.Errorf("embed: pool is required")
	}
	if strings.TrimSpace(cfg.Tenant) == "" {
		return nil, fmt.Errorf("embed: tenant is required")
	}
	if len(cfg.Models) == 0 {
		return nil, fmt.Errorf("embed: at least one model is required")
	}
	schema := cfg.Schema
	if schema == "" {
		schema = "user_intelligence"
	}
	idx := &Index{
		pool:        cfg.Pool,
		schema:      schema,
		tenant:      cfg.Tenant,
		provider:    cfg.Provider,
		eligibility: cfg.Eligibility,
		log:         cfg.Logger,
		byName:      map[string]Model{},
		tables: tables{
			documents:   pgx.Identifier{schema, "embed_documents"}.Sanitize(),
			models:      pgx.Identifier{schema, "embed_models"}.Sanitize(),
			deadLetters: pgx.Identifier{schema, "embed_dead_letters"}.Sanitize(),
		},
	}
	if idx.log == nil {
		idx.log = slog.Default()
	}
	for _, m := range cfg.Models {
		if strings.TrimSpace(m.Name) == "" || m.Dims <= 0 {
			return nil, fmt.Errorf("embed: model %q needs a name and positive dimensions", m.Name)
		}
		if m.Modality == "" {
			m.Modality = "text"
		}
		if _, dup := idx.byName[m.Name]; dup {
			return nil, fmt.Errorf("embed: model %q is registered twice", m.Name)
		}
		idx.byName[m.Name] = m
		idx.models = append(idx.models, m)
	}
	idx.queryModel = idx.models[0]
	if cfg.QueryModel != "" {
		m, ok := idx.byName[cfg.QueryModel]
		if !ok {
			return nil, fmt.Errorf("embed: query model %q is not registered", cfg.QueryModel)
		}
		idx.queryModel = m
	}
	return idx, nil
}

// Models returns the registered models.
func (i *Index) Models() []Model { return append([]Model(nil), i.models...) }

// Put stores or refreshes a document for every registered model. A version at
// or below the stored one is ignored, so redelivery is free and a late
// delivery can neither resurrect a tombstone nor overwrite a newer document.
func (i *Index) Put(ctx context.Context, doc Document) error {
	if err := doc.Key.validate(i.tenant); err != nil {
		return err
	}
	if doc.Version <= 0 {
		return fmt.Errorf("embed: document version must be positive")
	}
	text := doc.Text()
	if text == "" {
		return i.Delete(ctx, doc.Key, doc.Version)
	}
	for _, m := range i.models {
		if _, err := i.pool.Exec(ctx, `
			INSERT INTO `+i.tables.documents+`
				(tenant_id, content_kind, content_id, content_version_id, language, model,
				 sink_version, deleted, text, text_digest)
			VALUES ($1,$2,$3,$4,$5,$6,$7,false,$8,$9)
			ON CONFLICT (tenant_id, content_kind, content_id, content_version_id, language, model)
			DO UPDATE SET
				sink_version = EXCLUDED.sink_version,
				deleted      = false,
				text         = EXCLUDED.text,
				text_digest  = EXCLUDED.text_digest,
				-- identical text keeps its vector: redelivery costs no tokens
				embedded_version = CASE
					WHEN `+i.tables.documents+`.embedded_digest = EXCLUDED.text_digest
					 AND `+i.tables.documents+`.embedding IS NOT NULL
					THEN EXCLUDED.sink_version
					ELSE `+i.tables.documents+`.embedded_version END,
				attempts        = 0,
				next_attempt_at = now(),
				last_error      = NULL,
				updated_at      = now()
			WHERE EXCLUDED.sink_version > `+i.tables.documents+`.sink_version`,
			doc.TenantID, doc.ContentKind, doc.ContentID, doc.ContentVersionID, doc.Language, m.Name,
			doc.Version, text, digest(text, m)); err != nil {
			return fmt.Errorf("embed: put document: %w", err)
		}
	}
	return nil
}

// Delete tombstones a document for every model, keeping the version.
func (i *Index) Delete(ctx context.Context, key Key, version int64) error {
	if err := key.validate(i.tenant); err != nil {
		return err
	}
	if version <= 0 {
		return fmt.Errorf("embed: document version must be positive")
	}
	for _, m := range i.models {
		if _, err := i.pool.Exec(ctx, `
			INSERT INTO `+i.tables.documents+`
				(tenant_id, content_kind, content_id, content_version_id, language, model,
				 sink_version, deleted, text, text_digest)
			VALUES ($1,$2,$3,$4,$5,$6,$7,true,'','')
			ON CONFLICT (tenant_id, content_kind, content_id, content_version_id, language, model)
			DO UPDATE SET
				sink_version     = EXCLUDED.sink_version,
				deleted          = true,
				text             = '',
				text_digest      = '',
				embedding        = NULL,
				embedded_version = NULL,
				embedded_digest  = '',
				last_error       = NULL,
				updated_at       = now()
			WHERE EXCLUDED.sink_version > `+i.tables.documents+`.sink_version`,
			key.TenantID, key.ContentKind, key.ContentID, key.ContentVersionID, key.Language, m.Name,
			version); err != nil {
			return fmt.Errorf("embed: delete document: %w", err)
		}
	}
	return nil
}

// Pending counts documents whose vector is older than their delivered text.
func (i *Index) Pending(ctx context.Context, model string) (int, error) {
	if model == "" {
		model = i.queryModel.Name
	}
	var n int
	err := i.pool.QueryRow(ctx, `SELECT count(*) FROM `+i.tables.documents+`
		WHERE tenant_id=$1 AND model=$2 AND deleted=false
		  AND (embedded_version IS NULL OR embedded_version < sink_version)`, i.tenant, model).Scan(&n)
	return n, err
}

// digest fences re-embedding: the same text under the same model and width
// never pays for a second vector.
func digest(text string, m Model) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%d\x00%s", m.Name, m.Dims, text)))
	return hex.EncodeToString(sum[:])
}
