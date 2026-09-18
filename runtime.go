// Package intelligence wires the AI layer into a host: one runtime over the
// host's pool, the ContentKit ports it implements, and the operator HTTP
// surface. The modules under embed/, moderate/ and classify/ are usable on
// their own and know nothing about ContentKit; this package is the only place
// the two vocabularies meet.
package intelligence

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-rails/user-intelligence/classify"
	"github.com/open-rails/user-intelligence/embed"
	"github.com/open-rails/user-intelligence/migrate"
	"github.com/open-rails/user-intelligence/moderate"
	"github.com/open-rails/user-intelligence/privacy"
	"github.com/open-rails/user-intelligence/provider"
)

// Config builds a Runtime. Every module is optional: a host that only wants
// comment moderation configures Moderate and leaves the rest zero.
type Config struct {
	Pool   *pgxpool.Pool
	Schema string // default: user_intelligence
	Tenant string

	// Provider is the AI endpoint. Without it the modules still work and stay
	// deterministic: moderation holds everything for review and grouping
	// collapses identical answers only.
	Provider provider.Config
	// ChatModel is the canonical model moderation and classification use.
	ChatModel string

	Embed    *EmbedConfig
	Moderate *ModerateConfig
	Classify *ClassifyConfig

	// Operator identifies the human behind an operator HTTP request. Without
	// it the HTTP surface refuses every request: the host mounts these routes
	// behind its own admin door and says who is knocking.
	Operator Operator
	Logger   *slog.Logger
}

// EmbedConfig enables the semantic index.
type EmbedConfig struct {
	Models      []embed.Model
	QueryModel  string
	Eligibility embed.Eligibility
}

// ModerateConfig enables moderation.
type ModerateConfig struct {
	Policies []moderate.Policy
	Applier  moderate.ProposalApplier
	Timeout  time.Duration
	// Namespaces maps a ContentKit item kind ("comment", "post") to a policy
	// namespace. Both default to "comments".
	Namespaces map[string]string
}

// ClassifyConfig enables free-text grouping.
type ClassifyConfig struct {
	Candidates int
	Timeout    time.Duration
}

// Operator reads the acting operator from a request context.
type Operator interface {
	Operator(ctx context.Context) (id string, ok bool)
}

// OperatorFunc adapts a function to the port.
type OperatorFunc func(ctx context.Context) (string, bool)

func (f OperatorFunc) Operator(ctx context.Context) (string, bool) { return f(ctx) }

// Runtime is one tenant's AI layer.
type Runtime struct {
	tenant     string
	log        *slog.Logger
	client     *provider.OpenAI
	index      *embed.Index
	moderator  *moderate.Moderator
	classifier *classify.Classifier
	eraser     *privacy.Eraser
	namespaces map[string]string
	operator   Operator
}

// Migrate applies this library's lineage. It is independent of ContentKit's,
// so a host calls both from its own migrate step in any order.
func Migrate(ctx context.Context, db *sql.DB, schema string) error {
	return migrate.Postgres(ctx, db, schema)
}

// New builds the configured modules.
func New(cfg Config) (*Runtime, error) {
	if cfg.Pool == nil {
		return nil, fmt.Errorf("intelligence: pool is required")
	}
	if strings.TrimSpace(cfg.Tenant) == "" {
		return nil, fmt.Errorf("intelligence: tenant is required")
	}
	schema := cfg.Schema
	if schema == "" {
		schema = migrate.DefaultSchema
	}
	rt := &Runtime{tenant: cfg.Tenant, log: cfg.Logger, operator: cfg.Operator, namespaces: map[string]string{}}
	if rt.log == nil {
		rt.log = slog.Default()
	}
	if strings.TrimSpace(cfg.Provider.BaseURL) != "" {
		client, err := provider.New(cfg.Provider)
		if err != nil {
			return nil, err
		}
		rt.client = client
	}
	if c := cfg.Embed; c != nil {
		idx, err := embed.New(embed.Config{
			Pool: cfg.Pool, Schema: schema, Tenant: cfg.Tenant,
			Provider: embedderOrNil(rt.client), Models: c.Models, QueryModel: c.QueryModel,
			Eligibility: c.Eligibility, Logger: rt.log,
		})
		if err != nil {
			return nil, err
		}
		rt.index = idx
	}
	if c := cfg.Moderate; c != nil {
		m, err := moderate.New(moderate.Config{
			Pool: cfg.Pool, Schema: schema, Tenant: cfg.Tenant,
			Provider: chatterOrNil(rt.client), Model: cfg.ChatModel,
			Policies: c.Policies, Applier: c.Applier, Timeout: c.Timeout, Logger: rt.log,
		})
		if err != nil {
			return nil, err
		}
		rt.moderator = m
		for kind, namespace := range c.Namespaces {
			rt.namespaces[kind] = namespace
		}
	}
	if c := cfg.Classify; c != nil {
		cl, err := classify.New(classify.Config{
			Pool: cfg.Pool, Schema: schema, Tenant: cfg.Tenant,
			Provider: chatterOrNil(rt.client), Model: cfg.ChatModel,
			Candidates: c.Candidates, Timeout: c.Timeout, Logger: rt.log,
		})
		if err != nil {
			return nil, err
		}
		rt.classifier = cl
	}
	modules := map[string]privacy.Module{}
	if rt.moderator != nil {
		modules["moderate"] = rt.moderator
	}
	if rt.classifier != nil {
		modules["classify"] = rt.classifier
	}
	eraser, err := privacy.New(cfg.Tenant, modules)
	if err != nil {
		return nil, err
	}
	rt.eraser = eraser
	return rt, nil
}

// Index is the semantic index, or nil when embedding is not configured. Its
// query API is User Intelligence's own; ContentKit has no semantic path.
func (r *Runtime) Index() *embed.Index { return r.index }

// Moderator is the moderation module, or nil.
func (r *Runtime) Moderator() *moderate.Moderator { return r.moderator }

// Classifier is the grouping module, or nil.
func (r *Runtime) Classifier() *classify.Classifier { return r.classifier }

// Privacy is the erasure entry point; register it with ContentKit as its
// PrivateDataEraser whenever a retaining port is registered.
func (r *Runtime) Privacy() *privacy.Eraser { return r.eraser }

// ProviderStats exposes the provider counters for host metrics.
func (r *Runtime) ProviderStats() (provider.Stats, bool) {
	if r.client == nil {
		return provider.Stats{}, false
	}
	return r.client.Stats(), true
}

// Worker returns the embedding backfill worker, or nil when embedding is off.
// Hosts run it as one background loop per process.
func (r *Runtime) Worker() *embed.Worker {
	if r.index == nil {
		return nil
	}
	return &embed.Worker{Index: r.index}
}

// Prepare registers the embedding models and builds their vector indexes.
// EnsureIndexes uses CREATE INDEX CONCURRENTLY, so this belongs in the host's
// migrate or maintenance step, not in a request path.
func (r *Runtime) Prepare(ctx context.Context) error {
	if r.index == nil {
		return nil
	}
	if err := r.index.EnsureModels(ctx); err != nil {
		return err
	}
	return r.index.EnsureIndexes(ctx)
}

// Handler is the operator surface: the review queue, proposals and the issue
// list. Mount it behind the host's admin authentication.
func (r *Runtime) Handler() http.Handler { return r.mount() }

func embedderOrNil(c *provider.OpenAI) provider.Embedder {
	if c == nil {
		return nil
	}
	return c
}

func chatterOrNil(c *provider.OpenAI) provider.Chatter {
	if c == nil {
		return nil
	}
	return c
}
