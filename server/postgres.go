package server

import (
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
	"github.com/open-rails/user-intelligence/webhook"
)

// PostgresConfig configures a standalone Server backed automatically by all
// PostgreSQL User Intelligence stores in one call.
type PostgresConfig struct {
	Pool                 *pgxpool.Pool
	ReadPool             *pgxpool.Pool // optional read-only replica pool; nil falls back to Pool
	Schema               string        // default "crm"
	Keys                 []APIKey
	QueryTokenIssuers    []querytoken.IssuerConfig
	QueryTokenKeys       []querytoken.SigningKey
	AppID                string
	Intelligence         recommend.Engine
	DiscoveryCache       recommend.CacheConfig
	Outbox               *outbox.Outbox
	Inbox                *inbox.Inbox
	EventSchema          *behavior.Schema
	EventRegistry        *behavior.SchemaRegistry
	ActivityWriter       activity.Writer
	ActivityEraser       activity.Eraser
	ActivityEvents       activity.EventQueryStore
	ActivityForget       activity.ForgetStore
	ReadingStateSink     activity.ReadingStateSink
	ReadingState         *activity.ReadingStateExtractor
	WebhookDispatcher    *webhook.Dispatcher
	ReadingStateWebhooks []ReadingStateWebhookConfig
	OpenRailsWebhooks    []OpenRailsWebhookConfig
	AuthKitWebhooks      []AuthKitWebhookConfig
	WebhookMaxSkew       time.Duration
	Logger               *slog.Logger
	MaxBodyBytes         int64
	Now                  func() time.Time
}

// NewPostgres builds a standalone Server automatically wired to PostgreSQL
// stores for profiles, behavior, feedback, journey, polls, inbox, and outbox
// via the shared embedded.Engine runtime.
func NewPostgres(cfg PostgresConfig) (*Server, error) {
	if cfg.Pool == nil {
		return nil, errors.New("server: PostgreSQL pool is required")
	}
	return New(Config{
		Pool:                 cfg.Pool,
		ReadPool:             cfg.ReadPool,
		Schema:               cfg.Schema,
		AppID:                cfg.AppID,
		Keys:                 cfg.Keys,
		QueryTokenIssuers:    cfg.QueryTokenIssuers,
		QueryTokenKeys:       cfg.QueryTokenKeys,
		Intelligence:         cfg.Intelligence,
		DiscoveryCache:       cfg.DiscoveryCache,
		Outbox:               cfg.Outbox,
		Inbox:                cfg.Inbox,
		EventSchema:          cfg.EventSchema,
		EventRegistry:        cfg.EventRegistry,
		ActivityWriter:       cfg.ActivityWriter,
		ActivityEraser:       cfg.ActivityEraser,
		ActivityEvents:       cfg.ActivityEvents,
		ActivityForget:       cfg.ActivityForget,
		ReadingStateSink:     cfg.ReadingStateSink,
		ReadingState:         cfg.ReadingState,
		WebhookDispatcher:    cfg.WebhookDispatcher,
		ReadingStateWebhooks: cfg.ReadingStateWebhooks,
		OpenRailsWebhooks:    cfg.OpenRailsWebhooks,
		AuthKitWebhooks:      cfg.AuthKitWebhooks,
		WebhookMaxSkew:       cfg.WebhookMaxSkew,
		Logger:               cfg.Logger,
		MaxBodyBytes:         cfg.MaxBodyBytes,
		Now:                  cfg.Now,
	})
}
