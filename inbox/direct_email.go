package inbox

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
)

// DirectEmailConfig configures a minimal direct-email Inbox + Outbox bundle.
// Every live notification published through DirectEmail.Publisher is routed to
// email via a catch-all "*" rule while keeping sequence fencing, livemode
// filtering, withdrawal cancellation, contact resolution, localization,
// delivery hold/release, and transactional rate capping.
type DirectEmailConfig struct {
	// Pool reaches the schema prepared by Migrate.
	Pool *pgxpool.Pool
	// ReadPool optionally routes pure read-only queries to a read replica.
	ReadPool *pgxpool.Pool
	Schema   string
	// Scope optionally binds the outbox worker to one tenant scope (unless
	// ProcessAllScopes is true) and serves as the default scope for Publisher("").
	Scope            string
	ProcessAllScopes bool
	// System names the producer's notification origin system; empty defaults to "direct".
	System string
	// Email is the direct email transport (required).
	Email message.Sender
	// Contacts or RecipientContacts resolves recipient addresses (set one).
	Contacts          message.Contacts
	RecipientContacts RecipientContacts
	// ContactIssuer optionally sets message.Scope.Issuer passed to Contacts.
	ContactIssuer string
	// From optionally sets the default From address when BrandFrom has no match.
	From          *message.Address
	BrandFrom     map[string]message.Address
	DefaultLocale string
	BrandLocale   map[string]string
	Greeting      func(name, locale string) string
	Renderer      Renderer
	Directory     notify.Directory
	QuietUpdates  bool
	// DeliveryMode and DeliveryModeOf control live vs held (dry-run) delivery.
	DeliveryMode   outbox.DeliveryMode
	DeliveryModeOf func(ctx context.Context, scope string) (outbox.DeliveryMode, error)
	// TransactionalRateCap optionally caps transactional sends per customer.
	TransactionalRateCap *outbox.FrequencyCap
	// MaxQueueAge optionally aborts queued sends past MaxQueueAge from due_at.
	MaxQueueAge             time.Duration
	MaxAttempts             int
	Poll                    time.Duration
	Retain                  time.Duration
	// RetainForever, when true, disables age-based pruning of final outbox
	// records while keeping GDPR erasure intact.
	RetainForever           bool
	TrackingBaseURL         string
	TrackingSecret          string
	TrackingPreviousSecrets []string
	ReplyToSecret           string
	ReplyToPreviousSecrets  []string
	ReplyToDomain           string
	ReplyToLocalPartPrefix  string
	ReplyToName             string
	MessageIDDomain         string
	Logger                  *slog.Logger
	Now                     func() time.Time
}

// DirectEmail wraps an Inbox and Outbox wired with a catch-all transactional
// email rule ("*") for hosts that want direct email delivery without declaring
// custom producers or inbox routes.
type DirectEmail struct {
	cfg          DirectEmailConfig
	system       string
	defaultScope string
	outbox       *outbox.Outbox
	inbox        *Inbox
}

// NewDirectEmail validates cfg and wires an Outbox and Inbox with a catch-all
// email rule. It neither migrates nor opens database connections.
func NewDirectEmail(cfg DirectEmailConfig) (*DirectEmail, error) {
	if cfg.Pool == nil {
		return nil, errors.New("inbox: a PostgreSQL pool is required")
	}
	if cfg.Email == nil {
		return nil, errors.New("inbox: direct email requires an Email sender")
	}
	system := strings.TrimSpace(cfg.System)
	if system == "" {
		system = "direct"
	}
	out, err := outbox.New(outbox.Config{
		Pool:                    cfg.Pool,
		ReadPool:                cfg.ReadPool,
		Schema:                  cfg.Schema,
		Scope:                   cfg.Scope,
		ProcessAllScopes:        cfg.ProcessAllScopes,
		Email:                   cfg.Email,
		DefaultLocale:           cfg.DefaultLocale,
		BrandLocale:             cfg.BrandLocale,
		DeliveryMode:            cfg.DeliveryMode,
		DeliveryModeOf:          cfg.DeliveryModeOf,
		TransactionalRateCap:    cfg.TransactionalRateCap,
		MaxQueueAge:             cfg.MaxQueueAge,
		MaxAttempts:             cfg.MaxAttempts,
		Poll:                    cfg.Poll,
		Retain:                  cfg.Retain,
		RetainForever:           cfg.RetainForever,
		TrackingBaseURL:         cfg.TrackingBaseURL,
		TrackingSecret:          cfg.TrackingSecret,
		TrackingPreviousSecrets: cfg.TrackingPreviousSecrets,
		ReplyToSecret:           cfg.ReplyToSecret,
		ReplyToPreviousSecrets:  cfg.ReplyToPreviousSecrets,
		ReplyToDomain:           cfg.ReplyToDomain,
		ReplyToLocalPartPrefix:  cfg.ReplyToLocalPartPrefix,
		ReplyToName:             cfg.ReplyToName,
		MessageIDDomain:         cfg.MessageIDDomain,
		Logger:                  cfg.Logger,
		Now:                     cfg.Now,
	})
	if err != nil {
		return nil, err
	}

	d := &DirectEmail{
		cfg:          cfg,
		system:       system,
		defaultScope: strings.TrimSpace(cfg.Scope),
		outbox:       out,
	}
	originScope := d.defaultScope
	if originScope == "" {
		originScope = "default"
	}
	in, err := d.buildInbox(originScope)
	if err != nil {
		return nil, err
	}
	d.inbox = in
	return d, nil
}

func (d *DirectEmail) buildInbox(scope string) (*Inbox, error) {
	return New(Config{
		Pool:              d.cfg.Pool,
		ReadPool:          d.cfg.ReadPool,
		Schema:            d.cfg.Schema,
		Directory:         d.cfg.Directory,
		QuietUpdates:      d.cfg.QuietUpdates,
		Outbox:            d.outbox,
		Contacts:          d.cfg.Contacts,
		RecipientContacts: d.cfg.RecipientContacts,
		DefaultLocale:     d.cfg.DefaultLocale,
		BrandLocale:       d.cfg.BrandLocale,
		BrandFrom:         d.cfg.BrandFrom,
		Greeting:          d.cfg.Greeting,
		Renderer:          d.cfg.Renderer,
		Logger:            d.cfg.Logger,
		Producers: []Producer{{
			Name:       d.system,
			Origin:     notify.OriginScope{System: d.system, Scope: scope},
			Visibility: notify.VisibilityTenant,
			Rules:      map[string]Rule{"*": {Email: true}},
			Contacts:   message.Scope{Tenant: scope, Issuer: d.cfg.ContactIssuer},
			From:       d.cfg.From,
		}},
	})
}

// Publisher returns an in-process notify.Publisher for scope that fences
// sequences, cancels queued/held emails on withdrawal, skips livemode=false
// notices, and enqueues live emails through Outbox.
func (d *DirectEmail) Publisher(scope string) (hnotify.Publisher, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		scope = d.defaultScope
	}
	if scope == "" {
		return nil, errors.New("inbox: a scope is required")
	}
	if scope == d.defaultScope && d.defaultScope != "" {
		return d.inbox.Publisher(scope, d.system)
	}
	in, err := d.buildInbox(scope)
	if err != nil {
		return nil, err
	}
	return in.Publisher(scope, d.system)
}

// Outbox returns the underlying Outbox for operator listing, release, discard,
// and worker execution.
func (d *DirectEmail) Outbox() *outbox.Outbox { return d.outbox }

// Inbox returns the underlying Inbox.
func (d *DirectEmail) Inbox() *Inbox { return d.inbox }

// Run runs the underlying Outbox delivery and retention loop until ctx ends.
func (d *DirectEmail) Run(ctx context.Context) error { return d.outbox.Run(ctx) }

// Process claims and delivers one batch of due outbox emails.
func (d *DirectEmail) Process(ctx context.Context) (int, error) { return d.outbox.Process(ctx) }

// Migrate prepares the notifications and outbox tables in the configured schema.
func (d *DirectEmail) Migrate(ctx context.Context) error {
	if err := postgres.Migrate(ctx, d.cfg.Pool, d.cfg.Schema); err != nil {
		return err
	}
	return outbox.Migrate(ctx, d.cfg.Pool, d.cfg.Schema)
}

// Validate checks with reads only that the notifications and outbox migrations
// ran unchanged in the configured schema.
func (d *DirectEmail) Validate(ctx context.Context) error {
	if err := postgres.Validate(ctx, d.cfg.Pool, d.cfg.Schema); err != nil {
		return err
	}
	return outbox.Validate(ctx, d.cfg.Pool, d.cfg.Schema)
}
