// Package authkit wires User Intelligence's CRM surface (customer inbox and
// feedback, click-funnel journey tracking, and multi-select polls) to AuthKit
// identity, directory lookups, and account-purge erasure.
//
// It lives in its own Go module (github.com/open-rails/user-intelligence/adapters/authkit)
// so the core github.com/open-rails/user-intelligence module remains completely
// independent of AuthKit.
package authkit

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/authkit"
	"github.com/open-rails/authkit/iam"
	"github.com/open-rails/authkit/verify"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	"github.com/open-rails/user-intelligence/embedded"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/journey"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
	"github.com/open-rails/user-intelligence/notify"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	pollspg "github.com/open-rails/user-intelligence/polls/postgres"
)

// DefaultSchema is the default PostgreSQL schema holding User Intelligence's
// notifications, feedback, journey, and polls tables.
const DefaultSchema = "crm"

// UserDirectory resolves AuthKit accounts by ID, including soft-deleted
// accounts. *authkit.UsersClient satisfies this interface (obtained from
// (*authkit.Client).Users() or (*authkit.TenantClient).Users()).
type UserDirectory interface {
	GetMany(ctx context.Context, ids []string) (map[string]iam.User, error)
}

var _ UserDirectory = (*authkit.UsersClient)(nil)

// Migrate applies User Intelligence's CRM migration chains (notifications,
// feedback, journey, behavior, polls) to schema. An empty schema defaults to
// DefaultSchema.
func Migrate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	if pool == nil {
		return errors.New("user-intelligence/authkit: a PostgreSQL pool is required")
	}
	schema = resolveSchema(schema)
	if err := notifypg.Migrate(ctx, pool, schema); err != nil {
		return err
	}
	if err := feedbackpg.Migrate(ctx, pool, schema); err != nil {
		return err
	}
	if err := journeypg.Migrate(ctx, pool, schema); err != nil {
		return err
	}
	if err := behaviorpg.Migrate(ctx, pool, schema); err != nil {
		return err
	}
	return pollspg.Migrate(ctx, pool, schema)
}

// Validate checks, reading only, that all CRM migration chains ran unchanged
// in schema. An empty schema defaults to DefaultSchema.
func Validate(ctx context.Context, pool *pgxpool.Pool, schema string) error {
	if pool == nil {
		return errors.New("user-intelligence/authkit: a PostgreSQL pool is required")
	}
	schema = resolveSchema(schema)
	if err := notifypg.Validate(ctx, pool, schema); err != nil {
		return err
	}
	if err := feedbackpg.Validate(ctx, pool, schema); err != nil {
		return err
	}
	if err := journeypg.Validate(ctx, pool, schema); err != nil {
		return err
	}
	if err := behaviorpg.Validate(ctx, pool, schema); err != nil {
		return err
	}
	return pollspg.Validate(ctx, pool, schema)
}

// Config configures an AuthKit-backed User Intelligence CRM surface.
type Config struct {
	// Pool reaches the PostgreSQL database migrated with Migrate. Required.
	Pool *pgxpool.Pool
	// ReadPool optionally supplies a read-only PostgreSQL replica pool for pure
	// read-only queries across behavior, journey, polls, and inbox stores.
	// Nil falls back to Engine.ReadPool() (when Engine is set) or Pool.
	ReadPool *pgxpool.Pool
	// Schema is the PostgreSQL schema name. Empty defaults to DefaultSchema ("crm").
	Schema string
	// Scope is the User Intelligence tenant namespace shared by inbox,
	// feedback, journey, and polls (typically the AuthKit account tenant ID).
	// Required.
	Scope string
	// AppID is this deployment's application identifier (typically the site's
	// AuthKit issuer). Inbox reads show tenant-wide notices and this app's
	// notices; polls created and served via CRM are isolated to this AppID
	// within Scope.
	AppID string
	// PollAnonymousCookieSecret optionally configures the HMAC-SHA256 signing
	// secret (at least 16 bytes) used by PollsHandler to issue and verify
	// HttpOnly anonymous voter cookies (or_poll_vid). When set, raw
	// client-supplied anonymous_id values are ignored for voting, and
	// cookieless votes fall back to a secret-keyed HMAC of the trusted client
	// IP derived via ClientIPFromRequest (respecting TrustedProxies and
	// DirectPeerIP).
	PollAnonymousCookieSecret []byte
	// Users resolves AuthKit accounts for inbox delivery filtering. Pass
	// tenantClient.Users() or client.Users(). Required.
	Users UserDirectory
	// Producers declares the notification producers admitted by the inbox.
	Producers []inbox.Producer
	// QuietUpdates keeps a notice read when a publication updates its content.
	QuietUpdates bool
	// Outbox optionally queues email/SMS sends for producer Rules and erases
	// user outbox records atomically during EraseUser.
	Outbox *outbox.Outbox
	// Erasers registers additional UserEraser stores invoked atomically inside
	// EraseUser alongside the journey and polls stores.
	Erasers []inbox.UserEraser
	// Contacts supplies recipient addresses for outbox delivery.
	Contacts message.Contacts
	// RecipientContacts supplies recipient profiles (verified phone + locale)
	// for outbox delivery. Set at most one of Contacts or RecipientContacts.
	RecipientContacts inbox.RecipientContacts
	// DefaultLocale is the host's default BCP-47 language tag (empty -> "en").
	DefaultLocale string
	// BrandLocale maps notice brand keys to default BCP-47 language tags.
	BrandLocale map[string]string
	// Renderer optionally localizes or formats notices for outbox delivery.
	Renderer inbox.Renderer
	// BrandFrom maps notice brand keys to email From addresses.
	BrandFrom map[string]message.Address
	// Greeting optionally formats an email greeting line for a recipient name.
	Greeting func(name, locale string) string
	// Unsubscribe signs one-click marketing unsubscribe links.
	Unsubscribe *inbox.Unsubscribe
	// TrustedProxies lists ingress proxy IPs or CIDRs whose edge country
	// headers (CF-IPCountry, X-Country-Code) are trusted on JourneyHandler.
	// Ignored when DirectPeerIP is true.
	TrustedProxies []string
	// DirectPeerIP disables trusting proxy country headers regardless of
	// TrustedProxies.
	DirectPeerIP bool
	// Engine optionally supplies an embedded User Intelligence engine whose
	// EventSchema, EventRegistry, ActivityWriter, and ReadingStateExtractor are
	// wired into BehaviorHandler when not overridden explicitly below.
	Engine *embedded.Engine
	// EventSchema optionally supplies a default declarative *behavior.Schema
	// enforced on BehaviorHandler (rejecting ServerOnly events with 403).
	EventSchema *behavior.Schema
	// EventRegistry optionally supplies a per-scope *behavior.SchemaRegistry
	// enforced on BehaviorHandler. Auto-created backed by Postgres when nil.
	EventRegistry *behavior.SchemaRegistry
	// ActivityWriter optionally routes 100% of events on BehaviorHandler
	// directly to ClickHouse (eliminating Postgres behavior_events writes).
	ActivityWriter activity.Writer
	// ReadingState optionally extracts signed-in reading_state deltas from
	// events with ExtractReadingState == true on BehaviorHandler.
	ReadingState *activity.ReadingStateExtractor
	// Logger records server failures; nil defaults to slog.Default().
	Logger *slog.Logger
}

// CRM is an AuthKit-backed User Intelligence runtime combining customer
// inbox/feedback, click-funnel journey tracking, and multi-select polls in one
// PostgreSQL schema and tenant scope.
type CRM struct {
	in               *inbox.Inbox
	behavior         *behaviorpg.Store
	journey          *journeypg.Store
	polls            *pollspg.Store
	eventSchema      *behavior.Schema
	eventRegistry    *behavior.SchemaRegistry
	activityWriter   activity.Writer
	readingState     *activity.ReadingStateExtractor
	scope            string
	appID            string
	pollCookieSecret []byte
	trustedProxies   []netip.Prefix
	log              *slog.Logger
}

// New builds an AuthKit-backed User Intelligence CRM runtime. It neither
// migrates nor opens database connections.
func New(cfg Config) (*CRM, error) {
	if cfg.Pool == nil {
		return nil, errors.New("user-intelligence/authkit: a PostgreSQL pool is required")
	}
	if isNilUserDirectory(cfg.Users) {
		return nil, errors.New("user-intelligence/authkit: an AuthKit user directory is required")
	}
	scope, err := journey.ValidateScope(cfg.Scope)
	if err != nil {
		return nil, fmt.Errorf("user-intelligence/authkit: scope: %w", err)
	}
	appID, err := polls.ValidateAppID(cfg.AppID)
	if err != nil {
		return nil, fmt.Errorf("user-intelligence/authkit: app_id: %w", err)
	}
	if len(cfg.PollAnonymousCookieSecret) > 0 && len(cfg.PollAnonymousCookieSecret) < polls.MinAnonymousCookieSecretBytes {
		return nil, fmt.Errorf("user-intelligence/authkit: PollAnonymousCookieSecret must be at least %d bytes", polls.MinAnonymousCookieSecretBytes)
	}
	pollCookieSecret := slices.Clone(cfg.PollAnonymousCookieSecret)
	schema := resolveSchema(cfg.Schema)
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	var trustedProxies []netip.Prefix
	if !cfg.DirectPeerIP {
		trustedProxies, err = ParseTrustedProxies(cfg.TrustedProxies)
		if err != nil {
			return nil, err
		}
	}

	readPool := cfg.ReadPool
	if readPool == nil && cfg.Engine != nil {
		readPool = cfg.Engine.ReadPool()
	}
	if readPool == nil {
		readPool = cfg.Pool
	}

	behaviorStore, err := behaviorpg.New(cfg.Pool, behaviorpg.Config{
		Schema:   schema,
		ReadPool: readPool,
		Logger:   log,
	})
	if err != nil {
		return nil, fmt.Errorf("user-intelligence/authkit: behavior store: %w", err)
	}
	journeyStore, err := journeypg.New(cfg.Pool, journeypg.Config{
		Schema:   schema,
		ReadPool: readPool,
		Logger:   log,
	})
	if err != nil {
		return nil, fmt.Errorf("user-intelligence/authkit: journey store: %w", err)
	}
	pollsStore, err := pollspg.New(cfg.Pool, pollspg.Config{
		Schema:   schema,
		ReadPool: readPool,
	})
	if err != nil {
		return nil, fmt.Errorf("user-intelligence/authkit: polls store: %w", err)
	}

	erasers := make([]inbox.UserEraser, 0, 3+len(cfg.Erasers))
	erasers = append(erasers, behaviorStore, journeyStore, pollsStore)
	for _, e := range cfg.Erasers {
		if e != nil {
			erasers = append(erasers, e)
		}
	}

	in, err := inbox.New(inbox.Config{
		Pool:              cfg.Pool,
		ReadPool:          readPool,
		Schema:            schema,
		AppID:             cfg.AppID,
		Directory:         Directory(cfg.Users),
		QuietUpdates:      cfg.QuietUpdates,
		Producers:         cfg.Producers,
		Outbox:            cfg.Outbox,
		Erasers:           erasers,
		Contacts:          cfg.Contacts,
		RecipientContacts: cfg.RecipientContacts,
		DefaultLocale:     cfg.DefaultLocale,
		BrandLocale:       cfg.BrandLocale,
		Renderer:          cfg.Renderer,
		BrandFrom:         cfg.BrandFrom,
		Greeting:          cfg.Greeting,
		Unsubscribe:       cfg.Unsubscribe,
		Logger:            log,
	})
	if err != nil {
		return nil, fmt.Errorf("user-intelligence/authkit: %w", err)
	}
	if _, err := in.Store(scope); err != nil {
		return nil, fmt.Errorf("user-intelligence/authkit: %w", err)
	}

	eventSchema := cfg.EventSchema
	eventRegistry := cfg.EventRegistry
	activityWriter := cfg.ActivityWriter
	readingState := cfg.ReadingState
	if cfg.Engine != nil {
		if eventSchema == nil {
			eventSchema = cfg.Engine.EventSchema()
		}
		if eventRegistry == nil {
			eventRegistry = cfg.Engine.EventRegistry()
		}
		if activityWriter == nil {
			activityWriter = cfg.Engine.ActivityWriter()
		}
		if readingState == nil {
			readingState = cfg.Engine.ReadingState()
		}
	}
	if eventRegistry == nil {
		eventRegistry = behavior.NewSchemaRegistry(behaviorStore, eventSchema)
	}

	return &CRM{
		in:               in,
		behavior:         behaviorStore,
		journey:          journeyStore,
		polls:            pollsStore,
		eventSchema:      eventSchema,
		eventRegistry:    eventRegistry,
		activityWriter:   activityWriter,
		readingState:     readingState,
		scope:            scope,
		appID:            appID,
		pollCookieSecret: pollCookieSecret,
		trustedProxies:   trustedProxies,
		log:              log,
	}, nil
}

// Scope returns the tenant scope shared by inbox, feedback, journey, and polls.
func (c *CRM) Scope() string { return c.scope }

// AppID returns the per-site application identifier isolating app-scoped
// notices and polls within Scope (empty when unset).
func (c *CRM) AppID() string { return c.appID }

// Inbox returns the underlying User Intelligence inbox runtime.
func (c *CRM) Inbox() *inbox.Inbox { return c.in }

// Publisher returns the in-process notification publisher for a declared
// producer in this runtime's scope.
func (c *CRM) Publisher(name string) (hnotify.Publisher, error) {
	return c.in.Publisher(c.scope, name)
}

// Behavior returns the PostgreSQL store for unified behavioral and funnel events.
func (c *CRM) Behavior() *behaviorpg.Store { return c.behavior }

// Journey returns the PostgreSQL store for named funnels and drop-off analytics.
func (c *CRM) Journey() *journeypg.Store { return c.journey }

// Polls returns the PostgreSQL store for single- and multi-select user polls.
func (c *CRM) Polls() *pollspg.Store { return c.polls }

// EraseUser atomically erases a user's inbox, feedback text, journey events and
// visitor links, poll votes, and any configured outbox or extra erasers in a
// single transaction, fencing later publications. It is idempotent.
func (c *CRM) EraseUser(ctx context.Context, userID string) error {
	return c.in.EraseUser(ctx, c.scope, userID)
}

// Handler serves the signed-in user's inbox routes (/me/notifications...,
// /me/feedback) and public unsubscribe (/unsubscribe/{token}), mounted with its
// prefix stripped behind the host's AuthKit verification and rate limits.
// Only the user's own sign-in reads /me/*: an API key, personal access token,
// or delegated token is 401.
func (c *CRM) Handler() http.Handler {
	return c.in.Handler(InboxIdentify(c.scope))
}

// BehaviorHandler serves browser event routes (POST /events, POST /identify),
// mounted with its prefix stripped behind optional AuthKit verification and
// per-IP rate limits. Country headers are only honored when RemoteAddr matches
// Config.TrustedProxies (and DirectPeerIP is false). Raw IPs and raw User-Agent
// strings are never persisted.
func (c *CRM) BehaviorHandler() http.Handler {
	opts := []behavior.HandlerOption{behavior.WithLogger(c.log)}
	if c.eventRegistry != nil {
		opts = append(opts, behavior.WithEventSchemaRegistry(c.eventRegistry))
	} else if c.eventSchema != nil {
		opts = append(opts, behavior.WithEventSchema(c.eventSchema))
	}
	if c.activityWriter != nil || c.readingState != nil {
		if c.eventRegistry != nil {
			opts = append(opts, activity.WithActivityAndReadingStateRegistry(c.activityWriter, c.readingState, c.eventRegistry))
		} else {
			opts = append(opts, activity.WithActivityAndReadingStateSchema(c.activityWriter, c.readingState, c.eventSchema))
		}
	}
	return behavior.Handler(c.behavior, BehaviorIdentify(c.scope, c.trustedProxies), opts...)
}

// PollsHandler serves customer poll routes (GET /questions, GET /questions/{id},
// POST /questions/{id}/vote), mounted with its prefix stripped behind optional
// AuthKit verification and per-IP rate limits. Polls are automatically isolated
// to Config.AppID (when set). When Config.PollAnonymousCookieSecret is set,
// anonymous guest voting is automatically hardened with HMAC-signed HttpOnly
// cookies and a trusted-proxy IP fallback guard.
func (c *CRM) PollsHandler(opts ...polls.HandlerOption) http.Handler {
	baseOpts := make([]polls.HandlerOption, 0, 3+len(opts))
	baseOpts = append(baseOpts, polls.WithLogger(c.log))
	if len(c.pollCookieSecret) > 0 {
		proxies := slices.Clone(c.trustedProxies)
		baseOpts = append(baseOpts,
			polls.WithAnonymousCookieSecret(c.pollCookieSecret),
			polls.WithVoteClientIP(func(r *http.Request) string {
				return ClientIPFromRequest(r, proxies)
			}),
		)
	}
	baseOpts = append(baseOpts, opts...)
	return polls.Handler(c.polls, PollsIdentifyForApp(c.scope, c.appID), baseOpts...)
}

// PollsAdminHandler serves operator poll management routes (GET /questions,
// POST /questions, GET /questions/{id}, POST /questions/{id}/publish,
// POST /questions/{id}/close, DELETE /questions/{id}) pinned to this CRM's
// Scope and AppID. Callers supply identify to enforce operator authentication
// and authorization (returning polls.ErrUnauthenticated or polls.ErrForbidden).
func (c *CRM) PollsAdminHandler(identify polls.Identify, opts ...polls.HandlerOption) http.Handler {
	if identify == nil {
		panic("user-intelligence/authkit: PollsAdminHandler needs an Identify function")
	}
	wrapped := func(r *http.Request) (polls.Viewer, error) {
		v, err := identify(r)
		if err != nil {
			return polls.Viewer{}, err
		}
		v.Scope = c.scope
		if c.appID != "" {
			v.AppID = c.appID
		}
		return v, nil
	}
	baseOpts := make([]polls.HandlerOption, 0, 1+len(opts))
	baseOpts = append(baseOpts, polls.WithLogger(c.log))
	baseOpts = append(baseOpts, opts...)
	return polls.AdminHandler(c.polls, wrapped, baseOpts...)
}

// Directory reports AuthKit accounts to notify: a live account is active, a
// soft-deleted account (restorable until purged) receives only withdrawals, and
// a purged or unknown account is absent. It reads on AuthKit's own connection,
// not the publisher's transaction.
func Directory(users UserDirectory) notify.Directory {
	return func(ctx context.Context, _ pgx.Tx, recipients []notify.Recipient) (map[notify.Recipient]notify.RecipientState, error) {
		if isNilUserDirectory(users) {
			return nil, errors.New("user-intelligence/authkit: an AuthKit user directory is required")
		}
		if len(recipients) == 0 {
			return map[notify.Recipient]notify.RecipientState{}, nil
		}
		ids := make([]string, 0, len(recipients))
		for _, r := range recipients {
			ids = append(ids, r.ID)
		}
		accounts, err := users.GetMany(ctx, ids)
		if err != nil {
			return nil, err
		}
		out := make(map[notify.Recipient]notify.RecipientState, len(recipients))
		for _, r := range recipients {
			u, ok := accounts[r.ID]
			switch {
			case !ok:
			case u.DeletedAt != nil:
				out[r] = notify.RecipientDeleted
			default:
				out[r] = notify.RecipientActive
			}
		}
		return out, nil
	}
}

// InboxIdentify returns an inbox.Identify backed by AuthKit's verified request
// claims. Only the user's own sign-in (claims.IsUser()) is admitted; missing
// claims, API keys, personal access tokens, and delegated tokens return
// inbox.ErrUnauthenticated.
func InboxIdentify(scope string) inbox.Identify {
	return func(r *http.Request) (inbox.Viewer, error) {
		claims, ok := verify.ClaimsFromContext(r.Context())
		if !ok || !claims.IsUser() {
			return inbox.Viewer{}, inbox.ErrUnauthenticated
		}
		return inbox.Viewer{Scope: scope, UserID: claims.UserID}, nil
	}
}

// BehaviorIdentify returns a behavior.Identify backed by optional AuthKit user
// claims, trusted-proxy edge country derivation, and coarse device-class
// classification. Non-user credentials never attribute events to a user.
func BehaviorIdentify(scope string, trustedProxies []netip.Prefix) behavior.Identify {
	proxies := slices.Clone(trustedProxies)
	return func(r *http.Request) (behavior.Viewer, error) {
		v := behavior.Viewer{
			Scope:       scope,
			Country:     CountryFromRequest(r, proxies),
			DeviceClass: string(DeviceClassFromUA(r.UserAgent())),
		}
		if claims, ok := verify.ClaimsFromContext(r.Context()); ok && claims.IsUser() {
			v.UserID = claims.UserID
		}
		return v, nil
	}
}

// PollsIdentify returns a polls.Identify backed by optional AuthKit user
// claims. Non-user credentials never attribute votes to a user.
func PollsIdentify(scope string) polls.Identify {
	return PollsIdentifyForApp(scope, "")
}

// PollsIdentifyForApp returns a polls.Identify backed by optional AuthKit user
// claims and pinned to one per-site AppID within scope. Non-user credentials
// never attribute votes to a user.
func PollsIdentifyForApp(scope, appID string) polls.Identify {
	return func(r *http.Request) (polls.Viewer, error) {
		v := polls.Viewer{Scope: scope, AppID: appID}
		if claims, ok := verify.ClaimsFromContext(r.Context()); ok && claims.IsUser() {
			v.UserID = claims.UserID
		}
		return v, nil
	}
}

// PurgeConfig configures standalone AuthKit account-purge erasure without
// constructing a full CRM runtime (for example, when wiring AuthKit's
// Deps.OnPurge before the AuthKit client exists).
type PurgeConfig struct {
	// Pool reaches the migrated CRM schema. Required.
	Pool *pgxpool.Pool
	// Schema is the PostgreSQL schema name. Empty defaults to DefaultSchema ("crm").
	Schema string
	// Scope is the User Intelligence tenant namespace. Required by EraseUser.
	// In OnPurge, an empty Scope falls back to d.TenantID.String().
	Scope string
	// Outbox optionally erases user outbox records in the same transaction.
	Outbox *outbox.Outbox
	// Erasers registers additional UserEraser stores invoked alongside journey
	// and polls in the same transaction.
	Erasers []inbox.UserEraser
	// Logger records store errors; nil defaults to slog.Default().
	Logger *slog.Logger
}

// EraseUser atomically erases a user's inbox, feedback text, journey events and
// visitor links, poll votes, and any configured outbox or extra erasers in a
// single transaction, fencing later publications. It is idempotent.
func EraseUser(ctx context.Context, cfg PurgeConfig, userID string) error {
	if cfg.Pool == nil {
		return errors.New("user-intelligence/authkit: a PostgreSQL pool is required")
	}
	scope, err := journey.ValidateScope(cfg.Scope)
	if err != nil {
		return fmt.Errorf("user-intelligence/authkit: scope: %w", err)
	}
	schema := resolveSchema(cfg.Schema)
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	behaviorStore, err := behaviorpg.New(cfg.Pool, behaviorpg.Config{
		Schema: schema,
		Logger: log,
	})
	if err != nil {
		return fmt.Errorf("user-intelligence/authkit: behavior store: %w", err)
	}
	journeyStore, err := journeypg.New(cfg.Pool, journeypg.Config{
		Schema: schema,
		Logger: log,
	})
	if err != nil {
		return fmt.Errorf("user-intelligence/authkit: journey store: %w", err)
	}
	pollsStore, err := pollspg.New(cfg.Pool, pollspg.Config{
		Schema: schema,
	})
	if err != nil {
		return fmt.Errorf("user-intelligence/authkit: polls store: %w", err)
	}

	erasers := make([]inbox.UserEraser, 0, 3+len(cfg.Erasers))
	erasers = append(erasers, behaviorStore, journeyStore, pollsStore)
	for _, e := range cfg.Erasers {
		if e != nil {
			erasers = append(erasers, e)
		}
	}

	in, err := inbox.New(inbox.Config{
		Pool:    cfg.Pool,
		Schema:  schema,
		Outbox:  cfg.Outbox,
		Erasers: erasers,
		Logger:  log,
	})
	if err != nil {
		return fmt.Errorf("user-intelligence/authkit: %w", err)
	}
	return in.EraseUser(ctx, scope, userID)
}

// OnPurge returns an AuthKit Deps.OnPurge hook that atomically erases a purged
// account's CRM data (inbox, feedback text, journey events/links, poll votes,
// and any configured outbox or extra erasers) and fences later publications.
// When cfg.Scope is empty, the hook uses d.TenantID.String(). It is idempotent.
func OnPurge(cfg PurgeConfig) func(context.Context, iam.UserDeletion) error {
	return func(ctx context.Context, d iam.UserDeletion) error {
		runCfg := cfg
		if strings.TrimSpace(runCfg.Scope) == "" {
			if d.TenantID.IsZero() {
				return errors.New("user-intelligence/authkit: purge scope is required")
			}
			runCfg.Scope = d.TenantID.String()
		}
		return EraseUser(ctx, runCfg, d.UserID)
	}
}

// ParseTrustedProxies parses CIDR prefixes and bare IPv4/IPv6 addresses for
// CountryFromRequest. Blank entries are skipped; malformed entries return an
// error.
func ParseTrustedProxies(entries []string) ([]netip.Prefix, error) {
	out := make([]netip.Prefix, 0, len(entries))
	for _, raw := range entries {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		if prefix, err := netip.ParsePrefix(entry); err == nil {
			addr := prefix.Addr()
			if addr.Is4In6() {
				bits := prefix.Bits() - 96
				if bits >= 0 {
					prefix = netip.PrefixFrom(addr.Unmap(), bits)
				}
			}
			out = append(out, prefix.Masked())
			continue
		}
		if addr, err := netip.ParseAddr(entry); err == nil {
			addr = addr.Unmap()
			out = append(out, netip.PrefixFrom(addr, addr.BitLen()))
			continue
		}
		return nil, fmt.Errorf("user-intelligence/authkit: invalid trusted proxy %q (expected IP or CIDR)", raw)
	}
	return out, nil
}

// CountryFromRequest extracts a normalized ISO-3166-1 alpha-2 country code from
// edge proxy headers when r.RemoteAddr matches trustedProxies.
//
// CF-IPCountry is checked first; when present, unknown ("XX"), Tor ("T1"), or
// invalid values return "" without falling back to X-Country-Code. When
// CF-IPCountry is absent, X-Country-Code is checked for non-Cloudflare proxies.
// Untrusted peers or empty trustedProxies always return "".
func CountryFromRequest(r *http.Request, trustedProxies []netip.Prefix) string {
	if r == nil || !isTrustedPeer(r.RemoteAddr, trustedProxies) {
		return ""
	}
	if cf := strings.TrimSpace(r.Header.Get("CF-IPCountry")); cf != "" {
		return normalizeCountryHeader(cf)
	}
	if xcc := strings.TrimSpace(r.Header.Get("X-Country-Code")); xcc != "" {
		return normalizeCountryHeader(xcc)
	}
	return ""
}

// ClientIPFromRequest extracts a normalized client IP address from r.
// Proxy forwarding headers (CF-Connecting-IP, X-Forwarded-For, X-Real-IP) are
// honored only when r.RemoteAddr matches trustedProxies; otherwise the direct
// peer IP from r.RemoteAddr is returned. X-Forwarded-For is traversed
// right-to-left skipping trusted proxy hops so clients cannot spoof their IP
// by prepending headers.
func ClientIPFromRequest(r *http.Request, trustedProxies []netip.Prefix) string {
	if r == nil {
		return ""
	}
	peerAddr, peerOK := parsePeerAddr(r.RemoteAddr)
	if peerOK && isTrustedAddr(peerAddr, trustedProxies) {
		if cf := parseHeaderAddr(r.Header.Get("CF-Connecting-IP")); cf.IsValid() {
			return cf.String()
		}
		if xff := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); xff != "" {
			parts := strings.Split(xff, ",")
			var fallback netip.Addr
			for i := len(parts) - 1; i >= 0; i-- {
				addr := parseHeaderAddr(parts[i])
				if !addr.IsValid() {
					continue
				}
				fallback = addr
				if !isTrustedAddr(addr, trustedProxies) {
					return addr.String()
				}
			}
			if fallback.IsValid() {
				return fallback.String()
			}
		}
		if xri := parseHeaderAddr(r.Header.Get("X-Real-IP")); xri.IsValid() {
			return xri.String()
		}
	}
	if peerOK {
		return peerAddr.String()
	}
	return ""
}

// DeviceClassFromUA classifies a User-Agent header into a coarse device class.
// Raw User-Agent strings are never persisted.
func DeviceClassFromUA(ua string) journey.DeviceClass {
	lower := strings.ToLower(strings.TrimSpace(ua))
	if lower == "" {
		return journey.DeviceUnknown
	}
	for _, needle := range []string{"mobile", "android", "iphone", "ipad", "ipod", "windows phone"} {
		if strings.Contains(lower, needle) {
			return journey.DeviceMobile
		}
	}
	return journey.DeviceDesktop
}

func resolveSchema(schema string) string {
	if strings.TrimSpace(schema) == "" {
		return DefaultSchema
	}
	return schema
}

func isNilUserDirectory(u UserDirectory) bool {
	if u == nil {
		return true
	}
	if c, ok := u.(*authkit.UsersClient); ok && c == nil {
		return true
	}
	return false
}

func parsePeerAddr(remoteAddr string) (netip.Addr, bool) {
	host := strings.TrimSpace(remoteAddr)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return netip.Addr{}, false
	}
	return addr.Unmap(), true
}

func parseHeaderAddr(raw string) netip.Addr {
	addr, ok := parsePeerAddr(raw)
	if !ok {
		return netip.Addr{}
	}
	return addr
}

func isTrustedAddr(addr netip.Addr, trustedProxies []netip.Prefix) bool {
	if len(trustedProxies) == 0 || !addr.IsValid() {
		return false
	}
	addr = addr.Unmap()
	for _, prefix := range trustedProxies {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func isTrustedPeer(remoteAddr string, trustedProxies []netip.Prefix) bool {
	addr, ok := parsePeerAddr(remoteAddr)
	if !ok {
		return false
	}
	return isTrustedAddr(addr, trustedProxies)
}

func normalizeCountryHeader(raw string) string {
	if raw == "" || strings.EqualFold(raw, "XX") || strings.EqualFold(raw, "T1") {
		return ""
	}
	norm, err := journey.NormalizeCountry(raw)
	if err != nil {
		return ""
	}
	return norm
}
