// Package server implements the standalone User Intelligence HTTP server,
// providing scope-bound API key authentication, role authorization, atomic
// cross-subsystem GDPR erasure, and REST endpoints for profiles, behavior,
// feedback, journey, polls, inbox, and outbox analytics.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
	"github.com/open-rails/user-intelligence/webhook"
)

// DefaultMaxBodyBytes is the default HTTP request body bound (1 MiB).
const DefaultMaxBodyBytes int64 = 1 << 20

// ProfileStore is the persistence interface for /v1/profiles routes.
// *profiles/postgres.Store implements ProfileStore directly.
type ProfileStore interface {
	Get(ctx context.Context, scope, userID string) (profiles.Profile, error)
	UpsertTraits(ctx context.Context, scope, userID string, traits map[string]any) (profiles.Profile, error)
	UpdateBilling(ctx context.Context, scope, userID string, b profiles.Billing) (profiles.Profile, error)
	SetConsent(ctx context.Context, scope, userID string, c profiles.Consent) (profiles.Profile, error)
}

// ProfileTimezoneStore is an optional interface implemented by ProfileStore
// backends (including *profiles/postgres.Store) that support setting IANA timezones.
type ProfileTimezoneStore interface {
	SetTimezone(ctx context.Context, scope, userID, tz string) (profiles.Profile, error)
}

// ProfileUpserter is an optional interface implemented by ProfileStore backends
// (including *profiles/postgres.Store) that atomically upsert traits, billing,
// consent, and timezone in a single database round trip.
type ProfileUpserter interface {
	Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error)
}

type userVisitorLinkSetter interface {
	SetUserVisitorLinkLister(fn func(ctx context.Context, scope, userID string) ([]activity.Link, error))
}

// BehaviorStore is the persistence interface for /v1/events, /v1/identify,
// and /v1/profiles/{user_id}/summary routes.
// *behavior/postgres.Store implements BehaviorStore directly.
type BehaviorStore interface {
	Record(ctx context.Context, in behavior.EventInput) (behavior.Event, error)
	RecordBatch(ctx context.Context, inputs []behavior.EventInput) ([]behavior.Event, error)
	Identify(ctx context.Context, scope, userID, visitorToken string) (int64, error)
	ListByUser(ctx context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error)
	ListEventsPage(ctx context.Context, scope string, opts behavior.ListEventsOptions) (behavior.EventPage, error)
	RecentSubjects(ctx context.Context, scope, userID, system string, kinds []behavior.Kind, limit int) ([]behavior.RecentSubject, error)
}

// SearchAnalyticsStore is the optional search analytics interface satisfied by
// *behavior/postgres.Store.
type SearchAnalyticsStore interface {
	SearchNoResults(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) ([]behavior.NoResultQuery, error)
	SearchAnalytics(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error)
}

// EventUsageStore is the optional event-usage analytics interface satisfied by
// *behavior/postgres.Store.
type EventUsageStore interface {
	EventUsage(ctx context.Context, scope string, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error)
}

// FeedbackStore is the multi-scope persistence interface for /v1/feedback routes.
type FeedbackStore interface {
	Record(ctx context.Context, scope string, in feedback.Input) (feedback.Answer, error)
	List(ctx context.Context, scope string, opts feedback.ListOptions) (feedback.Page, error)
}

// JourneyFunnelStore is the optional persistence interface for POST /v1/funnels/evaluate.
// *journey/postgres.Store implements JourneyFunnelStore directly.
type JourneyFunnelStore interface {
	EvaluateFunnel(ctx context.Context, p journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error)
}

// UserEraser is an optional non-transactional erasure interface honored by
// DELETE /v1/profiles/{user_id} when running without a PostgreSQL pool (e.g. unit tests).
type UserEraser interface {
	EraseUser(ctx context.Context, scope, userID string) error
}

// VisitorHashEraser is an optional extension of UserEraser for non-pool stores
// that return erased 32-byte visitor hashes so ActivityEraser erases both
// account and anonymous ClickHouse subjects.
type VisitorHashEraser interface {
	EraseUserReturningHashes(ctx context.Context, scope, userID string) ([][]byte, error)
}

// Config configures the standalone User Intelligence HTTP server.
type Config struct {
	// Pool enables readiness pings, automatic PostgreSQL store wiring (when
	// individual stores are left nil), and atomic cross-subsystem GDPR erasure
	// in a single PostgreSQL transaction.
	Pool *pgxpool.Pool
	// ReadPool optionally supplies a read-only PostgreSQL replica pool for pure
	// read-only queries across automatically initialized stores. Nil falls back
	// to Pool.
	ReadPool *pgxpool.Pool
	// Schema is the PostgreSQL schema containing User Intelligence tables;
	// defaults to "crm".
	Schema string
	// Keys lists the scope-bound API keys authorized to call the server.
	Keys []APIKey
	// QueryTokenIssuers optionally lists scope-bound asymmetric JWS/JWKS issuers
	// (ML-DSA-65 / EdDSA / ES256 / RS256, typ "discovery+jwt") permitted on
	// /v1/search, /v1/recommend, and /v1/rankings only.
	QueryTokenIssuers []querytoken.IssuerConfig
	// QueryTokenKeys optionally lists scope-bound HMAC-SHA256 signing keys for
	// legacy frontend query tokens (uiqt_...) permitted on /v1/search,
	// /v1/recommend, and /v1/rankings only.
	QueryTokenKeys []querytoken.SigningKey

	// Optional explicit store wiring (for custom implementations or unit tests).
	Profiles      ProfileStore
	Behavior      BehaviorStore
	Catalog        catalog.Store
	Intelligence   recommend.Engine
	DiscoveryCache recommend.CacheConfig
	Feedback      FeedbackStore
	JourneyFunnel JourneyFunnelStore
	Polls         polls.Store
	PollsAdmin    polls.AdminStore
	Inbox          *inbox.Inbox
	Outbox         *outbox.Outbox
	Deliverability DeliverabilityStore
	Outreach       OutreachDispatcher
	ProfileMerger  ProfileMerger

	// Optional declarative event schema & ClickHouse activity log + reading_state ETL hooks.
	EventSchema          *behavior.Schema
	EventRegistry        *behavior.SchemaRegistry
	ActivityWriter       activity.Writer
	ActivityEraser       activity.Eraser
	ActivityEvents       activity.EventQueryStore
	ActivityForget       activity.ForgetStore
	ReadingStateStore    activity.ReadingStateStore
	ReadingStateSink     activity.ReadingStateSink
	ReadingState         *activity.ReadingStateExtractor
	WebhookDispatcher    *webhook.Dispatcher
	ReadingStateWebhooks []ReadingStateWebhookConfig

	// Optional Standard Webhooks receivers. Each signing secret binds
	// cryptographically to a fixed tenant scope; payload scope fields are
	// never trusted.
	OpenRailsWebhooks []OpenRailsWebhookConfig
	AuthKitWebhooks   []AuthKitWebhookConfig
	// WebhookMaxSkew bounds Standard Webhooks timestamp replay tolerance;
	// <= 0 defaults to 5m.
	WebhookMaxSkew time.Duration

	// Logger records internal handler errors; nil uses slog.Default().
	Logger *slog.Logger
	// MaxBodyBytes bounds JSON request bodies; <= 0 defaults to 1 MiB.
	MaxBodyBytes int64
	// Now overrides the server clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Server serves the standalone User Intelligence HTTP API.
type Server struct {
	pool          *pgxpool.Pool
	readPool      *pgxpool.Pool
	schema        string
	keys          []compiledKey
	queryVerifier *querytoken.Verifier
	profiles      ProfileStore
	behavior     BehaviorStore
	catalog        catalog.Store
	intelligence   recommend.Engine
	discoveryCache *recommend.CachedEngine
	feedback     FeedbackStore
	journeyFun   JourneyFunnelStore
	polls        polls.Store
	pollsAdmin   polls.AdminStore
	inbox             *inbox.Inbox
	outbox            *outbox.Outbox
	deliverability    DeliverabilityStore
	outreach          OutreachDispatcher
	merger            ProfileMerger
	eventSchema       *behavior.Schema
	eventRegistry     *behavior.SchemaRegistry
	activityWriter    activity.Writer
	activityEraser    activity.Eraser
	activityEvents    activity.EventQueryStore
	activityForget    activity.ForgetStore
	readingStateStore activity.ReadingStateStore
	readingState      *activity.ReadingStateExtractor
	rsWebhooks        *readingStateWebhookEmitter
	pgEraser          *pgAtomicEraser
	pgMerger          *pgAtomicMerger
	openrailsWebhooks []compiledWebhookScope
	authkitWebhooks   []compiledWebhookScope
	webhookMaxSkew    time.Duration
	log               *slog.Logger
	maxBodyBytes int64
	now          func() time.Time
	mux          *http.ServeMux
}

// New constructs a standalone User Intelligence HTTP Server. When cfg.Pool is
// non-nil, any omitted subsystem stores are automatically initialized against
// cfg.Pool and cfg.Schema (default "crm").
func New(cfg Config) (*Server, error) {
	compiled, err := compileAPIKeys(cfg.Keys)
	if err != nil {
		return nil, err
	}
	var queryVerifier *querytoken.Verifier
	if len(cfg.QueryTokenIssuers) > 0 || len(cfg.QueryTokenKeys) > 0 {
		queryVerifier, err = querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
			Issuers:  cfg.QueryTokenIssuers,
			HMACKeys: cfg.QueryTokenKeys,
		})
		if err != nil {
			return nil, err
		}
	}
	orWebhooks, err := compileOpenRailsWebhooks(cfg.OpenRailsWebhooks)
	if err != nil {
		return nil, err
	}
	akWebhooks, err := compileAuthKitWebhooks(cfg.AuthKitWebhooks)
	if err != nil {
		return nil, err
	}
	schema := strings.TrimSpace(cfg.Schema)
	if schema == "" {
		schema = "crm"
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = DefaultMaxBodyBytes
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	if queryVerifier != nil {
		queryVerifier.WithNow(now)
	}
	rsEmitter, err := newReadingStateWebhookEmitter(cfg.ReadingStateWebhooks, cfg.WebhookDispatcher, log, now)
	if err != nil {
		return nil, err
	}

	readPool := cfg.ReadPool
	if readPool == nil {
		readPool = cfg.Pool
	}
	s := &Server{
		pool:              cfg.Pool,
		readPool:          readPool,
		schema:            schema,
		keys:              compiled,
		queryVerifier:     queryVerifier,
		profiles:          cfg.Profiles,
		behavior:          cfg.Behavior,
		catalog:           cfg.Catalog,
		intelligence:      cfg.Intelligence,
		feedback:          cfg.Feedback,
		journeyFun:        cfg.JourneyFunnel,
		polls:             cfg.Polls,
		pollsAdmin:        cfg.PollsAdmin,
		inbox:             cfg.Inbox,
		outbox:            cfg.Outbox,
		deliverability:    cfg.Deliverability,
		outreach:          cfg.Outreach,
		merger:            cfg.ProfileMerger,
		eventSchema:       cfg.EventSchema,
		eventRegistry:     cfg.EventRegistry,
		activityWriter:    cfg.ActivityWriter,
		activityEraser:    cfg.ActivityEraser,
		activityEvents:    cfg.ActivityEvents,
		activityForget:    cfg.ActivityForget,
		readingStateStore: cfg.ReadingStateStore,
		readingState:      cfg.ReadingState,
		rsWebhooks:        rsEmitter,
		openrailsWebhooks: orWebhooks,
		authkitWebhooks:   akWebhooks,
		webhookMaxSkew:    cfg.WebhookMaxSkew,
		log:               log,
		maxBodyBytes:      maxBody,
		now:               now,
	}

	if s.activityEvents == nil {
		if eq, ok := s.activityEraser.(activity.EventQueryStore); ok {
			s.activityEvents = eq
		}
	}
	if s.intelligence != nil && s.behavior != nil {
		if setter, ok := s.intelligence.(userVisitorLinkSetter); ok {
			if byUser, ok := s.behavior.(activity.UserVisitorLinkLister); ok && byUser != nil {
				setter.SetUserVisitorLinkLister(byUser.ListVisitorLinksByUser)
			}
		}
	}
	if s.activityForget == nil {
		if fs, ok := s.activityEraser.(activity.ForgetStore); ok {
			s.activityForget = fs
		} else if fs, ok := s.activityEvents.(activity.ForgetStore); ok {
			s.activityForget = fs
		}
	}
	if s.eventSchema == nil {
		s.eventSchema = behavior.DefaultSchema()
	}
	if s.pool != nil {
		if err := s.initPostgresStores(); err != nil {
			return nil, err
		}
	}
	if s.readingStateStore == nil {
		if rsStore, ok := s.behavior.(activity.ReadingStateStore); ok {
			s.readingStateStore = rsStore
		}
	}
	if s.readingState == nil && (s.readingStateStore != nil || cfg.ReadingStateSink != nil || s.rsWebhooks != nil) {
		fanout := &readingStateFanoutSink{
			local:   s.readingStateStore,
			host:    cfg.ReadingStateSink,
			emitter: s.rsWebhooks,
		}
		s.readingState = activity.NewReadingStateExtractor(fanout, activity.WithReadingStateLogger(log))
	}
	if s.eventRegistry == nil {
		var schemaStore behavior.SchemaStore
		if ss, ok := s.behavior.(behavior.SchemaStore); ok {
			schemaStore = ss
		}
		s.eventRegistry = behavior.NewSchemaRegistry(schemaStore, s.eventSchema)
	}
	if s.pollsAdmin == nil {
		if admin, ok := s.polls.(polls.AdminStore); ok {
			s.pollsAdmin = admin
		}
	}
	if s.intelligence == nil && s.catalog != nil {
		var br recommend.BehaviorReader
		if r, ok := s.behavior.(recommend.BehaviorReader); ok {
			br = r
		}
		s.intelligence = recommend.NewBaseline(s.catalog, br, recommend.WithNow(s.now), recommend.WithEventSchema(s.eventSchema))
	}
	if s.intelligence != nil && !cfg.DiscoveryCache.Disabled {
		if existing, ok := s.intelligence.(*recommend.CachedEngine); ok {
			s.discoveryCache = existing
		} else {
			cacheCfg := cfg.DiscoveryCache
			if cacheCfg.Now == nil {
				cacheCfg.Now = s.now
			}
			s.discoveryCache = recommend.NewCached(s.intelligence, cacheCfg)
			s.intelligence = s.discoveryCache
		}
	}

	s.buildMux()
	return s, nil
}

// ServeHTTP dispatches HTTP requests to the standalone User Intelligence API.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// Start launches any configured background activity writer and reading_state
// extractor loops. Idempotent.
func (s *Server) Start() {
	if s.activityWriter != nil {
		s.activityWriter.Start()
	}
	if s.readingState != nil {
		s.readingState.Start()
	}
}

// Close stops and drains any configured reading_state extractor and activity
// writer within ctx.
func (s *Server) Close(ctx context.Context) error {
	var errs []error
	if s.readingState != nil {
		if err := s.readingState.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if s.activityWriter != nil {
		if err := s.activityWriter.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if s.rsWebhooks != nil {
		if err := s.rsWebhooks.wait(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ReadingState returns the server's configured ReadingStateExtractor, if any.
func (s *Server) ReadingState() *activity.ReadingStateExtractor {
	return s.readingState
}

// ReadingStateStore returns the server's configured ReadingStateStore, if any.
func (s *Server) ReadingStateStore() activity.ReadingStateStore {
	return s.readingStateStore
}

func (s *Server) buildMux() {
	mux := http.NewServeMux()

	// Unauthenticated health probes.
	mux.HandleFunc("GET /livez", s.handleLivez)
	mux.HandleFunc("GET /readyz", s.handleReadyz)

	// Signed Standard Webhooks receivers (authenticated via per-scope HMAC-SHA256 secrets).
	mux.HandleFunc("POST /v1/webhooks/openrails", s.handleOpenRailsWebhook)
	mux.HandleFunc("POST /v1/webhooks/authkit", s.handleAuthKitWebhook)

	// Profiles + atomic cross-subsystem GDPR erasure + behavioral summary.
	mux.Handle("PUT /v1/profiles/{user_id}", s.guard(s.handleUpsertProfile, RoleService, RoleAdmin))
	mux.Handle("GET /v1/profiles/{user_id}", s.guard(s.handleGetProfile, RoleService, RoleAdmin))
	mux.Handle("DELETE /v1/profiles/{user_id}", s.guard(s.handleDeleteProfile, RoleService, RoleAdmin))
	mux.Handle("GET /v1/profiles/{user_id}/summary", s.guard(s.handleProfileSummary, RoleService, RoleAdmin))

	// Unified event stream, declarative event schema, anonymous identity stitching, and search analytics.
	mux.Handle("POST /v1/events", s.guard(s.handleRecordEvents, RoleService, RoleIngest))
	mux.Handle("GET /v1/events", s.guard(s.handleListEvents, RoleService, RoleAdmin))
	mux.Handle("GET /v1/events/schema", s.guard(s.handleGetEventSchema, RoleService, RoleAdmin))
	mux.Handle("POST /v1/events/schema", s.guard(s.handleRegisterEventSchema, RoleAdmin))
	mux.Handle("PUT /v1/events/schema", s.guard(s.handlePutEventSchema, RoleAdmin))
	mux.Handle("POST /v1/identify", s.guard(s.handleIdentify, RoleService, RoleIngest))
	mux.Handle("GET /v1/analytics/search/no-results", s.guard(s.handleSearchNoResults, RoleService, RoleAdmin))
	mux.Handle("GET /v1/analytics/search/summary", s.guard(s.handleSearchAnalytics, RoleService, RoleAdmin))
	mux.Handle("GET /v1/analytics/events/summary", s.guard(s.handleEventUsage, RoleService, RoleAdmin))

	// Catalog metadata sync and server-to-server intelligence reads (rankings,
	// recommend, search). Restricted to RoleService and RoleAdmin so host app
	// servers cache ranked IDs, enforce paywalls/geo/NSFW filters, and hydrate
	// media URLs in a single browser round-trip.
	mux.Handle("POST /v1/catalog/items", s.guard(s.handleUpsertCatalogItems, RoleService, RoleAdmin))
	mux.Handle("DELETE /v1/catalog/items", s.guard(s.handleDeleteCatalogItems, RoleService, RoleAdmin))
	mux.Handle("POST /v1/catalog/items/delete", s.guard(s.handleDeleteCatalogItems, RoleService, RoleAdmin))
	mux.Handle("DELETE /v1/catalog/items/{system}/{type}/{id}", s.guard(s.handleDeleteCatalogItem, RoleService, RoleAdmin))
	mux.Handle("POST /v1/catalog/items/unpublish", s.guard(s.handleUnpublishCatalogItems, RoleService, RoleAdmin))
	mux.Handle("POST /v1/catalog/items/{system}/{type}/{id}/unpublish", s.guard(s.handleUnpublishCatalogItem, RoleService, RoleAdmin))
	mux.Handle("POST /v1/rankings", s.guardDiscovery(querytoken.EndpointRankings, s.handleRankings))
	mux.Handle("POST /v1/recommend", s.guardDiscovery(querytoken.EndpointRecommend, s.handleRecommend))
	mux.Handle("POST /v1/search", s.guardDiscovery(querytoken.EndpointSearch, s.handleSearch))
	mux.Handle("POST /v1/similar", s.guardDiscovery(querytoken.EndpointSimilar, s.handleSimilar))

	// Feedback.
	mux.Handle("POST /v1/feedback", s.guard(s.handleRecordFeedback, RoleService))
	mux.Handle("GET /v1/feedback", s.guard(s.handleListFeedback, RoleService, RoleAdmin))

	// Operator funnel evaluation (over unified behavior_events).
	mux.Handle("POST /v1/funnels/evaluate", s.guard(s.handleEvaluateFunnel, RoleService, RoleAdmin))

	// Flattened polls routes (customer + operator management).
	mux.Handle("GET /v1/polls", s.guard(s.handleListPolls, RoleService, RoleIngest, RoleAdmin))
	mux.Handle("POST /v1/polls", s.guard(s.handleCreatePoll, RoleAdmin, RoleService))
	mux.Handle("GET /v1/polls/{id}", s.guard(s.handleGetPoll, RoleService, RoleIngest, RoleAdmin))
	mux.Handle("POST /v1/polls/{id}/vote", s.guard(s.handleVotePoll, RoleService, RoleIngest))
	mux.Handle("POST /v1/polls/{id}/close", s.guard(s.handleClosePoll, RoleAdmin, RoleService))

	// Inbox (customer routes, RoleService with required X-UI-User-Id).
	if s.inbox != nil {
		ih := http.StripPrefix("/v1/inbox", s.inbox.Handler(inboxIdentify))
		mux.Handle("/v1/inbox/", s.guard(func(w http.ResponseWriter, r *http.Request, key compiledKey) {
			rawUID := strings.TrimSpace(r.Header.Get(HeaderUserID))
			if rawUID == "" {
				replyError(w, http.StatusBadRequest, CodeInvalidRequest, HeaderUserID+" header is required")
				return
			}
			uid, err := profiles.ValidateUserID(rawUID)
			if err != nil {
				replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
				return
			}
			ih.ServeHTTP(w, r.WithContext(withAuthContext(r.Context(), authContext{scope: key.scope, userID: uid})))
		}, RoleService))
	} else {
		mux.Handle("/v1/inbox/", s.guard(s.handleNotConfigured("inbox"), RoleService))
	}

	// Outreach operator analytics, delivery history, and held-queue lifecycle.
	if s.outbox != nil {
		oh := http.StripPrefix("/v1/outreach", s.outbox.AnalyticsHandler(outboxIdentify, outbox.WithAnalyticsLogger(s.log)))
		outreachAnalytics := s.guard(func(w http.ResponseWriter, r *http.Request, key compiledKey) {
			oh.ServeHTTP(w, r.WithContext(withAuthContext(r.Context(), authContext{scope: key.scope})))
		}, RoleAdmin, RoleService)
		mux.Handle("GET /v1/outreach/summary", outreachAnalytics)
		mux.Handle("GET /v1/outreach/deliveries", outreachAnalytics)
		mux.Handle("POST /v1/outreach/deliveries/release", outreachAnalytics)
		mux.Handle("POST /v1/outreach/deliveries/discard", outreachAnalytics)
	} else {
		notConf := s.guard(s.handleNotConfigured("outreach"), RoleAdmin, RoleService)
		mux.Handle("GET /v1/outreach/summary", notConf)
		mux.Handle("GET /v1/outreach/deliveries", notConf)
		mux.Handle("POST /v1/outreach/deliveries/release", notConf)
		mux.Handle("POST /v1/outreach/deliveries/discard", notConf)
	}

	// Deliverability events and suppression ledger.
	s.registerDeliverabilityRoutes(mux)

	// Outreach dispatch, zero-PII AI outreach context, profile merge, segments & reading_state sync-back.
	s.registerOutreachRoutes(mux)
	s.registerSegmentRoutes(mux)
	s.registerReadingStateRoutes(mux)

	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		replyError(w, http.StatusNotFound, CodeNotFound, "no such route")
	})

	s.mux = mux
}

type authCtxKey struct{}

type authContext struct {
	scope  string
	userID string
}

func withAuthContext(ctx context.Context, ac authContext) context.Context {
	return context.WithValue(ctx, authCtxKey{}, ac)
}

func authFromContext(ctx context.Context) (authContext, bool) {
	ac, ok := ctx.Value(authCtxKey{}).(authContext)
	return ac, ok
}

func inboxIdentify(r *http.Request) (inbox.Viewer, error) {
	ac, ok := authFromContext(r.Context())
	if !ok || ac.scope == "" {
		return inbox.Viewer{}, inbox.ErrUnauthenticated
	}
	return inbox.Viewer{Scope: ac.scope, UserID: ac.userID}, nil
}

func outboxIdentify(r *http.Request) (outbox.Operator, error) {
	ac, ok := authFromContext(r.Context())
	if !ok || ac.scope == "" {
		return outbox.Operator{}, outbox.ErrUnauthenticated
	}
	return outbox.Operator{Scope: ac.scope}, nil
}

type authedHandler func(w http.ResponseWriter, r *http.Request, key compiledKey)

func (s *Server) guard(next authedHandler, allowedRoles ...Role) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, ok := s.authenticate(r)
		if !ok {
			replyError(w, http.StatusUnauthorized, CodeUnauthenticated, "invalid or missing API key")
			return
		}
		// Always echo the authenticated key's bound scope on authenticated responses.
		w.Header().Set(HeaderBoundScope, key.scope)

		// Scope-binding guard: reject mismatched X-UI-Expected-Scope before any handler runs.
		if expected := strings.TrimSpace(r.Header.Get(HeaderExpectedScope)); expected != "" && expected != key.scope {
			replyError(w, http.StatusForbidden, CodeScopeMismatch, "API key is bound to a different scope")
			return
		}

		roleAllowed := false
		for _, allowed := range allowedRoles {
			if key.role == allowed {
				roleAllowed = true
				break
			}
		}
		if !roleAllowed {
			replyError(w, http.StatusForbidden, CodeForbidden, "API key role is not permitted for this route")
			return
		}

		next(w, r, key)
	})
}

type discoveryAuth struct {
	scope  string
	claims *querytoken.Claims
}

type discoveryHandler func(w http.ResponseWriter, r *http.Request, auth discoveryAuth)

// guardDiscovery protects POST /v1/rankings, POST /v1/recommend, and
// POST /v1/search ONLY. Signed frontend query tokens (asymmetric JWS
// "discovery+jwt" or legacy HMAC "uiqt_...") are verified with scope-bound
// keys/issuers and endpoint allowlists; all other bearer credentials fall back
// to RoleService / RoleAdmin API keys (so AuthKit access tokens are rejected
// with 401).
func (s *Server) guardDiscovery(endpoint string, next discoveryHandler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok, hasTok := bearerToken(r)
		if hasTok && querytoken.IsQueryToken(tok) {
			if s.queryVerifier == nil {
				replyError(w, http.StatusUnauthorized, CodeUnauthenticated, "query tokens are not configured")
				return
			}
			claims, err := s.queryVerifier.VerifyContext(r.Context(), tok)
			if err != nil {
				msg := "invalid query token"
				if errors.Is(err, querytoken.ErrExpired) {
					msg = "query token expired"
				}
				replyError(w, http.StatusUnauthorized, CodeUnauthenticated, msg)
				return
			}
			w.Header().Set(HeaderBoundScope, claims.Scope)
			if expected := strings.TrimSpace(r.Header.Get(HeaderExpectedScope)); expected != "" && expected != claims.Scope {
				replyError(w, http.StatusForbidden, CodeScopeMismatch, "query token is bound to a different scope")
				return
			}
			if !claims.AllowsEndpoint(endpoint) {
				replyError(w, http.StatusForbidden, CodeForbidden, "query token does not permit this endpoint")
				return
			}
			next(w, r, discoveryAuth{scope: claims.Scope, claims: &claims})
			return
		}

		key, ok := s.authenticate(r)
		if !ok {
			replyError(w, http.StatusUnauthorized, CodeUnauthenticated, "invalid or missing API key")
			return
		}
		w.Header().Set(HeaderBoundScope, key.scope)
		if expected := strings.TrimSpace(r.Header.Get(HeaderExpectedScope)); expected != "" && expected != key.scope {
			replyError(w, http.StatusForbidden, CodeScopeMismatch, "API key is bound to a different scope")
			return
		}
		if key.role != RoleService && key.role != RoleAdmin {
			replyError(w, http.StatusForbidden, CodeForbidden, "API key role is not permitted for this route")
			return
		}
		next(w, r, discoveryAuth{scope: key.scope})
	})
}

func (s *Server) enforceDiscoveryIdentity(w http.ResponseWriter, r *http.Request, claims *querytoken.Claims, bodyUserID, bodyAnonID string) (string, string, bool) {
	if claims != nil {
		if raw := strings.TrimSpace(bodyUserID); raw != "" {
			if canon, err := behavior.ValidateUserID(raw); err == nil {
				raw = canon
			}
			if raw != claims.UserID {
				replyError(w, http.StatusForbidden, CodeForbidden, "user_id does not match query token")
				return "", "", false
			}
		}
		if raw := strings.TrimSpace(r.Header.Get(HeaderUserID)); raw != "" {
			if canon, err := behavior.ValidateUserID(raw); err == nil {
				raw = canon
			}
			if raw != claims.UserID {
				replyError(w, http.StatusForbidden, CodeForbidden, HeaderUserID+" does not match query token")
				return "", "", false
			}
		}
		if raw := strings.TrimSpace(bodyAnonID); raw != "" && raw != claims.AnonymousID {
			replyError(w, http.StatusForbidden, CodeForbidden, "anonymous_id does not match query token")
			return "", "", false
		}
		if raw := strings.TrimSpace(r.Header.Get(HeaderAnonymousID)); raw != "" && raw != claims.AnonymousID {
			replyError(w, http.StatusForbidden, CodeForbidden, HeaderAnonymousID+" does not match query token")
			return "", "", false
		}
		return claims.UserID, claims.AnonymousID, true
	}

	headerUserID, ok := s.parseOptionalHeaderUserID(w, r)
	if !ok {
		return "", "", false
	}
	userID := strings.TrimSpace(bodyUserID)
	anonID := strings.TrimSpace(bodyAnonID)
	if userID == "" && headerUserID != "" {
		userID = headerUserID
	}
	if userID == "" && anonID == "" {
		anonID = strings.TrimSpace(r.Header.Get(HeaderAnonymousID))
	}
	return userID, anonID, true
}

func composeDiscoveryFilter(w http.ResponseWriter, claims *querytoken.Claims, userFilter *catalog.Filter) (*catalog.Filter, bool) {
	if claims == nil || claims.ForcedFilters == nil {
		return userFilter, true
	}
	if userFilter != nil {
		if _, err := userFilter.Normalize(); err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
			return nil, false
		}
	}
	composed, err := catalog.ComposeForcedFilters(claims.ForcedFilters, userFilter)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return nil, false
	}
	return composed, true
}

func enforceTokenSystem(w http.ResponseWriter, claims *querytoken.Claims, bodySystem string) (string, bool) {
	if claims == nil || claims.System == "" {
		return bodySystem, true
	}
	if raw := strings.TrimSpace(bodySystem); raw != "" && raw != claims.System {
		replyError(w, http.StatusForbidden, CodeForbidden, "system does not match query token")
		return "", false
	}
	return claims.System, true
}

func (s *Server) handleNotConfigured(name string) authedHandler {
	return func(w http.ResponseWriter, _ *http.Request, _ compiledKey) {
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, name+" subsystem is not configured")
	}
}

func (s *Server) handleLivez(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.pool != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if err := s.pool.Ping(ctx); err != nil {
			s.log.ErrorContext(r.Context(), "server: readiness ping failed", "error", err)
			replyError(w, http.StatusServiceUnavailable, CodeNotReady, "database unavailable")
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// --- Profiles ---

type upsertProfileRequest struct {
	Traits   map[string]any    `json:"traits,omitempty"`
	Billing  *profiles.Billing `json:"billing,omitempty"`
	Consent  *profiles.Consent `json:"consent,omitempty"`
	Timezone *string           `json:"timezone,omitempty"`
}

func (s *Server) handleUpsertProfile(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.profiles == nil {
		s.handleNotConfigured("profiles")(w, r, key)
		return
	}
	userID, err := profiles.ValidateUserID(r.PathValue("user_id"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req upsertProfileRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}

	if upserter, ok := s.profiles.(ProfileUpserter); ok {
		p, err := upserter.Upsert(r.Context(), key.scope, userID, profiles.UpsertInput{
			Traits:   req.Traits,
			Billing:  req.Billing,
			Consent:  req.Consent,
			Timezone: req.Timezone,
		})
		if err != nil {
			s.failProfiles(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, p)
		return
	}

	var p profiles.Profile
	if req.Traits != nil || (req.Billing == nil && req.Consent == nil && req.Timezone == nil) {
		p, err = s.profiles.UpsertTraits(r.Context(), key.scope, userID, req.Traits)
		if err != nil {
			s.failProfiles(w, r, err)
			return
		}
	}
	if req.Billing != nil {
		p, err = s.profiles.UpdateBilling(r.Context(), key.scope, userID, *req.Billing)
		if err != nil {
			s.failProfiles(w, r, err)
			return
		}
	}
	if req.Consent != nil {
		p, err = s.profiles.SetConsent(r.Context(), key.scope, userID, *req.Consent)
		if err != nil {
			s.failProfiles(w, r, err)
			return
		}
	}
	if req.Timezone != nil {
		tzStore, ok := s.profiles.(ProfileTimezoneStore)
		if !ok {
			s.handleNotConfigured("profiles_timezone")(w, r, key)
			return
		}
		p, err = tzStore.SetTimezone(r.Context(), key.scope, userID, *req.Timezone)
		if err != nil {
			s.failProfiles(w, r, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleGetProfile(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.profiles == nil {
		s.handleNotConfigured("profiles")(w, r, key)
		return
	}
	userID, err := profiles.ValidateUserID(r.PathValue("user_id"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	p, err := s.profiles.Get(r.Context(), key.scope, userID)
	if err != nil {
		s.failProfiles(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

type eraseProfileRequest struct {
	Email         string `json:"email,omitempty"`
	Phone         string `json:"phone,omitempty"`
	DiscordUserID string `json:"discord_user_id,omitempty"`
}

func (s *Server) handleDeleteProfile(w http.ResponseWriter, r *http.Request, key compiledKey) {
	userID, err := profiles.ValidateUserID(r.PathValue("user_id"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}

	email := strings.TrimSpace(r.URL.Query().Get("email"))
	phone := strings.TrimSpace(r.URL.Query().Get("phone"))
	discordUserID := strings.TrimSpace(r.URL.Query().Get("discord_user_id"))

	if r.Body != nil && r.ContentLength != 0 {
		raw, ok := s.readBody(w, r)
		if !ok {
			return
		}
		if len(bytes.TrimSpace(raw)) > 0 {
			if !requireJSON(w, r) {
				return
			}
			var req eraseProfileRequest
			if !decodeStrictJSON(w, raw, &req) {
				return
			}
			if email == "" {
				email = strings.TrimSpace(req.Email)
			}
			if phone == "" {
				phone = strings.TrimSpace(req.Phone)
			}
			if discordUserID == "" {
				discordUserID = strings.TrimSpace(req.DiscordUserID)
			}
		}
	}

	if err := s.eraseUser(r.Context(), key.scope, userID, email, phone, discordUserID); err != nil {
		s.internal(w, r, "erase_user", err)
		return
	}

	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) eraseUser(ctx context.Context, scope, userID, email, phone, discordUserID string) error {
	s.dropReadingStateUser(scope, userID)
	if s.pgEraser != nil {
		return s.pgEraser.eraseUser(ctx, scope, userID, email, phone, discordUserID)
	}

	// Non-pool mode (e.g., unit tests with injected in-memory stores):
	// invoke EraseUser on every configured store implementing UserEraser.
	seen := map[any]struct{}{}
	var erasedHashes [][]byte
	eraseStore := func(candidate any) error {
		if candidate == nil {
			return nil
		}
		if _, dup := seen[candidate]; dup {
			return nil
		}
		seen[candidate] = struct{}{}
		if he, ok := candidate.(VisitorHashEraser); ok {
			hashes, err := he.EraseUserReturningHashes(ctx, scope, userID)
			if err != nil {
				return err
			}
			erasedHashes = append(erasedHashes, hashes...)
			return nil
		}
		if eraser, ok := candidate.(UserEraser); ok {
			return eraser.EraseUser(ctx, scope, userID)
		}
		return nil
	}
	for _, st := range []any{s.profiles, s.behavior, s.feedback, s.journeyFun, s.polls, s.pollsAdmin} {
		if err := eraseStore(st); err != nil {
			return err
		}
	}
	if s.activityEraser != nil {
		if err := s.activityEraser.Erase(ctx, scope, activitySubjects(scope, userID, erasedHashes), s.now().UTC()); err != nil {
			return err
		}
	}
	return nil
}

func activitySubjects(scope, userID string, visitorHashes [][]byte) []uuid.UUID {
	subjects := make([]uuid.UUID, 0, 1+len(visitorHashes))
	if acct := activity.SubjectUUID(scope, userID, nil); acct != uuid.Nil {
		subjects = append(subjects, acct)
	}
	for _, h := range visitorHashes {
		if anon := activity.SubjectUUID(scope, "", h); anon != uuid.Nil {
			subjects = append(subjects, anon)
		}
	}
	return subjects
}

func (s *Server) failProfiles(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, profiles.ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	case errors.Is(err, profiles.ErrErased):
		replyError(w, http.StatusForbidden, CodeForbidden, err.Error())
	case errors.Is(err, profiles.ErrInvalid):
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	default:
		s.internal(w, r, "profiles", err)
	}
}

// --- Behavior ---

type behaviorEventPayload struct {
	Event             behavior.Kind     `json:"event"`
	UserID            string            `json:"user_id,omitempty"`
	AnonymousID       string            `json:"anonymous_id,omitempty"`
	ItemID            string            `json:"item_id,omitempty"`
	Subject           *behavior.Subject `json:"subject,omitempty"`
	Surface           string            `json:"surface,omitempty"`
	Value             *float64          `json:"value,omitempty"`
	ValueCurrency     string            `json:"value_currency,omitempty"`
	IdempotencyKey    string            `json:"idempotency_key,omitempty"`
	RequestID         string            `json:"request_id,omitempty"`
	Position          *int              `json:"position,omitempty"`
	ResultCount       *int              `json:"result_count,omitempty"`
	SignedIn          bool              `json:"signed_in,omitempty"`
	Country           string            `json:"country,omitempty"`
	DeviceClass       string            `json:"device_class,omitempty"`
	Path              string            `json:"path,omitempty"`
	ProductKey        string            `json:"product_key,omitempty"`
	CheckoutSessionID string            `json:"checkout_session_id,omitempty"`
	UTMSource         string            `json:"utm_source,omitempty"`
	UTMMedium         string            `json:"utm_medium,omitempty"`
	UTMCampaign       string            `json:"utm_campaign,omitempty"`
	Referrer          string            `json:"referrer,omitempty"`
	Affiliate         string            `json:"affiliate,omitempty"`
	Properties        map[string]any    `json:"properties,omitempty"`
	OccurredAt        time.Time         `json:"occurred_at,omitempty"`
}

type behaviorBatchPayload struct {
	Events []behaviorEventPayload `json:"events"`
}

func (s *Server) handleRecordEvents(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.behavior == nil && s.activityWriter == nil {
		s.handleNotConfigured("behavior")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}

	headerUserID, ok := s.parseOptionalHeaderUserID(w, r)
	if !ok {
		return
	}
	headerAnonymousID := strings.TrimSpace(r.Header.Get(HeaderAnonymousID))

	// Distinguish batch {"events": [...]} from single event object.
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil || probe == nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON request body")
		return
	}

	sc, err := s.eventSchemaForScope(r.Context(), key.scope)
	if err != nil {
		s.internal(w, r, "event_schema", err)
		return
	}

	toInput := func(p behaviorEventPayload) (behavior.EventInput, behavior.Event, behavior.EventRule, string, error) {
		userID := strings.TrimSpace(p.UserID)
		signedIn := p.SignedIn
		skipLinkResolve := false
		if key.role == RoleIngest {
			if userID != "" && userID != headerUserID {
				return behavior.EventInput{}, behavior.Event{}, behavior.EventRule{}, CodeForbidden, errors.New("ingest key may not specify arbitrary user_id in body")
			}
			if strings.TrimSpace(p.CheckoutSessionID) != "" {
				return behavior.EventInput{}, behavior.Event{}, behavior.EventRule{}, CodeInvalidRequest, errors.New("checkout_session_id is server-only")
			}
			userID = headerUserID
			signedIn = userID != ""
			skipLinkResolve = !signedIn
		} else if userID == "" {
			userID = headerUserID
		}
		anonID := strings.TrimSpace(p.AnonymousID)
		if anonID == "" && userID == "" {
			anonID = headerAnonymousID
		}
		in := behavior.EventInput{
			Scope:                  key.scope,
			Event:                  p.Event,
			UserID:                 userID,
			AnonymousID:            anonID,
			ItemID:                 p.ItemID,
			Subject:                p.Subject,
			Surface:                p.Surface,
			Value:                  p.Value,
			ValueCurrency:          p.ValueCurrency,
			IdempotencyKey:         p.IdempotencyKey,
			RequestID:              p.RequestID,
			Position:               p.Position,
			ResultCount:            p.ResultCount,
			SignedIn:               signedIn,
			Country:                p.Country,
			DeviceClass:            p.DeviceClass,
			Path:                   p.Path,
			ProductKey:             p.ProductKey,
			CheckoutSessionID:      p.CheckoutSessionID,
			UTMSource:              p.UTMSource,
			UTMMedium:              p.UTMMedium,
			UTMCampaign:            p.UTMCampaign,
			Referrer:               p.Referrer,
			Affiliate:              p.Affiliate,
			Properties:             p.Properties,
			OccurredAt:             p.OccurredAt,
			SkipVisitorLinkResolve: skipLinkResolve,
		}
		val, err := behavior.Validate(in)
		if err != nil {
			return behavior.EventInput{}, behavior.Event{}, behavior.EventRule{}, CodeInvalidRequest, err
		}
		rule, err := sc.CheckIngest(val.Event, key.role == RoleIngest)
		if err != nil {
			if errors.Is(err, behavior.ErrForbidden) {
				return behavior.EventInput{}, behavior.Event{}, behavior.EventRule{}, CodeForbidden, err
			}
			return behavior.EventInput{}, behavior.Event{}, behavior.EventRule{}, CodeInvalidRequest, err
		}
		return in, val, rule, "", nil
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	var pendingAct []activity.Row
	var pendingRS []activity.SignedInRow
	routeActivity := func(val behavior.Event, rule behavior.EventRule) (behavior.Event, bool) {
		if s.activityWriter == nil && s.readingState == nil {
			return behavior.Event{}, false
		}
		if val.OccurredAt.IsZero() {
			val.OccurredAt = now
		}
		if s.activityWriter != nil {
			val.ID = newServerUUID()
			row, resolved, ok := activity.FromValidatedEventWithSchema(sc, val, val.OccurredAt)
			if !ok {
				return behavior.Event{}, false
			}
			pendingAct = append(pendingAct, row)
			if s.readingState != nil && resolved.ExtractReadingState && val.UserID != "" {
				if uid, uerr := uuid.Parse(val.UserID); uerr == nil && uid != uuid.Nil {
					pendingRS = append(pendingRS, activity.SignedInRow{Scope: val.Scope, UserID: uid, Row: row})
				}
			}
			return val, true
		}
		if s.readingState != nil && rule.ExtractReadingState && val.UserID != "" {
			if uid, uerr := uuid.Parse(val.UserID); uerr == nil && uid != uuid.Nil {
				if row, _, ok := activity.FromValidatedEventWithSchema(sc, val, val.OccurredAt); ok {
					pendingRS = append(pendingRS, activity.SignedInRow{Scope: val.Scope, UserID: uid, Row: row})
				}
			}
		}
		return behavior.Event{}, false
	}
	flushPendingActivity := func() {
		if len(pendingAct) > 0 && s.activityWriter != nil {
			s.activityWriter.Add(key.scope, pendingAct...)
			pendingAct = nil
		}
		if len(pendingRS) > 0 && s.readingState != nil {
			s.readingState.RecordSignedInBatch(pendingRS)
			pendingRS = nil
		}
	}

	if _, isBatch := probe["events"]; isBatch {
		var batchReq behaviorBatchPayload
		if !decodeStrictJSON(w, raw, &batchReq) {
			return
		}
		if len(batchReq.Events) == 0 {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "events must be non-empty")
			return
		}
		if len(batchReq.Events) > behavior.MaxBatchSize {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "events exceeds maximum batch size")
			return
		}
		type validItem struct {
			in   behavior.EventInput
			val  behavior.Event
			rule behavior.EventRule
		}
		validItems := make([]validItem, 0, len(batchReq.Events))
		rejected := []client.BatchRejection{}
		for i, item := range batchReq.Events {
			in, val, rule, code, err := toInput(item)
			if err != nil {
				rejected = append(rejected, client.BatchRejection{
					Index:   i,
					Code:    code,
					Message: err.Error(),
				})
				continue
			}
			validItems = append(validItems, validItem{in: in, val: val, rule: rule})
		}
		if len(validItems) == 0 {
			allForbidden := len(rejected) > 0
			for _, rej := range rejected {
				if rej.Code != CodeForbidden {
					allForbidden = false
					break
				}
			}
			if allForbidden {
				replyBatchAllRejectedStatus(w, http.StatusForbidden, CodeForbidden, "all events in batch were forbidden", rejected)
			} else {
				replyBatchAllRejected(w, CodeInvalidRequest, "all events in batch were rejected", rejected)
			}
			return
		}

		stored := make([]behavior.Event, len(validItems))
		var pgIndices []int
		var pgInputs []behavior.EventInput
		for i, it := range validItems {
			if ev, routed := routeActivity(it.val, it.rule); routed {
				stored[i] = ev
				continue
			}
			pgIndices = append(pgIndices, i)
			pgInputs = append(pgInputs, it.in)
		}
		if len(pgInputs) > 0 {
			if s.behavior == nil {
				s.handleNotConfigured("behavior")(w, r, key)
				return
			}
			pgStored, err := s.behavior.RecordBatch(r.Context(), pgInputs)
			if err != nil {
				s.failBehavior(w, r, err)
				return
			}
			for k, idx := range pgIndices {
				if k < len(pgStored) {
					stored[idx] = pgStored[k]
				}
			}
		}
		flushPendingActivity()
		writeJSON(w, http.StatusAccepted, client.EventBatchResult{
			Accepted: len(stored),
			Rejected: rejected,
			Events:   stored,
		})
		return
	}

	var singleReq behaviorEventPayload
	if !decodeStrictJSON(w, raw, &singleReq) {
		return
	}
	in, val, rule, code, err := toInput(singleReq)
	if err != nil {
		status := http.StatusBadRequest
		if code == CodeForbidden {
			status = http.StatusForbidden
		}
		replyBatchAllRejectedStatus(w, status, code, err.Error(), []client.BatchRejection{{
			Index:   0,
			Code:    code,
			Message: err.Error(),
		}})
		return
	}
	var stored behavior.Event
	if ev, routed := routeActivity(val, rule); routed {
		stored = ev
	} else {
		if s.behavior == nil {
			s.handleNotConfigured("behavior")(w, r, key)
			return
		}
		stored, err = s.behavior.Record(r.Context(), in)
		if err != nil {
			s.failBehavior(w, r, err)
			return
		}
	}
	flushPendingActivity()
	writeJSON(w, http.StatusAccepted, map[string]any{
		"accepted":    1,
		"rejected":    []client.BatchRejection{},
		"id":          stored.ID,
		"occurred_at": stored.OccurredAt,
		"events":      []behavior.Event{stored},
	})
}

func newServerUUID() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.NewString()
}

type behaviorIdentifyPayload struct {
	UserID      string `json:"user_id,omitempty"`
	AnonymousID string `json:"anonymous_id,omitempty"`
}

func (s *Server) handleIdentify(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.behavior == nil {
		s.handleNotConfigured("behavior")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req behaviorIdentifyPayload
	if !decodeStrictJSON(w, raw, &req) {
		return
	}

	headerUserID, ok := s.parseOptionalHeaderUserID(w, r)
	if !ok {
		return
	}
	userID := strings.TrimSpace(req.UserID)
	if key.role == RoleIngest {
		if userID != "" && userID != headerUserID {
			replyError(w, http.StatusForbidden, CodeForbidden, "ingest key may not specify arbitrary user_id in body")
			return
		}
		userID = headerUserID
	} else if userID == "" {
		userID = headerUserID
	}
	if userID == "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "user_id or "+HeaderUserID+" is required")
		return
	}

	anonID := strings.TrimSpace(req.AnonymousID)
	if anonID == "" {
		anonID = strings.TrimSpace(r.Header.Get(HeaderAnonymousID))
	}
	if anonID == "" {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "anonymous_id is required")
		return
	}

	backfilled, err := s.behavior.Identify(r.Context(), key.scope, userID, anonID)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"backfilled": backfilled})
}

func (s *Server) eventSchemaForScope(ctx context.Context, scope string) (*behavior.Schema, error) {
	if s.eventRegistry != nil {
		return s.eventRegistry.ForScope(ctx, scope)
	}
	if s.eventSchema != nil {
		return s.eventSchema, nil
	}
	return behavior.DefaultSchema(), nil
}

func (s *Server) listVisitorLinks(ctx context.Context, scope string) ([]activity.Link, error) {
	if lister, ok := s.behavior.(activity.VisitorLinkLister); ok && lister != nil {
		return lister.ListVisitorLinks(ctx, scope, time.Time{})
	}
	return nil, nil
}

func (s *Server) listVisitorLinksForUser(ctx context.Context, scope, userID string) ([]activity.Link, error) {
	if uid := strings.TrimSpace(userID); uid != "" {
		if byUser, ok := s.behavior.(activity.UserVisitorLinkLister); ok && byUser != nil {
			return byUser.ListVisitorLinksByUser(ctx, scope, uid)
		}
	}
	return s.listVisitorLinks(ctx, scope)
}

func (s *Server) handleGetEventSchema(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.eventRegistry == nil {
		s.handleNotConfigured("event_schema")(w, r, key)
		return
	}
	spec, err := s.eventRegistry.GetSpec(r.Context(), key.scope)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	if spec.Rules == nil {
		spec.Rules = []behavior.EventRule{}
	}
	writeJSON(w, http.StatusOK, spec)
}

type registerEventSchemaPayload struct {
	Rules []behavior.EventRule `json:"rules"`
}

func (s *Server) handleRegisterEventSchema(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.eventRegistry == nil {
		s.handleNotConfigured("event_schema")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req registerEventSchemaPayload
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	spec, err := s.eventRegistry.UpsertRules(r.Context(), key.scope, req.Rules...)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	if spec.Rules == nil {
		spec.Rules = []behavior.EventRule{}
	}
	writeJSON(w, http.StatusOK, spec)
}

func (s *Server) handlePutEventSchema(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.eventRegistry == nil {
		s.handleNotConfigured("event_schema")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var spec behavior.SchemaSpec
	if !decodeStrictJSON(w, raw, &spec) {
		return
	}
	saved, err := s.eventRegistry.PutSpec(r.Context(), key.scope, spec)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	if saved.Rules == nil {
		saved.Rules = []behavior.EventRule{}
	}
	writeJSON(w, http.StatusOK, saved)
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.behavior == nil && s.activityEvents == nil {
		s.handleNotConfigured("behavior")(w, r, key)
		return
	}
	q := r.URL.Query()
	opts := behavior.ListEventsOptions{
		UserID:        strings.TrimSpace(q.Get("user_id")),
		ItemID:        strings.TrimSpace(q.Get("item_id")),
		SubjectSystem: strings.TrimSpace(q.Get("subject_system")),
		SubjectType:   strings.TrimSpace(q.Get("subject_type")),
		SubjectID:     strings.TrimSpace(q.Get("subject_id")),
		Surface:       strings.TrimSpace(q.Get("surface")),
		Cursor:        strings.TrimSpace(q.Get("cursor")),
	}
	for _, rawEvent := range q["event"] {
		for _, part := range strings.Split(rawEvent, ",") {
			if p := strings.TrimSpace(part); p != "" {
				opts.Events = append(opts.Events, behavior.Kind(p))
			}
		}
	}
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "since must be RFC3339")
			return
		}
		opts.Since = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("before")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "before must be RFC3339")
			return
		}
		opts.Before = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > behavior.MaxListLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-500")
			return
		}
		opts.Limit = n
	}

	var (
		page behavior.EventPage
		err  error
	)
	if s.activityEvents != nil {
		var links []activity.Link
		links, err = s.listVisitorLinksForUser(r.Context(), key.scope, opts.UserID)
		if err != nil {
			s.failBehavior(w, r, err)
			return
		}
		page, err = s.activityEvents.ListEvents(r.Context(), key.scope, opts, links)
	} else {
		page, err = s.behavior.ListEventsPage(r.Context(), key.scope, opts)
	}
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	if page.Items == nil {
		page.Items = []behavior.Event{}
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleProfileSummary(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.behavior == nil && s.activityEvents == nil {
		s.handleNotConfigured("behavior")(w, r, key)
		return
	}
	userID, err := behavior.ValidateUserID(r.PathValue("user_id"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	q := r.URL.Query()
	system := strings.TrimSpace(q.Get("subject_system"))
	if system == "" {
		system = strings.TrimSpace(q.Get("system"))
	}
	var kinds []behavior.Kind
	for _, rawEvent := range q["event"] {
		for _, part := range strings.Split(rawEvent, ",") {
			if p := strings.TrimSpace(part); p != "" {
				kinds = append(kinds, behavior.Kind(p))
			}
		}
	}
	limit := 20
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > behavior.MaxListLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-500")
			return
		}
		limit = n
	}

	if s.activityEvents != nil {
		links, lerr := s.listVisitorLinksForUser(r.Context(), key.scope, userID)
		if lerr != nil {
			s.failBehavior(w, r, lerr)
			return
		}
		page, perr := s.activityEvents.ListEvents(r.Context(), key.scope, behavior.ListEventsOptions{
			UserID:        userID,
			SubjectSystem: system,
			Events:        kinds,
			Limit:         behavior.MaxListLimit,
		}, links)
		if perr != nil {
			s.failBehavior(w, r, perr)
			return
		}
		writeJSON(w, http.StatusOK, summarizeUserEvents(key.scope, userID, page.Items, limit))
		return
	}

	recent, err := s.behavior.RecentSubjects(r.Context(), key.scope, userID, system, kinds, limit)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	if recent == nil {
		recent = []behavior.RecentSubject{}
	}

	events, err := s.behavior.ListByUser(r.Context(), key.scope, userID, behavior.ListOptions{
		Kinds:         kinds,
		SubjectSystem: system,
		Limit:         behavior.MaxListLimit,
	})
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}

	eventCounts := make(map[behavior.Kind]int64)
	var lastAt *time.Time
	for _, ev := range events {
		eventCounts[ev.Event]++
		if lastAt == nil || ev.OccurredAt.After(*lastAt) {
			t := ev.OccurredAt.UTC()
			lastAt = &t
		}
	}
	writeJSON(w, http.StatusOK, behavior.UserSummary{
		Scope:          key.scope,
		UserID:         userID,
		TotalEvents:    int64(len(events)),
		EventCounts:    eventCounts,
		RecentSubjects: recent,
		LastOccurredAt: lastAt,
	})
}

func summarizeUserEvents(scope, userID string, events []behavior.Event, recentLimit int) behavior.UserSummary {
	eventCounts := make(map[behavior.Kind]int64)
	var lastAt *time.Time
	type subjKey struct {
		sys, typ, id string
	}
	bySubj := make(map[subjKey]*behavior.RecentSubject)
	for _, ev := range events {
		eventCounts[ev.Event]++
		if lastAt == nil || ev.OccurredAt.After(*lastAt) {
			t := ev.OccurredAt.UTC()
			lastAt = &t
		}
		if ev.Subject == nil {
			continue
		}
		sk := subjKey{sys: ev.Subject.System, typ: ev.Subject.Type, id: ev.Subject.ID}
		rs, ok := bySubj[sk]
		if !ok {
			var lv *float64
			if ev.Value != nil {
				v := *ev.Value
				lv = &v
			}
			bySubj[sk] = &behavior.RecentSubject{
				Subject:        *ev.Subject,
				LastEvent:      ev.Event,
				LastValue:      lv,
				EventCount:     1,
				LastOccurredAt: ev.OccurredAt.UTC(),
			}
			continue
		}
		rs.EventCount++
		if ev.OccurredAt.After(rs.LastOccurredAt) {
			rs.LastOccurredAt = ev.OccurredAt.UTC()
			rs.LastEvent = ev.Event
			if ev.Value != nil {
				v := *ev.Value
				rs.LastValue = &v
			} else {
				rs.LastValue = nil
			}
		}
	}
	recent := make([]behavior.RecentSubject, 0, len(bySubj))
	for _, rs := range bySubj {
		recent = append(recent, *rs)
	}
	sort.Slice(recent, func(i, j int) bool {
		if !recent[i].LastOccurredAt.Equal(recent[j].LastOccurredAt) {
			return recent[i].LastOccurredAt.After(recent[j].LastOccurredAt)
		}
		if recent[i].Subject.System != recent[j].Subject.System {
			return recent[i].Subject.System < recent[j].Subject.System
		}
		if recent[i].Subject.Type != recent[j].Subject.Type {
			return recent[i].Subject.Type < recent[j].Subject.Type
		}
		return recent[i].Subject.ID < recent[j].Subject.ID
	})
	if recentLimit > 0 && len(recent) > recentLimit {
		recent = recent[:recentLimit]
	}
	return behavior.UserSummary{
		Scope:          scope,
		UserID:         userID,
		TotalEvents:    int64(len(events)),
		EventCounts:    eventCounts,
		RecentSubjects: recent,
		LastOccurredAt: lastAt,
	}
}

func parseSearchAnalyticsOptions(w http.ResponseWriter, r *http.Request) (behavior.SearchAnalyticsOptions, bool) {
	q := r.URL.Query()
	var opts behavior.SearchAnalyticsOptions
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "since must be RFC3339")
			return behavior.SearchAnalyticsOptions{}, false
		}
		opts.Since = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("until")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "until must be RFC3339")
			return behavior.SearchAnalyticsOptions{}, false
		}
		opts.Until = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > behavior.MaxSearchAnalyticsLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-200")
			return behavior.SearchAnalyticsOptions{}, false
		}
		opts.Limit = n
	}
	return opts, true
}

func (s *Server) handleSearchNoResults(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.activityEvents != nil {
		opts, ok := parseSearchAnalyticsOptions(w, r)
		if !ok {
			return
		}
		summary, err := s.activityEvents.SearchAnalytics(r.Context(), key.scope, opts)
		if err != nil {
			s.failBehavior(w, r, err)
			return
		}
		items := summary.TopNoResultQueries
		if items == nil {
			items = []behavior.NoResultQuery{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"items": items})
		return
	}
	sa, ok := s.behavior.(SearchAnalyticsStore)
	if !ok || sa == nil {
		s.handleNotConfigured("search_analytics")(w, r, key)
		return
	}
	opts, ok := parseSearchAnalyticsOptions(w, r)
	if !ok {
		return
	}
	items, err := sa.SearchNoResults(r.Context(), key.scope, opts)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	if items == nil {
		items = []behavior.NoResultQuery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleSearchAnalytics(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.activityEvents != nil {
		opts, ok := parseSearchAnalyticsOptions(w, r)
		if !ok {
			return
		}
		summary, err := s.activityEvents.SearchAnalytics(r.Context(), key.scope, opts)
		if err != nil {
			s.failBehavior(w, r, err)
			return
		}
		if summary.TopQueries == nil {
			summary.TopQueries = []behavior.TopSearchQuery{}
		}
		if summary.TopNoResultQueries == nil {
			summary.TopNoResultQueries = []behavior.NoResultQuery{}
		}
		writeJSON(w, http.StatusOK, summary)
		return
	}
	sa, ok := s.behavior.(SearchAnalyticsStore)
	if !ok || sa == nil {
		s.handleNotConfigured("search_analytics")(w, r, key)
		return
	}
	opts, ok := parseSearchAnalyticsOptions(w, r)
	if !ok {
		return
	}
	summary, err := sa.SearchAnalytics(r.Context(), key.scope, opts)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	if summary.TopQueries == nil {
		summary.TopQueries = []behavior.TopSearchQuery{}
	}
	if summary.TopNoResultQueries == nil {
		summary.TopNoResultQueries = []behavior.NoResultQuery{}
	}
	writeJSON(w, http.StatusOK, summary)
}

func parseEventUsageOptions(w http.ResponseWriter, r *http.Request) (behavior.EventUsageOptions, bool) {
	q := r.URL.Query()
	var opts behavior.EventUsageOptions
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "since must be RFC3339")
			return behavior.EventUsageOptions{}, false
		}
		opts.Since = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("until")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "until must be RFC3339")
			return behavior.EventUsageOptions{}, false
		}
		opts.Until = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > behavior.MaxEventUsageLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-200")
			return behavior.EventUsageOptions{}, false
		}
		opts.Limit = n
	}
	return opts, true
}

func (s *Server) handleEventUsage(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.activityEvents != nil {
		opts, ok := parseEventUsageOptions(w, r)
		if !ok {
			return
		}
		summary, err := s.activityEvents.EventUsage(r.Context(), key.scope, opts)
		if err != nil {
			s.failBehavior(w, r, err)
			return
		}
		normalizeEventUsageSummary(&summary)
		writeJSON(w, http.StatusOK, summary)
		return
	}
	eu, ok := s.behavior.(EventUsageStore)
	if !ok || eu == nil {
		s.handleNotConfigured("event_usage")(w, r, key)
		return
	}
	opts, ok := parseEventUsageOptions(w, r)
	if !ok {
		return
	}
	summary, err := eu.EventUsage(r.Context(), key.scope, opts)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	normalizeEventUsageSummary(&summary)
	writeJSON(w, http.StatusOK, summary)
}

func normalizeEventUsageSummary(summary *behavior.EventUsageSummary) {
	if summary.ByKind == nil {
		summary.ByKind = []behavior.EventKindCount{}
	}
	if summary.BySurface == nil {
		summary.BySurface = []behavior.EventSurfaceCount{}
	}
	if summary.Daily == nil {
		summary.Daily = []behavior.EventUsageBucket{}
	}
}

func (s *Server) failBehavior(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, behavior.ErrForbidden) {
		replyError(w, http.StatusForbidden, CodeForbidden, err.Error())
		return
	}
	if errors.Is(err, behavior.ErrInvalid) {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	s.internal(w, r, "behavior", err)
}

// --- Feedback ---

type recordFeedbackPayload struct {
	ID        string            `json:"id,omitempty"`
	UserID    string            `json:"user_id,omitempty"`
	Prompt    string            `json:"prompt"`
	Subject   *feedback.Subject `json:"subject,omitempty"`
	Text      string            `json:"text"`
	Producer  string            `json:"producer,omitempty"`
	CreatedAt time.Time         `json:"created_at,omitempty"`
}

func (s *Server) handleRecordFeedback(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.feedback == nil {
		s.handleNotConfigured("feedback")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req recordFeedbackPayload
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	userID := strings.TrimSpace(req.UserID)
	if userID == "" {
		userID = strings.TrimSpace(r.Header.Get(HeaderUserID))
	}
	producer := strings.TrimSpace(req.Producer)
	if producer == "" {
		producer = feedback.ProducerCustomer
	}
	ans, err := s.feedback.Record(r.Context(), key.scope, feedback.Input{
		ID:         req.ID,
		CustomerID: userID,
		Prompt:     req.Prompt,
		Subject:    req.Subject,
		Text:       req.Text,
		Producer:   producer,
		CreatedAt:  req.CreatedAt,
	})
	if err != nil {
		s.failFeedback(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, ans)
}

func (s *Server) handleListFeedback(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.feedback == nil {
		s.handleNotConfigured("feedback")(w, r, key)
		return
	}
	q := r.URL.Query()
	opts := feedback.ListOptions{
		CustomerID: strings.TrimSpace(q.Get("user_id")),
		Prompt:     strings.TrimSpace(q.Get("prompt")),
		Cursor:     strings.TrimSpace(q.Get("cursor")),
	}
	subSys := strings.TrimSpace(q.Get("subject_system"))
	subType := strings.TrimSpace(q.Get("subject_type"))
	subID := strings.TrimSpace(q.Get("subject_id"))
	if subSys != "" || subType != "" || subID != "" {
		if subSys == "" || subType == "" || subID == "" {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "subject_system, subject_type, and subject_id must be provided together")
			return
		}
		opts.Subject = &feedback.Subject{System: subSys, Type: subType, ID: subID}
	}
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "since must be RFC3339")
			return
		}
		opts.Since = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("before")); raw != "" {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "before must be RFC3339")
			return
		}
		opts.Before = t.UTC()
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 100 {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-100")
			return
		}
		opts.Limit = n
	}

	page, err := s.feedback.List(r.Context(), key.scope, opts)
	if err != nil {
		s.failFeedback(w, r, err)
		return
	}
	if page.Answers == nil {
		page.Answers = []feedback.Answer{}
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) failFeedback(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, notify.ErrRecipientErased):
		replyError(w, http.StatusForbidden, CodeForbidden, "account has been erased")
	case errors.Is(err, feedback.ErrInvalid):
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	case errors.Is(err, feedback.ErrConflict):
		replyError(w, http.StatusConflict, CodeConflict, err.Error())
	default:
		s.internal(w, r, "feedback", err)
	}
}

// --- Funnels ---

type savedFunnelGetter interface {
	GetFunnel(ctx context.Context, scope, slug string) (journey.FunnelDefinition, error)
}

func (s *Server) handleEvaluateFunnel(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.journeyFun == nil && s.activityEvents == nil {
		s.handleNotConfigured("journey_funnels")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var params journey.EvaluateFunnelParams
	if !decodeStrictJSON(w, raw, &params) {
		return
	}
	// Always force authenticated key's bound scope.
	params.Scope = key.scope

	var (
		res journey.EvaluatedFunnel
		err error
	)
	if s.activityEvents != nil {
		var savedSlug, savedName string
		if params.Slug != "" {
			if len(params.Steps) > 0 {
				replyError(w, http.StatusBadRequest, CodeInvalidRequest, "specify either slug or inline steps, not both")
				return
			}
			getter, ok := s.journeyFun.(savedFunnelGetter)
			if !ok || getter == nil {
				s.handleNotConfigured("journey_funnels")(w, r, key)
				return
			}
			def, gerr := getter.GetFunnel(r.Context(), key.scope, params.Slug)
			if gerr != nil {
				switch {
				case errors.Is(gerr, journey.ErrNotFound):
					replyError(w, http.StatusNotFound, CodeNotFound, gerr.Error())
				case errors.Is(gerr, journey.ErrInvalid):
					replyError(w, http.StatusBadRequest, CodeInvalidRequest, gerr.Error())
				default:
					s.internal(w, r, "journey_funnels", gerr)
				}
				return
			}
			savedSlug = def.Slug
			savedName = def.Name
			params.Slug = ""
			params.Steps = def.Steps
			if params.WindowSeconds == 0 {
				params.WindowSeconds = def.WindowSeconds
			}
		}
		links, lerr := s.listVisitorLinks(r.Context(), key.scope)
		if lerr != nil {
			s.internal(w, r, "journey_funnels", lerr)
			return
		}
		res, err = s.activityEvents.EvaluateFunnel(r.Context(), params, links)
		if err == nil && savedSlug != "" {
			res.Slug = savedSlug
			res.Name = savedName
		}
	} else {
		res, err = s.journeyFun.EvaluateFunnel(r.Context(), params)
	}
	if err != nil {
		switch {
		case errors.Is(err, journey.ErrNotFound):
			replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
		case errors.Is(err, journey.ErrInvalid):
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		default:
			s.internal(w, r, "journey_funnels", err)
		}
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// --- Polls ---

func (s *Server) pollAnonymousID(r *http.Request) string {
	if tok := strings.TrimSpace(r.Header.Get(HeaderAnonymousID)); tok != "" {
		return tok
	}
	if tok := strings.TrimSpace(r.Header.Get(polls.HeaderAnonymousID)); tok != "" {
		return tok
	}
	return strings.TrimSpace(r.URL.Query().Get("anonymous_id"))
}

func (s *Server) pollViewerRef(w http.ResponseWriter, r *http.Request) (polls.ViewerRef, bool) {
	uid, ok := s.parseOptionalHeaderUserID(w, r)
	if !ok {
		return polls.ViewerRef{}, false
	}
	if uid != "" {
		return polls.ViewerRef{UserID: uid}, true
	}
	if anon := s.pollAnonymousID(r); anon != "" {
		return polls.ViewerRef{AnonymousID: anon}, true
	}
	return polls.ViewerRef{}, true
}

func (s *Server) handleListPolls(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.polls == nil {
		s.handleNotConfigured("polls")(w, r, key)
		return
	}
	viewer, ok := s.pollViewerRef(w, r)
	if !ok {
		return
	}
	q := r.URL.Query()
	var subj *polls.Subject
	subSys := strings.TrimSpace(q.Get("subject_system"))
	subType := strings.TrimSpace(q.Get("subject_type"))
	subID := strings.TrimSpace(q.Get("subject_id"))
	if subSys != "" || subType != "" || subID != "" {
		if subSys == "" || subType == "" || subID == "" {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "subject_system, subject_type, and subject_id must be provided together")
			return
		}
		subj = &polls.Subject{System: subSys, Type: subType, ID: subID}
	}

	var includeClosed, includeInactive bool
	if raw := strings.TrimSpace(q.Get("include_closed")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "include_closed must be true or false")
			return
		}
		if b && key.role == RoleIngest {
			replyError(w, http.StatusForbidden, CodeForbidden, "ingest key may not include closed polls")
			return
		}
		includeClosed = b
	}
	if raw := strings.TrimSpace(q.Get("include_inactive")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "include_inactive must be true or false")
			return
		}
		if b && key.role == RoleIngest {
			replyError(w, http.StatusForbidden, CodeForbidden, "ingest key may not include inactive polls")
			return
		}
		includeInactive = b
	}

	var limit int
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > polls.MaxListLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-100")
			return
		}
		limit = n
	}

	page, err := s.polls.ListQuestions(r.Context(), polls.ListQuestionsOptions{
		Scope:           key.scope,
		Language:        q.Get("language"),
		Subject:         subj,
		Viewer:          viewer,
		IncludeClosed:   includeClosed,
		IncludeInactive: includeInactive,
		Limit:           limit,
		Cursor:          strings.TrimSpace(q.Get("cursor")),
	})
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	if page.Items == nil {
		page.Items = []polls.Question{}
	}
	writeJSON(w, http.StatusOK, page)
}

func (s *Server) handleGetPoll(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.polls == nil {
		s.handleNotConfigured("polls")(w, r, key)
		return
	}
	viewer, ok := s.pollViewerRef(w, r)
	if !ok {
		return
	}
	q, err := s.polls.GetQuestion(r.Context(), key.scope, r.PathValue("id"), viewer)
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	if key.role != RoleAdmin {
		now := s.now().UTC()
		if (!q.IsActive && q.ClosesAt == nil) || q.LiveAt.After(now) {
			replyError(w, http.StatusNotFound, CodeNotFound, polls.ErrNotFound.Error())
			return
		}
	}
	writeJSON(w, http.StatusOK, q)
}

type votePollPayload struct {
	OptionIDs   []string `json:"option_ids"`
	OptionID    string   `json:"option_id"`
	AnonymousID string   `json:"anonymous_id"`
}

func (s *Server) handleVotePoll(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.polls == nil {
		s.handleNotConfigured("polls")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, polls.MaxVoteBodyBytes))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		replyError(w, http.StatusRequestEntityTooLarge, CodeTooLarge, "vote body exceeds its bound")
		return
	} else if err != nil {
		s.internal(w, r, "read_body", err)
		return
	}
	var req votePollPayload
	if !decodeStrictJSON(w, raw, &req) {
		return
	}

	singleID := strings.TrimSpace(req.OptionID)
	if singleID != "" && len(req.OptionIDs) > 0 {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "specify option_ids or option_id, not both")
		return
	}
	optionIDs := req.OptionIDs
	if len(optionIDs) == 0 && singleID != "" {
		optionIDs = []string{singleID}
	}
	if len(optionIDs) == 0 {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "option_ids must be non-empty")
		return
	}

	uid, ok := s.parseOptionalHeaderUserID(w, r)
	if !ok {
		return
	}
	in := polls.VoteInput{
		Scope:      key.scope,
		QuestionID: r.PathValue("id"),
		OptionIDs:  optionIDs,
	}
	if uid != "" {
		in.UserID = uid
	} else {
		anonID := strings.TrimSpace(req.AnonymousID)
		if anonID == "" {
			anonID = s.pollAnonymousID(r)
		}
		if anonID == "" {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "vote requires authenticated user or anonymous_id")
			return
		}
		in.AnonymousID = anonID
	}

	q, err := s.polls.Vote(r.Context(), in)
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

func (s *Server) handleCreatePoll(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.pollsAdmin == nil {
		s.handleNotConfigured("polls_admin")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, polls.MaxCreateQuestionBodyBytes))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		replyError(w, http.StatusRequestEntityTooLarge, CodeTooLarge, "question body exceeds its bound")
		return
	} else if err != nil {
		s.internal(w, r, "read_body", err)
		return
	}
	var in polls.CreateQuestionInput
	if !decodeStrictJSON(w, raw, &in) {
		return
	}
	in.Scope = key.scope
	q, err := s.pollsAdmin.CreateQuestion(r.Context(), in)
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, q)
}

func (s *Server) handleClosePoll(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.pollsAdmin == nil {
		s.handleNotConfigured("polls_admin")(w, r, key)
		return
	}
	q, err := s.pollsAdmin.CloseQuestion(r.Context(), key.scope, r.PathValue("id"))
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

func (s *Server) failPolls(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, polls.ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	case errors.Is(err, polls.ErrPollClosed):
		replyError(w, http.StatusConflict, polls.CodePollClosed, err.Error())
	case errors.Is(err, polls.ErrAlreadyVoted):
		replyError(w, http.StatusConflict, polls.CodeAlreadyVoted, err.Error())
	case errors.Is(err, polls.ErrTooManyChoices):
		replyError(w, http.StatusBadRequest, polls.CodeTooManyChoices, err.Error())
	case errors.Is(err, polls.ErrInvalidOption):
		replyError(w, http.StatusBadRequest, polls.CodeInvalidOption, err.Error())
	case errors.Is(err, polls.ErrInvalid):
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	default:
		s.internal(w, r, "polls", err)
	}
}

// --- Catalog & Intelligence ---

type upsertCatalogRequest struct {
	Items []catalog.Item `json:"items"`
}

type deleteCatalogRequest struct {
	Refs []catalog.DeleteRef `json:"refs"`
}

func (s *Server) handleUpsertCatalogItems(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.catalog == nil {
		s.handleNotConfigured("catalog")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req upsertCatalogRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	if len(req.Items) == 0 {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "items must be non-empty")
		return
	}
	if len(req.Items) > catalog.MaxBatchSize {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "items exceeds maximum batch size")
		return
	}
	validItems := make([]catalog.Item, 0, len(req.Items))
	rejected := []client.BatchRejection{}
	for i, item := range req.Items {
		v, err := catalog.ValidateItem(item)
		if err != nil {
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    CodeInvalidRequest,
				Message: err.Error(),
			})
			continue
		}
		validItems = append(validItems, v)
	}
	if len(validItems) == 0 {
		replyBatchAllRejected(w, CodeInvalidRequest, "all items in batch were rejected", rejected)
		return
	}
	if err := s.catalog.Upsert(r.Context(), key.scope, validItems...); err != nil {
		s.failCatalog(w, r, err)
		return
	}
	s.invalidateDiscoveryCache(key.scope)
	writeJSON(w, http.StatusOK, client.BatchResult{
		Accepted: len(validItems),
		Rejected: rejected,
	})
}

func (s *Server) handleDeleteCatalogItems(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.catalog == nil {
		s.handleNotConfigured("catalog")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req deleteCatalogRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	if len(req.Refs) == 0 {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "refs must be non-empty")
		return
	}
	if len(req.Refs) > catalog.MaxBatchSize {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "refs exceeds maximum batch size")
		return
	}
	validRefs := make([]catalog.DeleteRef, 0, len(req.Refs))
	rejected := []client.BatchRejection{}
	for i, ref := range req.Refs {
		v, err := catalog.ValidateDeleteRef(ref)
		if err != nil {
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    CodeInvalidRequest,
				Message: err.Error(),
			})
			continue
		}
		validRefs = append(validRefs, v)
	}
	if len(validRefs) == 0 {
		replyBatchAllRejected(w, CodeInvalidRequest, "all refs in batch were rejected", rejected)
		return
	}
	if err := s.catalog.Delete(r.Context(), key.scope, validRefs...); err != nil {
		s.failCatalog(w, r, err)
		return
	}
	s.invalidateDiscoveryCache(key.scope)
	writeJSON(w, http.StatusOK, client.BatchResult{
		Accepted: len(validRefs),
		Rejected: rejected,
	})
}

func (s *Server) handleDeleteCatalogItem(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.catalog == nil {
		s.handleNotConfigured("catalog")(w, r, key)
		return
	}
	ref, err := catalog.ValidateDeleteRef(catalog.DeleteRef{
		System: r.PathValue("system"),
		Type:   r.PathValue("type"),
		ID:     r.PathValue("id"),
	})
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	if err := s.catalog.Delete(r.Context(), key.scope, ref); err != nil {
		s.failCatalog(w, r, err)
		return
	}
	s.invalidateDiscoveryCache(key.scope)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleUnpublishCatalogItems(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.catalog == nil {
		s.handleNotConfigured("catalog")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req deleteCatalogRequest
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	if len(req.Refs) == 0 {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "refs must be non-empty")
		return
	}
	if len(req.Refs) > catalog.MaxBatchSize {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "refs exceeds maximum batch size")
		return
	}
	validRefs := make([]catalog.DeleteRef, 0, len(req.Refs))
	rejected := []client.BatchRejection{}
	for i, ref := range req.Refs {
		v, err := catalog.ValidateDeleteRef(ref)
		if err != nil {
			rejected = append(rejected, client.BatchRejection{
				Index:   i,
				Code:    CodeInvalidRequest,
				Message: err.Error(),
			})
			continue
		}
		validRefs = append(validRefs, v)
	}
	if len(validRefs) == 0 {
		replyBatchAllRejected(w, CodeInvalidRequest, "all refs in batch were rejected", rejected)
		return
	}
	if lc, ok := s.catalog.(catalog.LifecycleStore); ok {
		if err := lc.SetActive(r.Context(), key.scope, false, validRefs...); err != nil {
			s.failCatalog(w, r, err)
			return
		}
	} else if err := s.catalog.Delete(r.Context(), key.scope, validRefs...); err != nil {
		s.failCatalog(w, r, err)
		return
	}
	s.invalidateDiscoveryCache(key.scope)
	writeJSON(w, http.StatusOK, client.BatchResult{
		Accepted: len(validRefs),
		Rejected: rejected,
	})
}

func (s *Server) handleUnpublishCatalogItem(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.catalog == nil {
		s.handleNotConfigured("catalog")(w, r, key)
		return
	}
	ref, err := catalog.ValidateDeleteRef(catalog.DeleteRef{
		System: r.PathValue("system"),
		Type:   r.PathValue("type"),
		ID:     r.PathValue("id"),
	})
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	if lc, ok := s.catalog.(catalog.LifecycleStore); ok {
		if err := lc.SetActive(r.Context(), key.scope, false, ref); err != nil {
			s.failCatalog(w, r, err)
			return
		}
	} else if err := s.catalog.Delete(r.Context(), key.scope, ref); err != nil {
		s.failCatalog(w, r, err)
		return
	}
	s.invalidateDiscoveryCache(key.scope)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) invalidateDiscoveryCache(scope string) {
	if s != nil && s.discoveryCache != nil {
		s.discoveryCache.InvalidateScope(scope)
	}
}

func (s *Server) handleRankings(w http.ResponseWriter, r *http.Request, auth discoveryAuth) {
	if s.intelligence == nil {
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "intelligence subsystem is not configured")
		return
	}
	var req recommend.RankingsQuery
	if r.Body != nil && r.ContentLength != 0 {
		if !requireJSON(w, r) {
			return
		}
		raw, ok := s.readBody(w, r)
		if !ok {
			return
		}
		if len(bytes.TrimSpace(raw)) > 0 {
			if !decodeStrictJSON(w, raw, &req) {
				return
			}
		}
	}
	userID, anonID, ok := s.enforceDiscoveryIdentity(w, r, auth.claims, req.UserID, req.AnonymousID)
	if !ok {
		return
	}
	req.UserID = userID
	req.AnonymousID = anonID
	sys, ok := enforceTokenSystem(w, auth.claims, req.System)
	if !ok {
		return
	}
	req.System = sys
	flt, ok := composeDiscoveryFilter(w, auth.claims, req.Filter)
	if !ok {
		return
	}
	req.Filter = flt
	res, err := s.intelligence.Rankings(r.Context(), auth.scope, req)
	if err != nil {
		s.failRecommend(w, r, err)
		return
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleRecommend(w http.ResponseWriter, r *http.Request, auth discoveryAuth) {
	if s.intelligence == nil {
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "intelligence subsystem is not configured")
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req recommend.RecommendQuery
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	userID, anonID, ok := s.enforceDiscoveryIdentity(w, r, auth.claims, req.UserID, req.AnonymousID)
	if !ok {
		return
	}
	req.UserID = userID
	req.AnonymousID = anonID
	sys, ok := enforceTokenSystem(w, auth.claims, req.System)
	if !ok {
		return
	}
	req.System = sys
	flt, ok := composeDiscoveryFilter(w, auth.claims, req.Filter)
	if !ok {
		return
	}
	req.Filter = flt
	res, err := s.intelligence.Recommend(r.Context(), auth.scope, req)
	if err != nil {
		s.failRecommend(w, r, err)
		return
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request, auth discoveryAuth) {
	if s.intelligence == nil {
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "intelligence subsystem is not configured")
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req recommend.SearchQuery
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	userID, anonID, ok := s.enforceDiscoveryIdentity(w, r, auth.claims, req.UserID, req.AnonymousID)
	if !ok {
		return
	}
	req.UserID = userID
	req.AnonymousID = anonID
	sys, ok := enforceTokenSystem(w, auth.claims, req.System)
	if !ok {
		return
	}
	req.System = sys
	flt, ok := composeDiscoveryFilter(w, auth.claims, req.Filter)
	if !ok {
		return
	}
	req.Filter = flt
	res, err := s.intelligence.Search(r.Context(), auth.scope, req)
	if err != nil {
		s.failRecommend(w, r, err)
		return
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	if s.activityWriter != nil && strings.TrimSpace(req.Query) != "" {
		s.activityWriter.Add(auth.scope, buildSearchActivityRow(auth.scope, req, res, s.now().UTC()))
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSimilar(w http.ResponseWriter, r *http.Request, auth discoveryAuth) {
	if s.intelligence == nil {
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "intelligence subsystem is not configured")
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var req recommend.SimilarQuery
	if !decodeStrictJSON(w, raw, &req) {
		return
	}
	userID, anonID, ok := s.enforceDiscoveryIdentity(w, r, auth.claims, req.UserID, req.AnonymousID)
	if !ok {
		return
	}
	req.UserID = userID
	req.AnonymousID = anonID
	sys, ok := enforceTokenSystem(w, auth.claims, req.System)
	if !ok {
		return
	}
	req.System = sys
	flt, ok := composeDiscoveryFilter(w, auth.claims, req.Filter)
	if !ok {
		return
	}
	req.Filter = flt
	res, err := s.intelligence.Similar(r.Context(), auth.scope, req)
	if err != nil {
		s.failRecommend(w, r, err)
		return
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	writeJSON(w, http.StatusOK, res)
}

func buildSearchActivityRow(scope string, q recommend.SearchQuery, res recommend.SearchResult, now time.Time) activity.Row {
	var visitorHash []byte
	if tok := strings.TrimSpace(q.AnonymousID); tok != "" {
		visitorHash = behavior.HashVisitor(scope, tok)
	}
	subject := activity.SubjectUUID(scope, q.UserID, visitorHash)
	access := activity.AccessAnonymous
	if strings.TrimSpace(q.UserID) != "" {
		access = activity.AccessAccount
	}
	at := res.GeneratedAt.UTC()
	if at.IsZero() {
		at = now.UTC()
	}
	results := make([]uuid.UUID, 0, len(res.Items))
	for _, it := range res.Items {
		if id := activity.ContentUUID(scope, it.Type, it.ID); id != uuid.Nil {
			results = append(results, id)
		}
	}
	rc := len(res.Items)
	return activity.Row{
		Subject:    subject,
		At:         at,
		Action:     activity.ActionSearch,
		Language:   strings.ToLower(strings.TrimSpace(q.Language)),
		Access:     access,
		RequestID:  activity.RequestUUID(res.RequestID),
		Surface:    strings.TrimSpace(q.Surface),
		Query:      strings.TrimSpace(q.Query),
		Results:    results,
		EventID:    newServerUUID(),
		Event:      string(behavior.KindSearchPerformed),
		Signal:     string(behavior.SignalSearch),
		Properties: activity.EncodeEventProperties(nil, activity.EventMeta{ResultCount: &rc}),
	}
}

func (s *Server) failCatalog(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, catalog.ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	case errors.Is(err, catalog.ErrInvalid):
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	default:
		s.internal(w, r, "catalog", err)
	}
}

func (s *Server) failRecommend(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, recommend.ErrNotFound), errors.Is(err, catalog.ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	case errors.Is(err, recommend.ErrInvalid), errors.Is(err, catalog.ErrInvalid), errors.Is(err, behavior.ErrInvalid):
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
	default:
		s.internal(w, r, "intelligence", err)
	}
}

// --- Helpers ---

func (s *Server) parseOptionalHeaderUserID(w http.ResponseWriter, r *http.Request) (string, bool) {
	raw := strings.TrimSpace(r.Header.Get(HeaderUserID))
	if raw == "" {
		return "", true
	}
	uid, err := profiles.ValidateUserID(raw)
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return "", false
	}
	return uid, true
}

func requireJSON(w http.ResponseWriter, r *http.Request) bool {
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		replyError(w, http.StatusUnsupportedMediaType, CodeUnsupported, "send application/json")
		return false
	}
	return true
}

func (s *Server) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, s.maxBodyBytes))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		replyError(w, http.StatusRequestEntityTooLarge, CodeTooLarge, "request body exceeds maximum size")
		return nil, false
	} else if err != nil {
		s.internal(w, r, "read_body", err)
		return nil, false
	}
	return raw, true
}

func decodeStrictJSON(w http.ResponseWriter, raw []byte, dst any) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil || dec.Decode(&struct{}{}) != io.EOF {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON request body")
		return false
	}
	return true
}

func (s *Server) internal(w http.ResponseWriter, r *http.Request, op string, err error) {
	s.log.ErrorContext(r.Context(), "server: request failed", "op", op, "method", r.Method, "path", r.URL.Path, "error", err)
	replyError(w, http.StatusInternalServerError, CodeInternal, "internal server error")
}

func replyError(w http.ResponseWriter, status int, code, message string) {
	type errBody struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	writeJSON(w, status, struct {
		Error errBody `json:"error"`
	}{Error: errBody{Code: code, Message: message}})
}

func replyBatchAllRejected(w http.ResponseWriter, code, message string, rejected []client.BatchRejection) {
	replyBatchAllRejectedStatus(w, http.StatusBadRequest, code, message, rejected)
}

func replyBatchAllRejectedStatus(w http.ResponseWriter, status int, code, message string, rejected []client.BatchRejection) {
	if rejected == nil {
		rejected = []client.BatchRejection{}
	}
	type errBody struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	writeJSON(w, status, struct {
		Error    errBody                 `json:"error"`
		Accepted int                     `json:"accepted"`
		Rejected []client.BatchRejection `json:"rejected"`
	}{
		Error:    errBody{Code: code, Message: message},
		Accepted: 0,
		Rejected: rejected,
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
