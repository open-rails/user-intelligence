// Package server implements the standalone User Intelligence HTTP server,
// providing scope-bound API key authentication, role authorization, Standard
// Webhooks receivers, and REST endpoints delegated directly to *embedded.Engine.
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

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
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

// Subsystem store interfaces aliased directly to embedded so callers share a
// single contract across standalone HTTP and in-process embedded runtimes.
type (
	ProfileStore         = embedded.ProfileStore
	ProfileUpserter      = embedded.ProfileUpserter
	BehaviorStore        = embedded.BehaviorStore
	SearchAnalyticsStore = embedded.SearchAnalyticsStore
	EventUsageStore      = embedded.EventUsageStore
	FeedbackStore        = embedded.FeedbackStore
	JourneyFunnelStore   = embedded.JourneyFunnelStore
	UserEraser           = embedded.UserEraser
	VisitorHashEraser    = embedded.VisitorHashEraser
)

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
	// AppID is this deployment's application identifier passed to inbox.New
	// when Inbox is nil and Pool is non-nil.
	AppID string
	// Keys lists the scope-bound API keys authorized to call the server.
	Keys []APIKey
	// QueryTokenIssuers optionally lists scope-bound asymmetric JWS/JWKS issuers
	// (ML-DSA-65 / EdDSA / ES256 / RS256, typ "discovery+jwt") permitted on
	// /v1/search, /v1/recommend, /v1/rankings, and /v1/similar only.
	QueryTokenIssuers []querytoken.IssuerConfig
	// QueryTokenKeys optionally lists scope-bound HMAC-SHA256 signing keys for
	// legacy frontend query tokens (uiqt_...) permitted on /v1/search,
	// /v1/recommend, /v1/rankings, and /v1/similar only.
	QueryTokenKeys []querytoken.SigningKey

	// Optional explicit store wiring (for custom implementations or unit tests).
	Profiles       ProfileStore
	Behavior       BehaviorStore
	Catalog        catalog.Store
	Intelligence   recommend.Engine
	DiscoveryCache recommend.CacheConfig
	Feedback       FeedbackStore
	JourneyFunnel  JourneyFunnelStore
	Polls          polls.Store
	PollsAdmin     polls.AdminStore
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

// engineBehaviorAdapter routes BehaviorStore.Record / RecordBatch calls (such
// as from serverOpenRailsSink in webhooks.go) through *embedded.Engine so
// webhook-ingested commerce events hit ClickHouse ActivityWriter, EventRegistry,
// and ReadingStateExtractor identically to POST /v1/events.
type engineBehaviorAdapter struct {
	engine *embedded.Engine
}

func (a *engineBehaviorAdapter) Record(ctx context.Context, in behavior.EventInput) (behavior.Event, error) {
	res, err := a.engine.RecordEventsWithIngestCheck(ctx, in.Scope, []behavior.EventInput{in}, false)
	if err != nil {
		return behavior.Event{}, err
	}
	if len(res.Events) == 0 {
		return behavior.Event{}, behavior.ErrInvalid
	}
	return res.Events[0], nil
}

func (a *engineBehaviorAdapter) RecordBatch(ctx context.Context, inputs []behavior.EventInput) ([]behavior.Event, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	res, err := a.engine.RecordEventsWithIngestCheck(ctx, inputs[0].Scope, inputs, false)
	if err != nil {
		return nil, err
	}
	return res.Events, nil
}

func (a *engineBehaviorAdapter) Identify(ctx context.Context, scope, userID, visitorToken string) (int64, error) {
	return a.engine.Scope(scope).Identify(ctx, visitorToken, userID)
}

func (a *engineBehaviorAdapter) ListByUser(ctx context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error) {
	if b := a.engine.Behavior(); b != nil {
		return b.ListByUser(ctx, scope, userID, opts)
	}
	return nil, embedded.ErrNotConfigured
}

func (a *engineBehaviorAdapter) ListEventsPage(ctx context.Context, scope string, opts behavior.ListEventsOptions) (behavior.EventPage, error) {
	return a.engine.Scope(scope).ListEvents(ctx, opts)
}

func (a *engineBehaviorAdapter) RecentSubjects(ctx context.Context, scope, userID, system string, kinds []behavior.Kind, limit int) ([]behavior.RecentSubject, error) {
	if b := a.engine.Behavior(); b != nil {
		return b.RecentSubjects(ctx, scope, userID, system, kinds, limit)
	}
	return nil, embedded.ErrNotConfigured
}

// Server serves the standalone User Intelligence HTTP API by adapting HTTP
// authentication, authorization, and Standard Webhooks onto *embedded.Engine.
type Server struct {
	engine            *embedded.Engine
	keys              []compiledKey
	queryVerifier     *querytoken.Verifier
	profiles          ProfileStore  // retained for webhooks.go
	behavior          BehaviorStore // engine-backed adapter retained for webhooks.go
	openrailsWebhooks []compiledWebhookScope
	authkitWebhooks   []compiledWebhookScope
	webhookMaxSkew    time.Duration
	log               *slog.Logger
	maxBodyBytes      int64
	now               func() time.Time
	mux               *http.ServeMux
}

// New constructs a standalone User Intelligence HTTP Server backed by
// *embedded.Engine. When cfg.Pool is non-nil, any omitted subsystem stores are
// automatically initialized against cfg.Pool and cfg.Schema (default "crm").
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

	var deliv embedded.DeliverabilityStore
	if cfg.Deliverability != nil {
		deliv = &serverDeliverabilityAdapter{store: cfg.Deliverability}
	}

	stores := embedded.Stores{
		Profiles:             cfg.Profiles,
		Behavior:             cfg.Behavior,
		Catalog:              cfg.Catalog,
		Feedback:             cfg.Feedback,
		JourneyFunnel:        cfg.JourneyFunnel,
		Polls:                cfg.Polls,
		PollsAdmin:           cfg.PollsAdmin,
		Recommend:            cfg.Intelligence,
		Inbox:                cfg.Inbox,
		Outbox:               cfg.Outbox,
		Deliverability:       deliv,
		Outreach:             cfg.Outreach,
		ProfileMerger:        cfg.ProfileMerger,
		EventSchema:          cfg.EventSchema,
		EventRegistry:        cfg.EventRegistry,
		ActivityWriter:       cfg.ActivityWriter,
		ActivityEraser:       cfg.ActivityEraser,
		ActivityEvents:       cfg.ActivityEvents,
		ActivityForget:       cfg.ActivityForget,
		ReadingStateStore:    cfg.ReadingStateStore,
		ReadingStateSink:     cfg.ReadingStateSink,
		ReadingState:         cfg.ReadingState,
		WebhookDispatcher:    cfg.WebhookDispatcher,
		ReadingStateWebhooks: cfg.ReadingStateWebhooks,
	}

	var eng *embedded.Engine
	if cfg.Pool != nil {
		eng, err = embedded.NewWithPool(
			embedded.Config{
				Schema:               cfg.Schema,
				AppID:                cfg.AppID,
				Logger:               log,
				Now:                  now,
				Recommender:          cfg.Intelligence,
				DiscoveryCache:       cfg.DiscoveryCache,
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
			},
			embedded.Deps{
				Postgres:     cfg.Pool,
				PostgresRead: cfg.ReadPool,
				Inbox:        cfg.Inbox,
				Outbox:       cfg.Outbox,
			},
			stores,
		)
	} else {
		eng, err = embedded.NewWithStores(
			stores,
			embedded.WithLogger(log),
			embedded.WithNow(now),
			embedded.WithDiscoveryCache(cfg.DiscoveryCache),
		)
	}
	if err != nil {
		return nil, err
	}

	var webhookBehavior BehaviorStore
	if eng.Behavior() != nil || eng.ActivityWriter() != nil {
		webhookBehavior = &engineBehaviorAdapter{engine: eng}
	}

	s := &Server{
		engine:            eng,
		keys:              compiled,
		queryVerifier:     queryVerifier,
		profiles:          eng.Profiles(),
		behavior:          webhookBehavior,
		openrailsWebhooks: orWebhooks,
		authkitWebhooks:   akWebhooks,
		webhookMaxSkew:    cfg.WebhookMaxSkew,
		log:               log,
		maxBodyBytes:      maxBody,
		now:               now,
	}
	s.buildMux()
	return s, nil
}

// Engine returns the underlying *embedded.Engine backing this HTTP server.
func (s *Server) Engine() *embedded.Engine {
	return s.engine
}

// ServeHTTP dispatches HTTP requests to the standalone User Intelligence API.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

// Start launches any configured background activity writer and reading_state
// extractor loops. Idempotent.
func (s *Server) Start() {
	if aw := s.engine.ActivityWriter(); aw != nil {
		aw.Start()
	}
	if rs := s.engine.ReadingState(); rs != nil {
		rs.Start()
	}
}

// Close stops and drains any configured reading_state extractor, activity
// writer, and outbound reading_state webhooks within ctx.
func (s *Server) Close(ctx context.Context) error {
	return s.engine.Close(ctx)
}

// ReadingState returns the server's configured ReadingStateExtractor, if any.
func (s *Server) ReadingState() *activity.ReadingStateExtractor {
	return s.engine.ReadingState()
}

// ReadingStateStore returns the server's configured ReadingStateStore, if any.
func (s *Server) ReadingStateStore() activity.ReadingStateStore {
	return s.engine.ReadingStateStore()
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

	// Catalog metadata sync and discovery reads (rankings, recommend, search, similar).
	mux.Handle("GET /v1/catalog/items/ids", s.guard(s.handleListCatalogIDs, RoleService, RoleAdmin))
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

	// Operator funnel evaluation.
	mux.Handle("POST /v1/funnels/evaluate", s.guard(s.handleEvaluateFunnel, RoleService, RoleAdmin))

	// Flattened polls routes (customer + operator management).
	mux.Handle("GET /v1/polls", s.guard(s.handleListPolls, RoleService, RoleIngest, RoleAdmin))
	mux.Handle("POST /v1/polls", s.guard(s.handleCreatePoll, RoleAdmin, RoleService))
	mux.Handle("GET /v1/polls/{id}", s.guard(s.handleGetPoll, RoleService, RoleIngest, RoleAdmin))
	mux.Handle("POST /v1/polls/{id}/vote", s.guard(s.handleVotePoll, RoleService, RoleIngest))
	mux.Handle("POST /v1/polls/{id}/close", s.guard(s.handleClosePoll, RoleAdmin, RoleService))

	// Inbox (customer routes, RoleService with required X-UI-User-Id).
	if inb := s.engine.Inbox(); inb != nil {
		ih := http.StripPrefix("/v1/inbox", inb.Handler(inboxIdentify))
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
	if out := s.engine.Outbox(); out != nil {
		oh := http.StripPrefix("/v1/outreach", out.AnalyticsHandler(outboxIdentify, outbox.WithAnalyticsLogger(s.log)))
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

	// Deliverability, outreach, segments, and reading_state routes.
	s.registerDeliverabilityRoutes(mux)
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
		w.Header().Set(HeaderBoundScope, key.scope)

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

func (s *Server) guardDiscovery(endpoint string, next discoveryHandler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tok, hasTok := bearerToken(r)
		if parsed, isQT := querytoken.ParseToken(tok); hasTok && isQT {
			if s.queryVerifier == nil {
				replyError(w, http.StatusUnauthorized, CodeUnauthenticated, "query tokens are not configured")
				return
			}
			claims, err := s.queryVerifier.VerifyParsedContext(r.Context(), parsed)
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
	if err := s.engine.Ready(r.Context()); err != nil {
		s.log.ErrorContext(r.Context(), "server: readiness ping failed", "error", err)
		replyError(w, http.StatusServiceUnavailable, CodeNotReady, "database unavailable")
		return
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
	if s.engine.Profiles() == nil {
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

	p, err := s.engine.UpsertProfileInput(r.Context(), key.scope, userID, profiles.UpsertInput{
		Traits:   req.Traits,
		Billing:  req.Billing,
		Consent:  req.Consent,
		Timezone: req.Timezone,
	})
	if err != nil {
		if errors.Is(err, embedded.ErrNotConfigured) {
			s.handleNotConfigured("profiles_timezone")(w, r, key)
			return
		}
		s.failProfiles(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) handleGetProfile(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Profiles() == nil {
		s.handleNotConfigured("profiles")(w, r, key)
		return
	}
	userID, err := profiles.ValidateUserID(r.PathValue("user_id"))
	if err != nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, err.Error())
		return
	}
	p, err := s.engine.Scope(key.scope).GetProfile(r.Context(), userID)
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

// eraseUser delegates GDPR erasure to *embedded.Engine (used by DELETE
// /v1/profiles/{user_id} and AuthKit webhooks in webhooks.go).
func (s *Server) eraseUser(ctx context.Context, scope, userID, email, phone, discordUserID string) error {
	var opts []client.EraseOption
	if email != "" {
		opts = append(opts, client.WithEraseEmail(email))
	}
	if phone != "" {
		opts = append(opts, client.WithErasePhone(phone))
	}
	if discordUserID != "" {
		opts = append(opts, client.WithEraseDiscordUserID(discordUserID))
	}
	return s.engine.Scope(scope).EraseUser(ctx, userID, opts...)
}

func (s *Server) failProfiles(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, embedded.ErrNotConfigured):
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "profiles subsystem is not configured")
	case errors.Is(err, profiles.ErrNotFound):
		replyError(w, http.StatusNotFound, CodeNotFound, err.Error())
	case errors.Is(err, profiles.ErrErased), errors.Is(err, notify.ErrRecipientErased):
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

// handleRecordEvents handles both single-event and batch {"events":[...]}
// payloads through one unified slice pipeline delegated to *embedded.Engine.
func (s *Server) handleRecordEvents(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Behavior() == nil && s.engine.ActivityWriter() == nil {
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

	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil || probe == nil {
		replyError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON request body")
		return
	}

	var (
		payloads []behaviorEventPayload
		isBatch  bool
	)
	if _, ok := probe["events"]; ok {
		isBatch = true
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
		payloads = batchReq.Events
	} else {
		var singleReq behaviorEventPayload
		if !decodeStrictJSON(w, raw, &singleReq) {
			return
		}
		payloads = []behaviorEventPayload{singleReq}
	}

	// Apply HTTP-layer RoleIngest constraints and construct EventInput slice.
	inputs := make([]behavior.EventInput, 0, len(payloads))
	origIndices := make([]int, 0, len(payloads))
	rejected := []client.BatchRejection{}
	for i, p := range payloads {
		userID := strings.TrimSpace(p.UserID)
		signedIn := p.SignedIn
		skipLinkResolve := false
		if key.role == RoleIngest {
			if userID != "" && userID != headerUserID {
				rejected = append(rejected, client.BatchRejection{
					Index:   i,
					Code:    CodeForbidden,
					Message: "ingest key may not specify arbitrary user_id in body",
				})
				continue
			}
			if strings.TrimSpace(p.CheckoutSessionID) != "" {
				rejected = append(rejected, client.BatchRejection{
					Index:   i,
					Code:    CodeInvalidRequest,
					Message: "checkout_session_id is server-only",
				})
				continue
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
		inputs = append(inputs, behavior.EventInput{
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
		})
		origIndices = append(origIndices, i)
	}

	var stored []behavior.Event
	if len(inputs) > 0 {
		res, err := s.engine.RecordEventsWithIngestCheck(r.Context(), key.scope, inputs, key.role == RoleIngest)
		for _, rej := range res.Rejected {
			if rej.Index >= 0 && rej.Index < len(origIndices) {
				rej.Index = origIndices[rej.Index]
			}
			rejected = append(rejected, rej)
		}
		if err != nil && len(res.Rejected) == 0 {
			if errors.Is(err, embedded.ErrNotConfigured) {
				s.handleNotConfigured("behavior")(w, r, key)
				return
			}
			s.failBehavior(w, r, err)
			return
		}
		stored = res.Events
	}

	sort.Slice(rejected, func(i, j int) bool { return rejected[i].Index < rejected[j].Index })

	if len(stored) == 0 {
		if !isBatch && len(rejected) > 0 {
			status := http.StatusBadRequest
			if rejected[0].Code == CodeForbidden {
				status = http.StatusForbidden
			}
			replyBatchAllRejectedStatus(w, status, rejected[0].Code, rejected[0].Message, rejected)
			return
		}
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

	if !isBatch {
		ev := stored[0]
		writeJSON(w, http.StatusAccepted, map[string]any{
			"accepted":    1,
			"rejected":    []client.BatchRejection{},
			"id":          ev.ID,
			"occurred_at": ev.OccurredAt,
			"events":      stored,
		})
		return
	}

	writeJSON(w, http.StatusAccepted, client.EventBatchResult{
		Accepted: len(stored),
		Rejected: rejected,
		Events:   stored,
	})
}

type behaviorIdentifyPayload struct {
	UserID      string `json:"user_id,omitempty"`
	AnonymousID string `json:"anonymous_id,omitempty"`
}

func (s *Server) handleIdentify(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Behavior() == nil {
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

	backfilled, err := s.engine.Scope(key.scope).Identify(r.Context(), anonID, userID)
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int64{"backfilled": backfilled})
}

func (s *Server) handleGetEventSchema(w http.ResponseWriter, r *http.Request, key compiledKey) {
	spec, err := s.engine.Scope(key.scope).GetEventSchema(r.Context())
	if err != nil {
		if errors.Is(err, embedded.ErrNotConfigured) {
			s.handleNotConfigured("event_schema")(w, r, key)
			return
		}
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
	if s.engine.EventRegistry() == nil {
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
	spec, err := s.engine.Scope(key.scope).RegisterEventSchema(r.Context(), req.Rules...)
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
	if s.engine.EventRegistry() == nil {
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
	saved, err := s.engine.Scope(key.scope).PutEventSchema(r.Context(), spec)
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
	if s.engine.Behavior() == nil && s.engine.ActivityEvents() == nil {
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

	page, err := s.engine.Scope(key.scope).ListEvents(r.Context(), opts)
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
	if s.engine.Behavior() == nil && s.engine.ActivityEvents() == nil {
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

	summary, err := s.engine.Scope(key.scope).ProfileSummary(r.Context(), userID, client.ProfileSummaryOptions{
		SubjectSystem: system,
		Events:        kinds,
		Limit:         limit,
	})
	if err != nil {
		s.failBehavior(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, summary)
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
	if s.engine.ActivityEvents() == nil {
		if sa, ok := s.engine.Behavior().(SearchAnalyticsStore); !ok || sa == nil {
			s.handleNotConfigured("search_analytics")(w, r, key)
			return
		}
	}
	opts, ok := parseSearchAnalyticsOptions(w, r)
	if !ok {
		return
	}
	items, err := s.engine.Scope(key.scope).SearchNoResults(r.Context(), opts)
	if err != nil {
		if errors.Is(err, embedded.ErrNotConfigured) {
			s.handleNotConfigured("search_analytics")(w, r, key)
			return
		}
		s.failBehavior(w, r, err)
		return
	}
	if items == nil {
		items = []behavior.NoResultQuery{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

func (s *Server) handleSearchAnalytics(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.ActivityEvents() == nil {
		if sa, ok := s.engine.Behavior().(SearchAnalyticsStore); !ok || sa == nil {
			s.handleNotConfigured("search_analytics")(w, r, key)
			return
		}
	}
	opts, ok := parseSearchAnalyticsOptions(w, r)
	if !ok {
		return
	}
	summary, err := s.engine.Scope(key.scope).SearchAnalytics(r.Context(), opts)
	if err != nil {
		if errors.Is(err, embedded.ErrNotConfigured) {
			s.handleNotConfigured("search_analytics")(w, r, key)
			return
		}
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
	if s.engine.ActivityEvents() == nil {
		if eu, ok := s.engine.Behavior().(EventUsageStore); !ok || eu == nil {
			s.handleNotConfigured("event_usage")(w, r, key)
			return
		}
	}
	opts, ok := parseEventUsageOptions(w, r)
	if !ok {
		return
	}
	summary, err := s.engine.Scope(key.scope).EventUsage(r.Context(), opts)
	if err != nil {
		if errors.Is(err, embedded.ErrNotConfigured) {
			s.handleNotConfigured("event_usage")(w, r, key)
			return
		}
		s.failBehavior(w, r, err)
		return
	}
	if summary.ByKind == nil {
		summary.ByKind = []behavior.EventKindCount{}
	}
	if summary.BySurface == nil {
		summary.BySurface = []behavior.EventSurfaceCount{}
	}
	if summary.Daily == nil {
		summary.Daily = []behavior.EventUsageBucket{}
	}
	writeJSON(w, http.StatusOK, summary)
}

func (s *Server) failBehavior(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, embedded.ErrNotConfigured) {
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "behavior subsystem is not configured")
		return
	}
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
	if s.engine.Feedback() == nil {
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
	ans, err := s.engine.Scope(key.scope).RecordFeedback(r.Context(), feedback.Input{
		ID:         req.ID,
		CustomerID: userID,
		Prompt:     req.Prompt,
		Subject:    req.Subject,
		Text:       req.Text,
		Producer:   strings.TrimSpace(req.Producer),
		CreatedAt:  req.CreatedAt,
	})
	if err != nil {
		s.failFeedback(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, ans)
}

func (s *Server) handleListFeedback(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Feedback() == nil {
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

	page, err := s.engine.Scope(key.scope).ListFeedback(r.Context(), opts)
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
	case errors.Is(err, embedded.ErrNotConfigured):
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "feedback subsystem is not configured")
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

func (s *Server) handleEvaluateFunnel(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.JourneyFunnel() == nil && s.engine.ActivityEvents() == nil {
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
	res, err := s.engine.Scope(key.scope).EvaluateFunnel(r.Context(), params)
	if err != nil {
		switch {
		case errors.Is(err, embedded.ErrNotConfigured):
			s.handleNotConfigured("journey_funnels")(w, r, key)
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
	if s.engine.Polls() == nil {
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

	var pollOpts []client.PollListOption
	if lang := q.Get("language"); lang != "" {
		pollOpts = append(pollOpts, client.WithPollLanguage(lang))
	}
	if subj != nil {
		pollOpts = append(pollOpts, client.WithPollSubject(*subj))
	}
	if includeClosed {
		pollOpts = append(pollOpts, client.WithPollIncludeClosed(true))
	}
	if includeInactive {
		pollOpts = append(pollOpts, client.WithPollIncludeInactive(true))
	}
	if limit > 0 {
		pollOpts = append(pollOpts, client.WithPollLimit(limit))
	}
	if cur := strings.TrimSpace(q.Get("cursor")); cur != "" {
		pollOpts = append(pollOpts, client.WithPollCursor(cur))
	}

	page, err := s.engine.Scope(key.scope).ListPolls(r.Context(), viewer, pollOpts...)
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
	pollsStore := s.engine.Polls()
	if pollsStore == nil {
		s.handleNotConfigured("polls")(w, r, key)
		return
	}
	viewer, ok := s.pollViewerRef(w, r)
	if !ok {
		return
	}
	var (
		q   polls.Question
		err error
	)
	if key.role == RoleAdmin {
		q, err = pollsStore.GetQuestion(r.Context(), key.scope, r.PathValue("id"), viewer)
	} else {
		q, err = s.engine.Scope(key.scope).GetPoll(r.Context(), r.PathValue("id"), viewer)
	}
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

type votePollPayload struct {
	OptionIDs   []string `json:"option_ids"`
	OptionID    string   `json:"option_id"`
	AnonymousID string   `json:"anonymous_id"`
}

func (s *Server) handleVotePoll(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Polls() == nil {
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
	var viewer polls.ViewerRef
	if uid != "" {
		viewer.UserID = uid
	} else {
		anonID := strings.TrimSpace(req.AnonymousID)
		if anonID == "" {
			anonID = s.pollAnonymousID(r)
		}
		if anonID == "" {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "vote requires authenticated user or anonymous_id")
			return
		}
		viewer.AnonymousID = anonID
	}

	q, err := s.engine.Scope(key.scope).VotePoll(r.Context(), r.PathValue("id"), optionIDs, viewer)
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

func (s *Server) handleCreatePoll(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.PollsAdmin() == nil {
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
	q, err := s.engine.Scope(key.scope).CreatePoll(r.Context(), in)
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, q)
}

func (s *Server) handleClosePoll(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.PollsAdmin() == nil {
		s.handleNotConfigured("polls_admin")(w, r, key)
		return
	}
	q, err := s.engine.Scope(key.scope).ClosePoll(r.Context(), r.PathValue("id"))
	if err != nil {
		s.failPolls(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, q)
}

func (s *Server) failPolls(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, embedded.ErrNotConfigured):
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "polls subsystem is not configured")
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
	if s.engine.Catalog() == nil {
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
	res, err := s.engine.Scope(key.scope).UpsertCatalogItems(r.Context(), req.Items...)
	if err != nil {
		if len(res.Rejected) > 0 {
			replyBatchAllRejected(w, CodeInvalidRequest, "all items in batch were rejected", res.Rejected)
			return
		}
		s.failCatalog(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleDeleteCatalogItems(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Catalog() == nil {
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
	res, err := s.engine.Scope(key.scope).DeleteCatalogItems(r.Context(), req.Refs...)
	if err != nil {
		if len(res.Rejected) > 0 {
			replyBatchAllRejected(w, CodeInvalidRequest, "all refs in batch were rejected", res.Rejected)
			return
		}
		s.failCatalog(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleDeleteCatalogItem(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Catalog() == nil {
		s.handleNotConfigured("catalog")(w, r, key)
		return
	}
	err := s.engine.Scope(key.scope).DeleteCatalogItem(r.Context(), catalog.DeleteRef{
		System: r.PathValue("system"),
		Type:   r.PathValue("type"),
		ID:     r.PathValue("id"),
	})
	if err != nil {
		s.failCatalog(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleUnpublishCatalogItems(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Catalog() == nil {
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
	res, err := s.engine.Scope(key.scope).UnpublishCatalogItems(r.Context(), req.Refs...)
	if err != nil {
		if len(res.Rejected) > 0 {
			replyBatchAllRejected(w, CodeInvalidRequest, "all refs in batch were rejected", res.Rejected)
			return
		}
		s.failCatalog(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleUnpublishCatalogItem(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Catalog() == nil {
		s.handleNotConfigured("catalog")(w, r, key)
		return
	}
	err := s.engine.Scope(key.scope).UnpublishCatalogItem(r.Context(), catalog.DeleteRef{
		System: r.PathValue("system"),
		Type:   r.PathValue("type"),
		ID:     r.PathValue("id"),
	})
	if err != nil {
		s.failCatalog(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListCatalogIDs(w http.ResponseWriter, r *http.Request, key compiledKey) {
	if s.engine.Catalog() == nil {
		s.handleNotConfigured("catalog")(w, r, key)
		return
	}
	q := r.URL.Query()
	req := catalog.ListCatalogIDsQuery{
		System:   strings.TrimSpace(q.Get("system")),
		ItemType: strings.TrimSpace(q.Get("item_type")),
		AfterID:  strings.TrimSpace(q.Get("after_id")),
	}
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > catalog.MaxListCatalogIDsLimit {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "limit must be 1-"+strconv.Itoa(catalog.MaxListCatalogIDsLimit))
			return
		}
		req.Limit = n
	}
	if raw := strings.TrimSpace(q.Get("include_unpublished")); raw != "" {
		b, err := strconv.ParseBool(raw)
		if err != nil {
			replyError(w, http.StatusBadRequest, CodeInvalidRequest, "include_unpublished must be true or false")
			return
		}
		req.IncludeUnpublished = b
	}
	res, err := s.engine.Scope(key.scope).ListCatalogIDs(r.Context(), req)
	if err != nil {
		s.failCatalog(w, r, err)
		return
	}
	if res.IDs == nil {
		res.IDs = []string{}
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleRankings(w http.ResponseWriter, r *http.Request, auth discoveryAuth) {
	if s.engine.Recommend() == nil {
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
	res, err := s.engine.Scope(auth.scope).Rankings(r.Context(), req)
	if err != nil {
		s.failRecommend(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleRecommend(w http.ResponseWriter, r *http.Request, auth discoveryAuth) {
	if s.engine.Recommend() == nil {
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
	res, err := s.engine.Scope(auth.scope).Recommend(r.Context(), req)
	if err != nil {
		s.failRecommend(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSearch(w http.ResponseWriter, r *http.Request, auth discoveryAuth) {
	if s.engine.Recommend() == nil {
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
	res, err := s.engine.Scope(auth.scope).Search(r.Context(), req)
	if err != nil {
		s.failRecommend(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleSimilar(w http.ResponseWriter, r *http.Request, auth discoveryAuth) {
	if s.engine.Recommend() == nil {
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
	res, err := s.engine.Scope(auth.scope).Similar(r.Context(), req)
	if err != nil {
		s.failRecommend(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) failCatalog(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, embedded.ErrNotConfigured):
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "catalog subsystem is not configured")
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
	case errors.Is(err, embedded.ErrNotConfigured):
		replyError(w, http.StatusNotImplemented, CodeNotConfigured, "intelligence subsystem is not configured")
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
