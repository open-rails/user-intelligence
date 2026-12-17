// Package embedded provides an in-process User Intelligence engine mirroring
// OpenRails' embedded architecture. Callers construct one *Engine against a
// host-owned PostgreSQL pool (New) or custom/in-memory stores (NewWithStores),
// then obtain cheap, concurrency-safe *client.Client handles via Engine.Scope.
//
// Operations on Engine.Scope(scope) execute directly in-process with zero HTTP,
// zero JSON, and zero network hops, exposing the exact same *client.Client API
// as a remote standalone/SaaS User Intelligence server.
package embedded

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	userintelligence "github.com/open-rails/user-intelligence"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	"github.com/open-rails/user-intelligence/catalog"
	catalogpg "github.com/open-rails/user-intelligence/catalog/postgres"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/feedback"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/journey"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
	"github.com/open-rails/user-intelligence/notify"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	pollspg "github.com/open-rails/user-intelligence/polls/postgres"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
	"github.com/open-rails/user-intelligence/recommend"
	"github.com/open-rails/user-intelligence/webhook"
)

// ErrNotConfigured indicates a subsystem store was not configured on this Engine.
var ErrNotConfigured = errors.New("embedded: subsystem not configured")

// ProfileStore is the persistence interface for customer profiles.
// *profiles/postgres.Store implements ProfileStore directly.
type ProfileStore interface {
	Get(ctx context.Context, scope, userID string) (profiles.Profile, error)
	Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error)
	UpsertTraits(ctx context.Context, scope, userID string, traits map[string]any) (profiles.Profile, error)
	UpdateBilling(ctx context.Context, scope, userID string, b profiles.Billing) (profiles.Profile, error)
	SetConsent(ctx context.Context, scope, userID string, c profiles.Consent) (profiles.Profile, error)
}

// ProfileUpserter is implemented by every ProfileStore backend (including
// *profiles/postgres.Store) that atomically upserts traits, billing, consent,
// and timezone in a single database round trip.
type ProfileUpserter interface {
	Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error)
}

type userVisitorLinkSetter interface {
	SetUserVisitorLinkLister(fn func(ctx context.Context, scope, userID string) ([]activity.Link, error))
}

func wireRecommenderUserLinks(rec recommend.Engine, beh any) {
	if rec == nil || beh == nil {
		return
	}
	setter, ok := rec.(userVisitorLinkSetter)
	if !ok {
		return
	}
	if byUser, ok := beh.(activity.UserVisitorLinkLister); ok && byUser != nil {
		setter.SetUserVisitorLinkLister(byUser.ListVisitorLinksByUser)
	}
}

// BehaviorStore is the persistence interface for behavioral events.
// *behavior/postgres.Store implements BehaviorStore directly.
type BehaviorStore interface {
	Record(ctx context.Context, in behavior.EventInput) (behavior.Event, error)
	RecordBatch(ctx context.Context, inputs []behavior.EventInput) ([]behavior.Event, error)
	Identify(ctx context.Context, scope, userID, visitorToken string) (int64, error)
	ListByUser(ctx context.Context, scope, userID string, opts behavior.ListOptions) ([]behavior.Event, error)
	ListEventsPage(ctx context.Context, scope string, opts behavior.ListEventsOptions) (behavior.EventPage, error)
	RecentSubjects(ctx context.Context, scope, userID, system string, kinds []behavior.Kind, limit int) ([]behavior.RecentSubject, error)
}

// FeedbackStore is the multi-scope persistence interface for customer feedback.
type FeedbackStore interface {
	Record(ctx context.Context, scope string, in feedback.Input) (feedback.Answer, error)
	List(ctx context.Context, scope string, opts feedback.ListOptions) (feedback.Page, error)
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

// JourneyFunnelStore is the optional funnel evaluation interface.
// *journey/postgres.Store implements JourneyFunnelStore directly.
type JourneyFunnelStore interface {
	EvaluateFunnel(ctx context.Context, p journey.EvaluateFunnelParams) (journey.EvaluatedFunnel, error)
}

// UserEraser is an optional non-transactional erasure hook invoked by
// Scope(scope).EraseUser when the Engine was constructed via NewWithStores
// without a PostgreSQL pool.
type UserEraser interface {
	EraseUser(ctx context.Context, scope, userID string) error
}

// VisitorHashEraser is an optional extension of UserEraser for non-pool stores
// that can return erased 32-byte visitor hashes so ActivityEraser erases both
// account and anonymous ClickHouse subjects.
type VisitorHashEraser interface {
	EraseUserReturningHashes(ctx context.Context, scope, userID string) ([][]byte, error)
}

// Config configures an embedded User Intelligence Engine backed by PostgreSQL.
type Config struct {
	// Schema is the PostgreSQL schema containing User Intelligence tables;
	// defaults to userintelligence.DefaultSchema ("crm").
	Schema string
	// AppID is this deployment's application identifier passed to inbox.New
	// when Deps.Inbox is nil.
	AppID string
	// SkipMigrations skips running DDL migrations at startup and instead
	// performs a read-only schema validation via userintelligence.Validate.
	SkipMigrations bool
	// Logger records background pruner errors; nil uses slog.Default().
	Logger *slog.Logger
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
	// Recommender overrides the default recommend.NewBaseline intelligence engine.
	Recommender recommend.Engine
	// DiscoveryCache configures bounded short-TTL singleflight caching for
	// anonymous/global discovery reads (Rankings, cold-start Recommend, Search,
	// and Similar). Zero uses sensible production defaults (45s Rankings /
	// cold-start Recommend / Similar, 30s Search, 2048 max entries); set
	// Disabled: true or negative TTLs to disable caching.
	DiscoveryCache recommend.CacheConfig
	// EventSchema optionally supplies a default declarative *behavior.Schema
	// template used for event validation, ClickHouse mapping, and Baseline
	// recommendation scoring. Nil uses behavior.DefaultSchema().
	EventSchema *behavior.Schema
	// EventRegistry optionally supplies a per-scope *behavior.SchemaRegistry.
	// When nil, New automatically initializes one backed by Postgres
	// behavior_event_schemas and seeded from EventSchema.
	EventRegistry *behavior.SchemaRegistry
	// ActivityWriter optionally routes 100% of behavioral, funnel, commerce,
	// and custom events directly to ClickHouse (eliminating Postgres
	// behavior_events writes).
	ActivityWriter activity.Writer
	// ActivityEraser optionally records fail-closed GDPR subject erasures in
	// ClickHouse alongside PostgreSQL erasure.
	ActivityEraser activity.Eraser
	// ActivityEvents optionally supplies a ClickHouse EventQueryStore for
	// unified event reads, funnels, search analytics, segment event filters,
	// and outbox abort/attribution queries. Automatically detected when nil
	// and ActivityEraser implements activity.EventQueryStore.
	ActivityEvents activity.EventQueryStore
	// ActivityForget optionally clears ClickHouse open/progress/hide rows when
	// reading_state is deleted or cleared. Automatically detected when nil and
	// ActivityEraser or ActivityEvents implements activity.ForgetStore.
	ActivityForget activity.ForgetStore
	// ReadingStateSink optionally receives collapsed signed-in reading_state
	// deltas in addition to User Intelligence's built-in Postgres reading_state
	// table (e.g. embedded ContentKit custom sink).
	ReadingStateSink activity.ReadingStateSink
	// ReadingState optionally supplies a pre-configured ReadingStateExtractor.
	// When nil, New automatically creates one backed by Postgres reading_state
	// plus any optional ReadingStateSink and ReadingStateWebhooks.
	ReadingState *activity.ReadingStateExtractor
	// WebhookDispatcher optionally delivers signed outbound webhook events
	// (e.g. reading_state.updated, reading_state.deleted).
	WebhookDispatcher *webhook.Dispatcher
	// ReadingStateWebhooks optionally configures per-scope outbound signed
	// webhook endpoints for reading_state.updated and reading_state.deleted.
	ReadingStateWebhooks []ReadingStateWebhookConfig
	// PruneInterval overrides the background pruner interval started by Start.
	PruneInterval time.Duration
}

// Deps supplies host-owned runtime dependencies to New.
type Deps struct {
	// Postgres is the host-owned primary read-write PostgreSQL pool (required).
	// The Engine never closes it. Migrations, schema validation, writes,
	// transactions, pruners, and post-write reads always use Postgres.
	Postgres *pgxpool.Pool
	// PostgresRead optionally supplies a host-owned read-only PostgreSQL
	// replica pool for pure read-only queries. When nil, reads fall back to
	// Postgres. The Engine never closes it.
	PostgresRead *pgxpool.Pool
	// Inbox optionally supplies a pre-configured Inbox instance.
	Inbox *inbox.Inbox
	// Outbox optionally supplies a pre-configured Outbox instance.
	Outbox *outbox.Outbox
}

// Stores configures NewWithStores for in-memory tests or custom persistence.
type Stores struct {
	Profiles             ProfileStore
	Behavior             BehaviorStore
	Catalog              catalog.Store
	Feedback             FeedbackStore
	JourneyFunnel        JourneyFunnelStore
	Polls                polls.Store
	PollsAdmin           polls.AdminStore
	Recommend            recommend.Engine
	Inbox                *inbox.Inbox
	Outbox               *outbox.Outbox
	Deliverability       DeliverabilityStore
	Outreach             OutreachDispatcher
	ProfileMerger        ProfileMerger
	Eraser               UserEraser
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
}

// Option configures NewWithStores.
type Option func(*Engine)

// WithLogger sets the Engine's structured logger.
func WithLogger(log *slog.Logger) Option {
	return func(e *Engine) {
		if log != nil {
			e.log = log
		}
	}
}

// WithNow overrides the Engine's clock (primarily for deterministic tests).
func WithNow(now func() time.Time) Option {
	return func(e *Engine) {
		if now != nil {
			e.now = now
		}
	}
}

// WithPruneInterval configures the background retention pruner interval.
func WithPruneInterval(d time.Duration) Option {
	return func(e *Engine) {
		if d > 0 {
			e.pruneEvery = d
		}
	}
}

// WithDiscoveryCache configures the Engine's bounded short-TTL singleflight
// cache for anonymous/global discovery reads.
func WithDiscoveryCache(cfg recommend.CacheConfig) Option {
	return func(e *Engine) {
		e.discoveryCacheCfg = cfg
	}
}

type pruner interface {
	RunPruner(ctx context.Context, interval time.Duration) error
}

// Engine hosts User Intelligence in-process against PostgreSQL or custom stores.
type Engine struct {
	pool     *pgxpool.Pool
	readPool *pgxpool.Pool
	schema   string
	log      *slog.Logger
	now      func() time.Time

	profiles          ProfileStore
	behavior          BehaviorStore
	catalog           catalog.Store
	feedback          FeedbackStore
	journeyFun        JourneyFunnelStore
	polls             polls.Store
	pollsAdmin        polls.AdminStore
	recommend         recommend.Engine
	discoveryCacheCfg recommend.CacheConfig
	discoveryCache    *recommend.CachedEngine
	inbox             *inbox.Inbox
	outbox            *outbox.Outbox
	deliverability    DeliverabilityStore
	outreach          OutreachDispatcher
	merger            ProfileMerger
	eraser            UserEraser
	eventSchema       *behavior.Schema
	eventRegistry     *behavior.SchemaRegistry
	activityWriter    activity.Writer
	activityEraser    activity.Eraser
	activityEvents    activity.EventQueryStore
	activityForget    activity.ForgetStore
	readingStateStore activity.ReadingStateStore
	readingState      *activity.ReadingStateExtractor
	rsWebhooks        *readingStateWebhookEmitter

	// Concrete Postgres handles used for atomic cross-subsystem erasure & pruning.
	pgProfiles *profilespg.Store
	pgBehavior *behaviorpg.Store
	pgJourney  *journeypg.Store
	pgPolls    *pollspg.Store

	pruneEvery time.Duration
	pruners    []pruner

	mu      sync.Mutex
	started bool
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// New constructs a PostgreSQL-backed embedded Engine. Unless cfg.SkipMigrations
// is true, it applies all User Intelligence schema chains via
// userintelligence.Migrate; when SkipMigrations is true it verifies them
// read-only via userintelligence.Validate.
func New(ctx context.Context, cfg Config, deps Deps) (*Engine, error) {
	if deps.Postgres == nil {
		return nil, errors.New("embedded: Deps.Postgres pool is required")
	}
	schema := strings.TrimSpace(cfg.Schema)
	if schema == "" {
		schema = userintelligence.DefaultSchema
	}
	if cfg.SkipMigrations {
		if err := userintelligence.Validate(ctx, deps.Postgres, schema); err != nil {
			return nil, fmt.Errorf("embedded: validate schema: %w", err)
		}
	} else {
		if err := userintelligence.Migrate(ctx, deps.Postgres, schema); err != nil {
			return nil, fmt.Errorf("embedded: migrate schema: %w", err)
		}
	}
	return newPostgresEngine(cfg, deps, Stores{})
}

// NewWithPool constructs a PostgreSQL-backed embedded Engine against an
// already-migrated pool without running migrations or schema validation,
// honoring any non-nil store overrides supplied in overrides.
func NewWithPool(cfg Config, deps Deps, overrides Stores) (*Engine, error) {
	if deps.Postgres == nil {
		return nil, errors.New("embedded: Deps.Postgres pool is required")
	}
	return newPostgresEngine(cfg, deps, overrides)
}

func newPostgresEngine(cfg Config, deps Deps, overrides Stores) (*Engine, error) {
	schema := strings.TrimSpace(cfg.Schema)
	if schema == "" {
		schema = userintelligence.DefaultSchema
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	readPool := deps.PostgresRead
	if readPool == nil {
		readPool = deps.Postgres
	}

	var outRef *outbox.Outbox
	onConsentTx := func(ctx context.Context, tx pgx.Tx, scope, userID string, c profiles.Consent) error {
		notifyStore, nerr := notifypg.New(deps.Postgres, notifypg.Config{Schema: schema, Scope: scope})
		if nerr != nil {
			return fmt.Errorf("embedded: init notify store for consent sync: %w", nerr)
		}
		if merr := notifyStore.SetMarketingTx(ctx, tx, userID, c.EmailMarketing); merr != nil {
			return merr
		}
		if outRef != nil {
			if c.EmailMarketing {
				if _, lerr := outRef.LiftSuppressionTx(ctx, tx, scope, outbox.ChannelEmail, userID, "", outbox.ReasonUnsubscribe); lerr != nil {
					return lerr
				}
			}
			if c.DiscordDM {
				if _, lerr := outRef.LiftSuppressionTx(ctx, tx, scope, outbox.ChannelDiscordDM, userID, "", outbox.ReasonDiscordDMClosed); lerr != nil {
					return lerr
				}
			}
		}
		return nil
	}

	var (
		behStore BehaviorStore = overrides.Behavior
		behPG    *behaviorpg.Store
		err      error
	)
	if behStore == nil {
		behPG, err = behaviorpg.New(deps.Postgres, behaviorpg.Config{Schema: schema, ReadPool: readPool, Logger: log, Now: now})
		if err != nil {
			return nil, fmt.Errorf("embedded: init behavior store: %w", err)
		}
		behStore = behPG
	} else if st, ok := behStore.(*behaviorpg.Store); ok {
		behPG = st
	}

	actEvents := cfg.ActivityEvents
	if actEvents == nil {
		actEvents = overrides.ActivityEvents
	}
	actEraser := cfg.ActivityEraser
	if actEraser == nil {
		actEraser = overrides.ActivityEraser
	}
	if actEvents == nil {
		if eq, ok := actEraser.(activity.EventQueryStore); ok {
			actEvents = eq
		}
	}
	actForget := cfg.ActivityForget
	if actForget == nil {
		actForget = overrides.ActivityForget
	}
	if actForget == nil {
		if fs, ok := actEraser.(activity.ForgetStore); ok {
			actForget = fs
		} else if fs, ok := actEvents.(activity.ForgetStore); ok {
			actForget = fs
		}
	}
	rsWebhooksCfg := cfg.ReadingStateWebhooks
	if len(rsWebhooksCfg) == 0 {
		rsWebhooksCfg = overrides.ReadingStateWebhooks
	}
	whDispatcher := cfg.WebhookDispatcher
	if whDispatcher == nil {
		whDispatcher = overrides.WebhookDispatcher
	}
	rsEmitter, err := newReadingStateWebhookEmitter(rsWebhooksCfg, whDispatcher, log, now)
	if err != nil {
		return nil, err
	}

	var segResolver profilespg.SegmentEventResolver
	var abortEvents outbox.AbortEventChecker
	var attrQuery outbox.AttributionQuery
	if actEvents != nil {
		var lister activity.VisitorLinkLister
		if l, ok := behStore.(activity.VisitorLinkLister); ok && l != nil {
			lister = l
		} else if behPG != nil {
			lister = behPG
		}
		segResolver = newActivitySegmentResolver(actEvents, lister)
		abortEvents = newActivityAbortChecker(actEvents, lister)
		attrQuery = newActivityAttributionQuery(actEvents, lister)
	}

	var (
		profStore ProfileStore = overrides.Profiles
		profPG    *profilespg.Store
	)
	if profStore == nil {
		profPG, err = profilespg.New(deps.Postgres, profilespg.Config{
			Schema:        schema,
			ReadPool:      readPool,
			Now:           now,
			OnConsentTx:   onConsentTx,
			EventResolver: segResolver,
		})
		if err != nil {
			return nil, fmt.Errorf("embedded: init profiles store: %w", err)
		}
		profStore = profPG
	} else if st, ok := profStore.(*profilespg.Store); ok {
		profPG = st
	}

	catStore := overrides.Catalog
	if catStore == nil {
		catPG, cerr := catalogpg.New(deps.Postgres, catalogpg.Config{Schema: schema, ReadPool: readPool, Now: now})
		if cerr != nil {
			return nil, fmt.Errorf("embedded: init catalog store: %w", cerr)
		}
		catStore = catPG
	}

	var (
		jrnStore JourneyFunnelStore = overrides.JourneyFunnel
		jrnPG    *journeypg.Store
	)
	if jrnStore == nil {
		jrnPG, err = journeypg.New(deps.Postgres, journeypg.Config{Schema: schema, ReadPool: readPool, Logger: log, Now: now})
		if err != nil {
			return nil, fmt.Errorf("embedded: init journey store: %w", err)
		}
		jrnStore = jrnPG
	} else if st, ok := jrnStore.(*journeypg.Store); ok {
		jrnPG = st
	}

	var (
		pollsStore polls.Store      = overrides.Polls
		pollsAdmin polls.AdminStore = overrides.PollsAdmin
		pollsPG    *pollspg.Store
	)
	if pollsStore == nil {
		pollsPG, err = pollspg.New(deps.Postgres, pollspg.Config{Schema: schema, ReadPool: readPool, Now: now})
		if err != nil {
			return nil, fmt.Errorf("embedded: init polls store: %w", err)
		}
		pollsStore = pollsPG
	} else if st, ok := pollsStore.(*pollspg.Store); ok {
		pollsPG = st
	}
	if pollsAdmin == nil {
		if admin, ok := pollsStore.(polls.AdminStore); ok {
			pollsAdmin = admin
		}
	}

	fbStore := overrides.Feedback
	if fbStore == nil {
		fbStore = &pgFeedbackStore{pool: deps.Postgres, readPool: readPool, schema: schema}
	}

	out := deps.Outbox
	if out == nil {
		out = overrides.Outbox
	}
	if out == nil {
		var outProfiles outbox.ProfileReader
		if profPG != nil {
			outProfiles = profPG
		} else if pr, ok := profStore.(outbox.ProfileReader); ok {
			outProfiles = pr
		}
		out, err = outbox.New(outbox.Config{
			Pool:          deps.Postgres,
			ReadPool:      readPool,
			Schema:        schema,
			JourneySchema: schema,
			Profiles:      outProfiles,
			AbortEvents:   abortEvents,
			Attribution:   attrQuery,
			Logger:        log,
			Now:           now,
		})
		if err != nil {
			return nil, fmt.Errorf("embedded: init outbox: %w", err)
		}
	}
	outRef = out

	inb := deps.Inbox
	if inb == nil {
		inb = overrides.Inbox
	}
	if inb == nil {
		inb, err = inbox.New(inbox.Config{
			Pool:     deps.Postgres,
			ReadPool: readPool,
			Schema:   schema,
			AppID:    cfg.AppID,
			Outbox:   out,
			Profiles: profPG,
			Logger:   log,
		})
		if err != nil {
			return nil, fmt.Errorf("embedded: init inbox: %w", err)
		}
	}

	delivStore := overrides.Deliverability
	if delivStore == nil && out != nil {
		delivStore = &pgDeliverabilityStore{pool: deps.Postgres, schema: schema, profiles: profPG, outbox: out, now: now}
	}

	evSchema := cfg.EventSchema
	if evSchema == nil {
		evSchema = overrides.EventSchema
	}
	if evSchema == nil {
		evSchema = behavior.DefaultSchema()
	}
	evRegistry := cfg.EventRegistry
	if evRegistry == nil {
		evRegistry = overrides.EventRegistry
	}
	if evRegistry == nil {
		var schemaStore behavior.SchemaStore
		if ss, ok := behStore.(behavior.SchemaStore); ok {
			schemaStore = ss
		}
		evRegistry = behavior.NewSchemaRegistry(schemaStore, evSchema)
	}

	rec := cfg.Recommender
	if rec == nil {
		rec = overrides.Recommend
	}
	if rec == nil {
		var br recommend.BehaviorReader
		if r, ok := behStore.(recommend.BehaviorReader); ok {
			br = r
		}
		rec = recommend.NewBaseline(catStore, br, recommend.WithNow(now), recommend.WithEventSchema(evSchema))
	} else {
		wireRecommenderUserLinks(rec, behStore)
	}
	var discCache *recommend.CachedEngine
	if !cfg.DiscoveryCache.Disabled {
		if existing, ok := rec.(*recommend.CachedEngine); ok {
			discCache = existing
		} else {
			cacheCfg := cfg.DiscoveryCache
			if cacheCfg.Now == nil {
				cacheCfg.Now = now
			}
			discCache = recommend.NewCached(rec, cacheCfg)
			rec = discCache
		}
	}

	rsStore := overrides.ReadingStateStore
	if rsStore == nil {
		if st, ok := behStore.(activity.ReadingStateStore); ok {
			rsStore = st
		}
	}
	rsSink := cfg.ReadingStateSink
	if rsSink == nil {
		rsSink = overrides.ReadingStateSink
	}
	rs := cfg.ReadingState
	if rs == nil {
		rs = overrides.ReadingState
	}
	if rs == nil && (rsStore != nil || rsSink != nil || rsEmitter != nil) {
		fanout := &readingStateFanoutSink{
			local:   rsStore,
			host:    rsSink,
			emitter: rsEmitter,
		}
		rs = activity.NewReadingStateExtractor(fanout, activity.WithReadingStateLogger(log))
	}

	actWriter := cfg.ActivityWriter
	if actWriter == nil {
		actWriter = overrides.ActivityWriter
	}

	var pruners []pruner
	if p, ok := behStore.(pruner); ok && p != nil {
		pruners = append(pruners, p)
	}

	return &Engine{
		pool:              deps.Postgres,
		readPool:          readPool,
		schema:            schema,
		log:               log,
		now:               now,
		profiles:          profStore,
		behavior:          behStore,
		catalog:           catStore,
		feedback:          fbStore,
		journeyFun:        jrnStore,
		polls:             pollsStore,
		pollsAdmin:        pollsAdmin,
		recommend:         rec,
		discoveryCacheCfg: cfg.DiscoveryCache,
		discoveryCache:    discCache,
		inbox:             inb,
		outbox:            out,
		deliverability:    delivStore,
		outreach:          overrides.Outreach,
		merger:            overrides.ProfileMerger,
		eraser:            overrides.Eraser,
		eventSchema:       evSchema,
		eventRegistry:     evRegistry,
		activityWriter:    actWriter,
		activityEraser:    actEraser,
		activityEvents:    actEvents,
		activityForget:    actForget,
		readingStateStore: rsStore,
		readingState:      rs,
		rsWebhooks:        rsEmitter,
		pgProfiles:        profPG,
		pgBehavior:        behPG,
		pgJourney:         jrnPG,
		pgPolls:           pollsPG,
		pruneEvery:        cfg.PruneInterval,
		pruners:           pruners,
	}, nil
}

// NewWithStores builds an embedded Engine backed by caller-supplied stores
// (for zero-Postgres unit tests or custom persistence). When stores.Recommend
// is nil and stores.Catalog is provided, a recommend.Baseline engine is wired
// automatically.
func NewWithStores(stores Stores, opts ...Option) (*Engine, error) {
	e := &Engine{
		log:               slog.Default(),
		now:               time.Now,
		profiles:          stores.Profiles,
		behavior:          stores.Behavior,
		catalog:           stores.Catalog,
		feedback:          stores.Feedback,
		journeyFun:        stores.JourneyFunnel,
		polls:             stores.Polls,
		pollsAdmin:        stores.PollsAdmin,
		recommend:         stores.Recommend,
		inbox:             stores.Inbox,
		outbox:            stores.Outbox,
		deliverability:    stores.Deliverability,
		outreach:          stores.Outreach,
		merger:            stores.ProfileMerger,
		eraser:            stores.Eraser,
		eventSchema:       stores.EventSchema,
		eventRegistry:     stores.EventRegistry,
		activityWriter:    stores.ActivityWriter,
		activityEraser:    stores.ActivityEraser,
		activityEvents:    stores.ActivityEvents,
		activityForget:    stores.ActivityForget,
		readingStateStore: stores.ReadingStateStore,
		readingState:      stores.ReadingState,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	if e.activityEvents == nil {
		if eq, ok := e.activityEraser.(activity.EventQueryStore); ok {
			e.activityEvents = eq
		}
	}
	if e.activityForget == nil {
		if fs, ok := e.activityEraser.(activity.ForgetStore); ok {
			e.activityForget = fs
		} else if fs, ok := e.activityEvents.(activity.ForgetStore); ok {
			e.activityForget = fs
		}
	}
	if e.readingStateStore == nil {
		if rsStore, ok := e.behavior.(activity.ReadingStateStore); ok {
			e.readingStateStore = rsStore
		}
	}
	rsEmitter, err := newReadingStateWebhookEmitter(stores.ReadingStateWebhooks, stores.WebhookDispatcher, e.log, e.now)
	if err != nil {
		return nil, err
	}
	e.rsWebhooks = rsEmitter
	if e.eventSchema == nil {
		e.eventSchema = behavior.DefaultSchema()
	}
	if e.eventRegistry == nil {
		var schemaStore behavior.SchemaStore
		if ss, ok := e.behavior.(behavior.SchemaStore); ok {
			schemaStore = ss
		}
		e.eventRegistry = behavior.NewSchemaRegistry(schemaStore, e.eventSchema)
	}
	if e.readingState == nil && (e.readingStateStore != nil || stores.ReadingStateSink != nil || e.rsWebhooks != nil) {
		fanout := &readingStateFanoutSink{
			local:   e.readingStateStore,
			host:    stores.ReadingStateSink,
			emitter: e.rsWebhooks,
		}
		e.readingState = activity.NewReadingStateExtractor(fanout, activity.WithReadingStateLogger(e.log))
	}
	if e.pollsAdmin == nil {
		if admin, ok := e.polls.(polls.AdminStore); ok {
			e.pollsAdmin = admin
		}
	}
	if e.recommend == nil && e.catalog != nil {
		var br recommend.BehaviorReader
		if r, ok := e.behavior.(recommend.BehaviorReader); ok {
			br = r
		}
		e.recommend = recommend.NewBaseline(e.catalog, br, recommend.WithNow(e.now), recommend.WithEventSchema(e.eventSchema))
	} else {
		wireRecommenderUserLinks(e.recommend, e.behavior)
	}
	if e.recommend != nil && !e.discoveryCacheCfg.Disabled {
		if existing, ok := e.recommend.(*recommend.CachedEngine); ok {
			e.discoveryCache = existing
		} else {
			cacheCfg := e.discoveryCacheCfg
			if cacheCfg.Now == nil {
				cacheCfg.Now = e.now
			}
			e.discoveryCache = recommend.NewCached(e.recommend, cacheCfg)
			e.recommend = e.discoveryCache
		}
	}
	if p, ok := e.behavior.(pruner); ok {
		e.pruners = append(e.pruners, p)
	}
	return e, nil
}

// Compile-time check that *Engine implements behavior.AnalyticsStore.
var _ behavior.AnalyticsStore = (*Engine)(nil)

// SearchAnalytics aggregates search volume, zero-result rate, CTR, MRR, top
// queries, and top zero-result queries for scope, preferring ClickHouse
// ActivityEvents when configured and falling back to PostgreSQL behavior.
func (e *Engine) SearchAnalytics(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error) {
	if e.activityEvents != nil {
		return e.activityEvents.SearchAnalytics(ctx, scope, opts)
	}
	sa, ok := e.behavior.(SearchAnalyticsStore)
	if !ok || sa == nil {
		return behavior.SearchAnalyticsSummary{}, fmt.Errorf("%w: search_analytics", ErrNotConfigured)
	}
	return sa.SearchAnalytics(ctx, scope, opts)
}

// EventUsage aggregates behavioral event volume, distinct subjects, event kind
// and surface breakdowns, and daily UTC buckets for scope, preferring
// ClickHouse ActivityEvents when configured and falling back to PostgreSQL behavior.
func (e *Engine) EventUsage(ctx context.Context, scope string, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error) {
	if e.activityEvents != nil {
		return e.activityEvents.EventUsage(ctx, scope, opts)
	}
	eu, ok := e.behavior.(EventUsageStore)
	if !ok || eu == nil {
		return behavior.EventUsageSummary{}, fmt.Errorf("%w: event_usage", ErrNotConfigured)
	}
	return eu.EventUsage(ctx, scope, opts)
}

// Scope returns a cheap, concurrency-safe *client.Client bound to scope that
// executes every operation directly in-process (zero HTTP, zero JSON, zero
// network hops).
func (e *Engine) Scope(scope string) *client.Client {
	return client.NewWithBackend(&scopedBackend{
		engine: e,
		scope:  strings.TrimSpace(scope),
	})
}

// Typed subsystem accessors.
func (e *Engine) ReadPool() *pgxpool.Pool                       { return e.readPool }
func (e *Engine) Profiles() ProfileStore                        { return e.profiles }
func (e *Engine) Behavior() BehaviorStore                       { return e.behavior }
func (e *Engine) Catalog() catalog.Store                        { return e.catalog }
func (e *Engine) Feedback() FeedbackStore                       { return e.feedback }
func (e *Engine) JourneyFunnel() JourneyFunnelStore             { return e.journeyFun }
func (e *Engine) Polls() polls.Store                            { return e.polls }
func (e *Engine) PollsAdmin() polls.AdminStore                  { return e.pollsAdmin }
func (e *Engine) Recommend() recommend.Engine                   { return e.recommend }
func (e *Engine) DiscoveryCache() *recommend.CachedEngine       { return e.discoveryCache }
func (e *Engine) Inbox() *inbox.Inbox                           { return e.inbox }
func (e *Engine) Outbox() *outbox.Outbox                        { return e.outbox }
func (e *Engine) Deliverability() DeliverabilityStore           { return e.deliverability }
func (e *Engine) EventSchema() *behavior.Schema                 { return e.eventSchema }
func (e *Engine) EventRegistry() *behavior.SchemaRegistry       { return e.eventRegistry }
func (e *Engine) ActivityWriter() activity.Writer               { return e.activityWriter }
func (e *Engine) ActivityEraser() activity.Eraser               { return e.activityEraser }
func (e *Engine) ActivityEvents() activity.EventQueryStore      { return e.activityEvents }
func (e *Engine) ReadingState() *activity.ReadingStateExtractor { return e.readingState }
func (e *Engine) ReadingStateStore() activity.ReadingStateStore { return e.readingStateStore }

// ListCatalogIDs returns a keyset-paginated page of catalog item IDs ordered
// deterministically by id ASC for stale-item reconciliation.
func (e *Engine) ListCatalogIDs(ctx context.Context, q catalog.ListCatalogIDsQuery) (catalog.ListCatalogIDsResult, error) {
	empty := catalog.ListCatalogIDsResult{IDs: []string{}}
	if e.catalog == nil {
		return empty, fmt.Errorf("%w: catalog", ErrNotConfigured)
	}
	lister, ok := e.catalog.(catalog.IDListStore)
	if !ok || lister == nil {
		return empty, fmt.Errorf("%w: catalog_ids", ErrNotConfigured)
	}
	res, err := lister.ListCatalogIDs(ctx, q)
	if err != nil {
		return empty, err
	}
	if res.IDs == nil {
		res.IDs = []string{}
	}
	return res, nil
}

// Ready pings the underlying PostgreSQL pool (when configured) with a 3s bound.
func (e *Engine) Ready(ctx context.Context) error {
	if e.pool != nil {
		pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		return e.pool.Ping(pingCtx)
	}
	return nil
}

// EventSchemaForScope resolves the effective declarative event schema for scope.
func (e *Engine) EventSchemaForScope(ctx context.Context, scope string) (*behavior.Schema, error) {
	if e.eventRegistry != nil {
		return e.eventRegistry.ForScope(ctx, scope)
	}
	if e.eventSchema != nil {
		return e.eventSchema, nil
	}
	return behavior.DefaultSchema(), nil
}

// InvalidateDiscoveryCache drops all cached discovery results for scope.
func (e *Engine) InvalidateDiscoveryCache(scope string) {
	e.invalidateDiscoveryCache(scope)
}

func (e *Engine) invalidateDiscoveryCache(scope string) {
	if e != nil && e.discoveryCache != nil {
		e.discoveryCache.InvalidateScope(scope)
	}
}

// Start launches the background retention pruner (behavior) and any configured
// activity writer / reading_state extractor until Close is called or ctx is
// cancelled. Start is idempotent.
func (e *Engine) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.started {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	runCtx, cancel := context.WithCancel(ctx)
	e.cancel = cancel
	e.started = true
	if e.activityWriter != nil {
		e.activityWriter.Start()
	}
	if e.readingState != nil {
		e.readingState.Start()
	}
	for _, p := range e.pruners {
		pr := p
		e.wg.Add(1)
		go func() {
			defer e.wg.Done()
			_ = pr.RunPruner(runCtx, e.pruneEvery)
		}()
	}
	return nil
}

// Close stops background pruners and drains any configured reading_state
// extractor and activity writer (bounded by ctx if non-nil). It never closes
// the host-owned PostgreSQL pools.
func (e *Engine) Close(ctx context.Context) error {
	e.mu.Lock()
	cancel := e.cancel
	e.cancel = nil
	e.started = false
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()
	var errs []error
	if ctx == nil {
		<-done
	} else {
		select {
		case <-done:
		case <-ctx.Done():
			errs = append(errs, ctx.Err())
		}
	}
	if e.readingState != nil {
		if err := e.readingState.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if e.activityWriter != nil {
		if err := e.activityWriter.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if e.rsWebhooks != nil {
		if err := e.rsWebhooks.wait(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// EraseUserTx executes atomic cross-subsystem GDPR erasure inside a host-owned
// PostgreSQL transaction across profiles, behavior, journey, notifications,
// feedback, polls (including stitched anonymous visitor hashes), and outbox.
func (e *Engine) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string, opts ...client.EraseOption) error {
	var params client.EraseParams
	for _, opt := range opts {
		if opt != nil {
			opt(&params)
		}
	}
	return e.eraseUserTx(ctx, tx, scope, userID, params)
}

func (e *Engine) eraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string, params client.EraseParams) error {
	if e.pool == nil {
		return fmt.Errorf("%w: EraseUserTx requires a PostgreSQL-backed Engine", ErrNotConfigured)
	}
	if tx == nil {
		return fmt.Errorf("%w: transaction required", profiles.ErrInvalid)
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return err
	}

	e.dropReadingStateUser(scope, uid)

	notifyStore, err := notifypg.New(e.pool, notifypg.Config{Schema: e.schema, Scope: scope})
	if err != nil {
		return fmt.Errorf("embedded: init notify store for erasure: %w", err)
	}
	fbStore, err := feedbackpg.New(e.pool, feedbackpg.Config{Schema: e.schema, Scope: scope})
	if err != nil {
		return fmt.Errorf("embedded: init feedback store for erasure: %w", err)
	}

	if err := e.pgProfiles.EraseUserTx(ctx, tx, scope, uid); err != nil {
		return err
	}
	behHashes, err := e.pgBehavior.EraseUserReturningHashesTx(ctx, tx, scope, uid)
	if err != nil {
		return err
	}
	if e.pgJourney != nil {
		if err := e.pgJourney.EraseUserTx(ctx, tx, scope, uid); err != nil {
			return err
		}
	}
	storedDiscordID, err := notifyStore.DiscordUserIDTx(ctx, tx, uid)
	if err != nil {
		return err
	}
	if err := notifyStore.EraseRecipientTx(ctx, tx, notify.User(uid)); err != nil {
		return err
	}
	if err := fbStore.EraseCustomerTx(ctx, tx, uid); err != nil {
		return err
	}
	if err := e.pgPolls.EraseUserTx(ctx, tx, scope, uid); err != nil {
		return err
	}
	if len(behHashes) > 0 {
		if err := e.pgPolls.EraseVisitorHashesTx(ctx, tx, scope, behHashes); err != nil {
			return err
		}
	}

	if e.outbox != nil {
		if err := e.outbox.EraseUserTx(ctx, tx, scope, uid); err != nil {
			return err
		}
		if email := strings.TrimSpace(params.Email); email != "" {
			if err := e.outbox.EraseAddressTx(ctx, tx, scope, email); err != nil {
				return err
			}
		}
		if phone := strings.TrimSpace(params.Phone); phone != "" {
			if err := e.outbox.EraseAddressTx(ctx, tx, scope, phone); err != nil {
				return err
			}
		}
		if storedDiscordID != "" {
			if err := e.outbox.EraseAddressTx(ctx, tx, scope, storedDiscordID); err != nil {
				return err
			}
		}
		if discordID := strings.TrimSpace(params.DiscordUserID); discordID != "" && discordID != storedDiscordID {
			if err := e.outbox.EraseAddressTx(ctx, tx, scope, discordID); err != nil {
				return err
			}
		}
	}
	if e.activityEraser != nil {
		subjects := activitySubjects(scope, uid, behHashes)
		if err := e.activityEraser.Erase(ctx, scope, subjects, e.now().UTC()); err != nil {
			return fmt.Errorf("embedded: erase activity: %w", err)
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

func newActivitySegmentResolver(eq activity.EventQueryStore, lister activity.VisitorLinkLister) profilespg.SegmentEventResolver {
	return profilespg.SegmentEventResolverFunc(func(ctx context.Context, scope string, filter profiles.SegmentEventFilter, now time.Time) ([]string, error) {
		var links []activity.Link
		if lister != nil {
			var err error
			links, err = lister.ListVisitorLinks(ctx, scope, time.Time{})
			if err != nil {
				return nil, err
			}
		}
		var since time.Time
		if filter.WithinSeconds > 0 {
			since = now.Add(-time.Duration(filter.WithinSeconds) * time.Second)
		}
		ids, err := eq.SubjectsMatchingEvent(ctx, activity.SubjectsMatchingEventQuery{
			Scope:    scope,
			Event:    behavior.Kind(filter.Event),
			Since:    since,
			MinCount: filter.MinCount,
			Links:    links,
		})
		if err != nil {
			return nil, err
		}
		out := make([]string, len(ids))
		for i, id := range ids {
			out[i] = id.String()
		}
		return out, nil
	})
}

func newActivityAbortChecker(eq activity.EventQueryStore, lister activity.VisitorLinkLister) outbox.AbortEventChecker {
	return outbox.AbortEventCheckerFunc(func(ctx context.Context, scope, userID string, rule outbox.AbortIfEvent) (bool, error) {
		acct := activity.SubjectUUID(scope, userID, nil)
		subjects := make([]uuid.UUID, 0, 4)
		if acct != uuid.Nil {
			subjects = append(subjects, acct)
			if byUser, ok := lister.(activity.UserVisitorLinkLister); ok && byUser != nil {
				if links, err := byUser.ListVisitorLinksByUser(ctx, scope, userID); err == nil {
					for _, l := range links {
						if l.Account == acct && l.Anonymous != uuid.Nil {
							subjects = append(subjects, l.Anonymous)
						}
					}
				}
			} else if lister != nil {
				if links, err := lister.ListVisitorLinks(ctx, scope, time.Time{}); err == nil {
					for _, l := range links {
						if l.Account == acct && l.Anonymous != uuid.Nil {
							subjects = append(subjects, l.Anonymous)
						}
					}
				}
			}
		}
		return eq.HasMatchingEvent(ctx, activity.HasMatchingEventQuery{
			Scope:         scope,
			UserID:        userID,
			Subjects:      subjects,
			Events:        rule.Events,
			SubjectSystem: rule.SubjectSystem,
			SubjectType:   rule.SubjectType,
			SubjectID:     rule.SubjectID,
			Since:         rule.Since,
		})
	})
}

func newActivityAttributionQuery(eq activity.EventQueryStore, lister activity.VisitorLinkLister) outbox.AttributionQuery {
	return outbox.AttributionQueryFunc(func(ctx context.Context, req outbox.AttributionRequest) ([]outbox.ConversionEvent, error) {
		var links []activity.Link
		if lister != nil {
			var err error
			links, err = lister.ListVisitorLinks(ctx, req.Scope, time.Time{})
			if err != nil {
				return nil, err
			}
		}
		recs, err := eq.Conversions(ctx, activity.ConversionsQuery{
			Scope:            req.Scope,
			Since:            req.Since,
			Before:           req.Before,
			ConversionEvents: req.ConversionEvents,
			Links:            links,
		})
		if err != nil {
			return nil, err
		}
		out := make([]outbox.ConversionEvent, len(recs))
		for i, r := range recs {
			out[i] = outbox.ConversionEvent{
				UserID:        r.UserID,
				OccurredAt:    r.OccurredAt,
				Value:         r.Value,
				ValueCurrency: r.ValueCurrency,
			}
		}
		return out, nil
	})
}

type pgFeedbackStore struct {
	pool     *pgxpool.Pool
	readPool *pgxpool.Pool
	schema   string
}

func (s *pgFeedbackStore) Record(ctx context.Context, scope string, in feedback.Input) (feedback.Answer, error) {
	fbStore, err := feedbackpg.New(s.pool, feedbackpg.Config{Schema: s.schema, Scope: scope})
	if err != nil {
		return feedback.Answer{}, err
	}
	notifyStore, err := notifypg.New(s.pool, notifypg.Config{Schema: s.schema, Scope: scope})
	if err != nil {
		return feedback.Answer{}, err
	}
	valid, err := feedback.Validate(in)
	if err != nil {
		return feedback.Answer{}, err
	}
	var ans feedback.Answer
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := notifyStore.CheckNotErasedTx(ctx, tx, notify.User(valid.CustomerID)); err != nil {
			return err
		}
		var rerr error
		ans, rerr = fbStore.RecordTx(ctx, tx, valid)
		return rerr
	})
	return ans, err
}

func (s *pgFeedbackStore) List(ctx context.Context, scope string, opts feedback.ListOptions) (feedback.Page, error) {
	fbStore, err := feedbackpg.New(s.pool, feedbackpg.Config{Schema: s.schema, Scope: scope, ReadPool: s.readPool})
	if err != nil {
		return feedback.Page{}, err
	}
	return fbStore.List(ctx, opts)
}
