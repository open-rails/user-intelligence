package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	catalogpg "github.com/open-rails/user-intelligence/catalog/postgres"
	"github.com/open-rails/user-intelligence/feedback"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/inbox"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
	"github.com/open-rails/user-intelligence/notify"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	pollspg "github.com/open-rails/user-intelligence/polls/postgres"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
	"github.com/open-rails/user-intelligence/webhook"
)

// PostgresConfig configures a standalone Server backed automatically by all
// PostgreSQL User Intelligence stores in one call.
type PostgresConfig struct {
	Pool     *pgxpool.Pool
	ReadPool *pgxpool.Pool // optional read-only replica pool; nil falls back to Pool
	Schema   string        // default "crm"
	Keys              []APIKey
	QueryTokenIssuers []querytoken.IssuerConfig
	QueryTokenKeys    []querytoken.SigningKey
	AppID          string
	Intelligence   recommend.Engine
	DiscoveryCache recommend.CacheConfig
	Outbox            *outbox.Outbox
	Inbox             *inbox.Inbox
	EventSchema       *behavior.Schema
	EventRegistry     *behavior.SchemaRegistry
	ActivityWriter       activity.Writer
	ActivityEraser       activity.Eraser
	ActivityEvents       activity.EventQueryStore
	ActivityForget       activity.ForgetStore
	ReadingStateSink     activity.ReadingStateSink
	ReadingState         *activity.ReadingStateExtractor
	WebhookDispatcher    *webhook.Dispatcher
	ReadingStateWebhooks []ReadingStateWebhookConfig
	OpenRailsWebhooks    []OpenRailsWebhookConfig
	AuthKitWebhooks   []AuthKitWebhookConfig
	WebhookMaxSkew    time.Duration
	Logger            *slog.Logger
	MaxBodyBytes int64
	Now          func() time.Time
}

// NewPostgres builds a standalone Server automatically wired to PostgreSQL
// stores for profiles, behavior, feedback, journey, polls, inbox, and outbox.
func NewPostgres(cfg PostgresConfig) (*Server, error) {
	if cfg.Pool == nil {
		return nil, errors.New("server: PostgreSQL pool is required")
	}
	return New(Config{
		Pool:           cfg.Pool,
		ReadPool:       cfg.ReadPool,
		Schema:         cfg.Schema,
		Keys:              cfg.Keys,
		QueryTokenIssuers: cfg.QueryTokenIssuers,
		QueryTokenKeys:    cfg.QueryTokenKeys,
		Intelligence:   cfg.Intelligence,
		DiscoveryCache: cfg.DiscoveryCache,
		Outbox:            cfg.Outbox,
		Inbox:             cfg.Inbox,
		EventSchema:       cfg.EventSchema,
		EventRegistry:     cfg.EventRegistry,
		ActivityWriter:       cfg.ActivityWriter,
		ActivityEraser:       cfg.ActivityEraser,
		ActivityEvents:       cfg.ActivityEvents,
		ActivityForget:       cfg.ActivityForget,
		ReadingStateSink:     cfg.ReadingStateSink,
		ReadingState:         cfg.ReadingState,
		WebhookDispatcher:    cfg.WebhookDispatcher,
		ReadingStateWebhooks: cfg.ReadingStateWebhooks,
		OpenRailsWebhooks:    cfg.OpenRailsWebhooks,
		AuthKitWebhooks:   cfg.AuthKitWebhooks,
		WebhookMaxSkew:    cfg.WebhookMaxSkew,
		Logger:            cfg.Logger,
		MaxBodyBytes: cfg.MaxBodyBytes,
		Now:          cfg.Now,
	})
}

func (s *Server) initPostgresStores() error {
	var (
		profPG  *profilespg.Store
		behPG   *behaviorpg.Store
		jrnPG   *journeypg.Store
		pollsPG *pollspg.Store
		outRef  *outbox.Outbox
		err     error
	)

	onConsentTx := func(ctx context.Context, tx pgx.Tx, scope, userID string, c profiles.Consent) error {
		notifyStore, nerr := notifypg.New(s.pool, notifypg.Config{Schema: s.schema, Scope: scope})
		if nerr != nil {
			return fmt.Errorf("server: init notify store for consent sync: %w", nerr)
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

	if s.behavior == nil {
		behPG, err = behaviorpg.New(s.pool, behaviorpg.Config{Schema: s.schema, ReadPool: s.readPool, Logger: s.log, Now: s.now})
		if err != nil {
			return fmt.Errorf("server: init behavior store: %w", err)
		}
		s.behavior = behPG
	} else if st, ok := s.behavior.(*behaviorpg.Store); ok {
		behPG = st
	}

	var segResolver profilespg.SegmentEventResolver
	var abortEvents outbox.AbortEventChecker
	var attrQuery outbox.AttributionQuery
	if s.activityEvents != nil {
		var lister activity.VisitorLinkLister
		if l, ok := s.behavior.(activity.VisitorLinkLister); ok && l != nil {
			lister = l
		} else if behPG != nil {
			lister = behPG
		}
		segResolver = newActivitySegmentResolver(s.activityEvents, lister)
		abortEvents = newActivityAbortChecker(s.activityEvents, lister)
		attrQuery = newActivityAttributionQuery(s.activityEvents, lister)
	}

	if s.profiles == nil {
		profPG, err = profilespg.New(s.pool, profilespg.Config{
			Schema:        s.schema,
			ReadPool:      s.readPool,
			Now:           s.now,
			OnConsentTx:   onConsentTx,
			EventResolver: segResolver,
		})
		if err != nil {
			return fmt.Errorf("server: init profiles store: %w", err)
		}
		s.profiles = profPG
	} else if st, ok := s.profiles.(*profilespg.Store); ok {
		profPG = st
	}

	if s.catalog == nil {
		catPG, err := catalogpg.New(s.pool, catalogpg.Config{Schema: s.schema, ReadPool: s.readPool, Now: s.now})
		if err != nil {
			return fmt.Errorf("server: init catalog store: %w", err)
		}
		s.catalog = catPG
	}

	if s.intelligence == nil {
		var br recommend.BehaviorReader
		if r, ok := s.behavior.(recommend.BehaviorReader); ok {
			br = r
		} else {
			br = behPG
		}
		s.intelligence = recommend.NewBaseline(s.catalog, br, recommend.WithNow(s.now), recommend.WithEventSchema(s.eventSchema))
	}

	if s.feedback == nil {
		s.feedback = &pgFeedbackStore{pool: s.pool, readPool: s.readPool, schema: s.schema}
	}

	if s.journeyFun == nil {
		jrnPG, err = journeypg.New(s.pool, journeypg.Config{Schema: s.schema, ReadPool: s.readPool, Logger: s.log, Now: s.now})
		if err != nil {
			return fmt.Errorf("server: init journey store: %w", err)
		}
		s.journeyFun = jrnPG
	} else if st, ok := s.journeyFun.(*journeypg.Store); ok {
		jrnPG = st
	}

	if s.polls == nil {
		pollsPG, err = pollspg.New(s.pool, pollspg.Config{Schema: s.schema, ReadPool: s.readPool, Now: s.now})
		if err != nil {
			return fmt.Errorf("server: init polls store: %w", err)
		}
		s.polls = pollsPG
		if s.pollsAdmin == nil {
			s.pollsAdmin = pollsPG
		}
	} else if st, ok := s.polls.(*pollspg.Store); ok {
		pollsPG = st
	}

	if profPG == nil {
		if profPG, err = profilespg.New(s.pool, profilespg.Config{
			Schema:        s.schema,
			ReadPool:      s.readPool,
			Now:           s.now,
			OnConsentTx:   onConsentTx,
			EventResolver: segResolver,
		}); err != nil {
			return err
		}
	}

	if s.outbox == nil {
		s.outbox, err = outbox.New(outbox.Config{
			Pool:          s.pool,
			ReadPool:      s.readPool,
			Schema:        s.schema,
			JourneySchema: s.schema,
			Profiles:      profPG,
			AbortEvents:   abortEvents,
			Attribution:   attrQuery,
			Logger:        s.log,
			Now:           s.now,
		})
		if err != nil {
			return fmt.Errorf("server: init outbox: %w", err)
		}
	}
	outRef = s.outbox

	if s.inbox == nil {
		s.inbox, err = inbox.New(inbox.Config{
			Pool:     s.pool,
			ReadPool: s.readPool,
			Schema:   s.schema,
			Outbox:   s.outbox,
			Profiles: profPG,
			Logger:   s.log,
		})
		if err != nil {
			return fmt.Errorf("server: init inbox: %w", err)
		}
	}

	if s.deliverability == nil {
		s.deliverability = &pgDeliverabilityStore{
			pool:     s.pool,
			schema:   s.schema,
			profiles: profPG,
			outbox:   s.outbox,
		}
	}

	// Ensure atomic cross-subsystem GDPR erasure always has Postgres stores for
	// every migrated User Intelligence table even if a caller overrode one handler.
	if behPG == nil {
		if behPG, err = behaviorpg.New(s.pool, behaviorpg.Config{Schema: s.schema, ReadPool: s.readPool, Logger: s.log, Now: s.now}); err != nil {
			return err
		}
	}
	if s.readingStateStore == nil {
		s.readingStateStore = behPG
	}
	if jrnPG == nil {
		if jrnPG, err = journeypg.New(s.pool, journeypg.Config{Schema: s.schema, ReadPool: s.readPool, Logger: s.log, Now: s.now}); err != nil {
			return err
		}
	}
	if pollsPG == nil {
		if pollsPG, err = pollspg.New(s.pool, pollspg.Config{Schema: s.schema, ReadPool: s.readPool, Now: s.now}); err != nil {
			return err
		}
	}

	s.pgEraser = &pgAtomicEraser{
		pool:           s.pool,
		schema:         s.schema,
		profiles:       profPG,
		behavior:       behPG,
		journey:        jrnPG,
		polls:          pollsPG,
		outbox:         s.outbox,
		activityEraser: s.activityEraser,
		now:            s.now,
	}
	s.pgMerger = &pgAtomicMerger{
		pool:     s.pool,
		schema:   s.schema,
		profiles: profPG,
		behavior: behPG,
		polls:    pollsPG,
		outbox:   s.outbox,
	}
	return nil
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

type pgAtomicEraser struct {
	pool           *pgxpool.Pool
	schema         string
	profiles       *profilespg.Store
	behavior       *behaviorpg.Store
	journey        *journeypg.Store
	polls          *pollspg.Store
	outbox         *outbox.Outbox
	activityEraser activity.Eraser
	now            func() time.Time
}

func (e *pgAtomicEraser) eraseUser(ctx context.Context, scope, userID, email, phone, discordUserID string) error {
	notifyStore, err := notifypg.New(e.pool, notifypg.Config{Schema: e.schema, Scope: scope})
	if err != nil {
		return fmt.Errorf("server: init notify store for erasure: %w", err)
	}
	fbStore, err := feedbackpg.New(e.pool, feedbackpg.Config{Schema: e.schema, Scope: scope})
	if err != nil {
		return fmt.Errorf("server: init feedback store for erasure: %w", err)
	}

	return pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		if err := e.profiles.EraseUserTx(ctx, tx, scope, userID); err != nil {
			return err
		}

		behHashes, err := e.behavior.EraseUserReturningHashesTx(ctx, tx, scope, userID)
		if err != nil {
			return err
		}

		if e.journey != nil {
			if err := e.journey.EraseUserTx(ctx, tx, scope, userID); err != nil {
				return err
			}
		}

		storedDiscordID, err := notifyStore.DiscordUserIDTx(ctx, tx, userID)
		if err != nil {
			return err
		}

		if err := notifyStore.EraseRecipientTx(ctx, tx, notify.User(userID)); err != nil {
			return err
		}

		if err := fbStore.EraseCustomerTx(ctx, tx, userID); err != nil {
			return err
		}

		if err := e.polls.EraseUserTx(ctx, tx, scope, userID); err != nil {
			return err
		}

		if len(behHashes) > 0 {
			if err := e.polls.EraseVisitorHashesTx(ctx, tx, scope, behHashes); err != nil {
				return err
			}
		}

		if e.outbox != nil {
			if err := e.outbox.EraseUserTx(ctx, tx, scope, userID); err != nil {
				return err
			}
			if email = strings.TrimSpace(email); email != "" {
				if err := e.outbox.EraseAddressTx(ctx, tx, scope, email); err != nil {
					return err
				}
			}
			if phone = strings.TrimSpace(phone); phone != "" {
				if err := e.outbox.EraseAddressTx(ctx, tx, scope, phone); err != nil {
					return err
				}
			}
			if storedDiscordID != "" {
				if err := e.outbox.EraseAddressTx(ctx, tx, scope, storedDiscordID); err != nil {
					return err
				}
			}
			if discordUserID = strings.TrimSpace(discordUserID); discordUserID != "" && discordUserID != storedDiscordID {
				if err := e.outbox.EraseAddressTx(ctx, tx, scope, discordUserID); err != nil {
					return err
				}
			}
		}

		if e.activityEraser != nil {
			now := time.Now().UTC()
			if e.now != nil {
				now = e.now().UTC()
			}
			if err := e.activityEraser.Erase(ctx, scope, activitySubjects(scope, userID, behHashes), now); err != nil {
				return fmt.Errorf("server: erase activity: %w", err)
			}
		}

		return nil
	})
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
