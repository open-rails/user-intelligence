package embedded_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	"github.com/open-rails/user-intelligence/catalog"
	catalogpg "github.com/open-rails/user-intelligence/catalog/postgres"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/journey"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/recommend"
	"github.com/open-rails/user-intelligence/server"
)

type queryCounterTracer struct {
	count atomic.Int64
}

func (q *queryCounterTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	q.count.Add(1)
	return ctx
}

func (q *queryCounterTracer) TraceQueryEnd(_ context.Context, _ *pgx.Conn, _ pgx.TraceQueryEndData) {}

func (q *queryCounterTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (q *queryCounterTracer) TraceBatchQuery(_ context.Context, _ *pgx.Conn, _ pgx.TraceBatchQueryData) {
	q.count.Add(1)
}

func (q *queryCounterTracer) TraceBatchEnd(_ context.Context, _ *pgx.Conn, _ pgx.TraceBatchEndData) {}

func (q *queryCounterTracer) Count() int64 {
	return q.count.Load()
}

func openPrimaryAndReadPools(t *testing.T, url string) (*pgxpool.Pool, *pgxpool.Pool, *queryCounterTracer, *queryCounterTracer) {
	t.Helper()
	primaryTracer := &queryCounterTracer{}
	primaryCfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse primary pool config: %v", err)
	}
	primaryCfg.ConnConfig.Tracer = primaryTracer
	primaryPool, err := pgxpool.NewWithConfig(t.Context(), primaryCfg)
	if err != nil {
		t.Fatalf("open primary pool: %v", err)
	}
	t.Cleanup(primaryPool.Close)

	readTracer := &queryCounterTracer{}
	readCfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		t.Fatalf("parse read pool config: %v", err)
	}
	if readCfg.ConnConfig.RuntimeParams == nil {
		readCfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	readCfg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	readCfg.ConnConfig.Tracer = readTracer
	readPool, err := pgxpool.NewWithConfig(t.Context(), readCfg)
	if err != nil {
		t.Fatalf("open read pool: %v", err)
	}
	t.Cleanup(readPool.Close)

	return primaryPool, readPool, primaryTracer, readTracer
}

func TestPostgresReadReplicaRouting(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL read-replica tests")
	}

	ctx := t.Context()
	primaryPool, readPool, primaryTracer, readTracer := openPrimaryAndReadPools(t, url)

	schema := "crm_ro_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		dropCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := primaryPool.Exec(dropCtx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
			t.Error(err)
		}
	})

	fixedNow := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return fixedNow }

	assertReadOnly := func(t *testing.T, name string, fn func() error) {
		t.Helper()
		pBefore := primaryTracer.Count()
		rBefore := readTracer.Count()
		if err := fn(); err != nil {
			t.Fatalf("%s failed: %v", name, err)
		}
		pDelta := primaryTracer.Count() - pBefore
		rDelta := readTracer.Count() - rBefore
		if rDelta <= 0 {
			t.Fatalf("%s: expected read pool query count to increase (delta=%d, primaryDelta=%d)", name, rDelta, pDelta)
		}
		if pDelta != 0 {
			t.Fatalf("%s: expected 0 primary pool queries for pure read (primaryDelta=%d, readDelta=%d)", name, pDelta, rDelta)
		}
	}

	assertWritePrimary := func(t *testing.T, name string, fn func() error) {
		t.Helper()
		pBefore := primaryTracer.Count()
		rBefore := readTracer.Count()
		if err := fn(); err != nil {
			t.Fatalf("%s failed: %v", name, err)
		}
		pDelta := primaryTracer.Count() - pBefore
		rDelta := readTracer.Count() - rBefore
		if pDelta <= 0 {
			t.Fatalf("%s: expected primary pool query count to increase (primaryDelta=%d, readDelta=%d)", name, pDelta, rDelta)
		}
		if rDelta != 0 {
			t.Fatalf("%s: expected 0 read pool queries for write (readDelta=%d, primaryDelta=%d)", name, rDelta, pDelta)
		}
	}

	// Verify read pool truly rejects writes at the PostgreSQL session level.
	if _, err := readPool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+pgx.Identifier{schema + "_fail"}.Sanitize()); err == nil {
		t.Fatalf("expected read pool with default_transaction_read_only=on to reject DDL")
	}

	// Construct Engine with both primary Postgres and read-only PostgresRead.
	// Migrations must execute on primary Postgres without hitting PostgresRead.
	rBeforeMigrate := readTracer.Count()
	eng, err := embedded.New(ctx, embedded.Config{
		Schema: schema,
		Now:    nowFn,
	}, embedded.Deps{
		Postgres:     primaryPool,
		PostgresRead: readPool,
	})
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	if readTracer.Count() != rBeforeMigrate {
		t.Fatalf("embedded.New migrations must run strictly on primary (read queries=%d)", readTracer.Count()-rBeforeMigrate)
	}

	// Verify SkipMigrations validates cleanly on primary Postgres.
	rBeforeValidate := readTracer.Count()
	engValidated, err := embedded.New(ctx, embedded.Config{
		Schema:         schema,
		SkipMigrations: true,
		Now:            nowFn,
	}, embedded.Deps{
		Postgres:     primaryPool,
		PostgresRead: readPool,
	})
	if err != nil {
		t.Fatalf("embedded.New(SkipMigrations): %v", err)
	}
	if readTracer.Count() != rBeforeValidate {
		t.Fatalf("embedded.New(SkipMigrations) validation must run strictly on primary (read queries=%d)", readTracer.Count()-rBeforeValidate)
	}
	if err := engValidated.Close(ctx); err != nil {
		t.Fatalf("engValidated.Close: %v", err)
	}
	// Closing the Engine must never close host-owned pools.
	if err := primaryPool.Ping(ctx); err != nil {
		t.Fatalf("primaryPool closed by Engine.Close: %v", err)
	}
	if err := readPool.Ping(ctx); err != nil {
		t.Fatalf("readPool closed by Engine.Close: %v", err)
	}

	const scope = "replica-site"
	sc := eng.Scope(scope)
	userID := uuid.NewString()
	contentUUID := uuid.New()
	visitorToken := "vis_" + strings.Repeat("a", 32)
	publishedAt := fixedNow.Add(-24 * time.Hour)

	// 1. Profiles: write on primary, read on replica.
	assertWritePrimary(t, "UpsertProfile", func() error {
		_, err := sc.UpsertProfile(ctx, client.ProfileUpsert{
			UserID: userID,
			Traits: map[string]any{"tier": "pro", "locale": "en"},
			Consent: &profiles.Consent{
				EmailMarketing: true,
				ConsentSource:  "signup",
			},
		})
		return err
	})
	assertReadOnly(t, "GetProfile", func() error {
		p, err := sc.GetProfile(ctx, userID)
		if err != nil {
			return err
		}
		if p.UserID != userID {
			t.Fatalf("unexpected user_id %q", p.UserID)
		}
		return nil
	})
	assertReadOnly(t, "QuerySegments", func() error {
		page, err := sc.QuerySegments(ctx, profiles.SegmentQuery{
			TraitsEquals:   map[string]any{"tier": "pro"},
			ConsentChannel: "email",
			Limit:          10,
		})
		if err != nil {
			return err
		}
		if len(page.Items) != 1 || page.Items[0].UserID != userID {
			t.Fatalf("unexpected segment items: %+v", page.Items)
		}
		return nil
	})

	// 2. Catalog: upsert on primary; Get, List, ListByIDs, ListKinds, Browse, CountAndFacets, Search on replica.
	assertWritePrimary(t, "UpsertCatalogItems", func() error {
		_, err := sc.UpsertCatalogItems(ctx, catalog.Item{
			System:      "library",
			Type:        "series",
			ID:          contentUUID.String(),
			Title:       "Starlight Odyssey",
			Description: "A galactic adventure across distant worlds",
			Tags:        []string{"scifi", "space"},
			Language:    "en",
			PublishedAt: &publishedAt,
			Active:      true,
		})
		return err
	})
	catStore := eng.Catalog().(*catalogpg.Store)
	assertReadOnly(t, "catalog.Get", func() error {
		it, err := catStore.Get(ctx, scope, "library", "series", contentUUID.String())
		if err != nil {
			return err
		}
		if it.Title != "Starlight Odyssey" {
			t.Fatalf("unexpected title %q", it.Title)
		}
		return nil
	})
	assertReadOnly(t, "catalog.List", func() error {
		page, err := catStore.List(ctx, scope, catalog.ListFilter{ActiveOnly: true, Limit: 10})
		if err != nil {
			return err
		}
		if len(page.Items) != 1 {
			t.Fatalf("expected 1 catalog item, got %d", len(page.Items))
		}
		return nil
	})
	assertReadOnly(t, "catalog.ListByIDs", func() error {
		items, err := catStore.ListByIDs(ctx, scope, []string{contentUUID.String()}, catalog.ListFilter{ActiveOnly: true})
		if err != nil {
			return err
		}
		if len(items) != 1 {
			t.Fatalf("expected 1 item by ID, got %d", len(items))
		}
		return nil
	})
	assertReadOnly(t, "catalog.ListKinds", func() error {
		kinds, err := catStore.ListKinds(ctx, scope, "library")
		if err != nil {
			return err
		}
		if len(kinds) != 1 || kinds[0] != "series" {
			t.Fatalf("unexpected kinds: %v", kinds)
		}
		return nil
	})
	assertReadOnly(t, "catalog.Browse", func() error {
		res, err := catStore.Browse(ctx, scope, catalog.BrowseQuery{
			Limit:           10,
			FacetsRequested: []string{"tags", "language"},
		})
		if err != nil {
			return err
		}
		if res.Total != 1 || len(res.Items) != 1 {
			t.Fatalf("unexpected browse result: %+v", res)
		}
		return nil
	})
	assertReadOnly(t, "catalog.CountAndFacets", func() error {
		total, _, err := catStore.CountAndFacets(ctx, scope, catalog.BrowseQuery{
			FacetsRequested: []string{"tags"},
		})
		if err != nil {
			return err
		}
		if total != 1 {
			t.Fatalf("expected total=1, got %d", total)
		}
		return nil
	})
	assertReadOnly(t, "client.Search", func() error {
		res, err := sc.Search(ctx, recommend.SearchQuery{
			Query: "Starlight",
			Limit: 10,
		})
		if err != nil {
			return err
		}
		if len(res.Items) != 1 || res.Items[0].ID != contentUUID.String() {
			t.Fatalf("unexpected search hits: %+v", res.Items)
		}
		return nil
	})

	// 3. Behavior, visitor links, reading state, event schema, and search analytics.
	behStore := eng.Behavior().(*behaviorpg.Store)
	assertReadOnly(t, "client.GetEventSchema", func() error {
		_, err := sc.GetEventSchema(ctx)
		return err
	})
	zeroResults := 0
	assertWritePrimary(t, "RecordEvent(anonymous)", func() error {
		_, err := sc.RecordEvent(ctx, behavior.EventInput{
			Event:       behavior.KindSearchPerformed,
			AnonymousID: visitorToken,
			ResultCount: &zeroResults,
			Properties:  map[string]any{"query": "missing nebula"},
			OccurredAt:  fixedNow.Add(-5 * time.Minute),
		})
		return err
	})
	assertWritePrimary(t, "Identify", func() error {
		n, err := sc.Identify(ctx, visitorToken, userID)
		if err != nil {
			return err
		}
		if n != 1 {
			t.Fatalf("expected 1 backfilled event, got %d", n)
		}
		return nil
	})
	assertWritePrimary(t, "ApplyReadingStates", func() error {
		pos := uint32(42)
		return eng.ReadingStateStore().ApplyReadingStates(ctx, scope, []activity.ReadingStateDelta{{
			UserID:      uuid.MustParse(userID),
			ContentID:   contentUUID,
			ContentKind: "series",
			Day:         fixedNow,
			LastSeen:    fixedNow,
			Outcome:     1,
			Furthest:    42,
			Position:    &pos,
		}})
	})
	assertReadOnly(t, "behavior.ListByUser", func() error {
		evs, err := behStore.ListByUser(ctx, scope, userID, behavior.ListOptions{Limit: 10})
		if err != nil {
			return err
		}
		if len(evs) != 1 {
			t.Fatalf("expected 1 event, got %d", len(evs))
		}
		return nil
	})
	assertReadOnly(t, "client.ListEvents", func() error {
		page, err := sc.ListEvents(ctx, behavior.ListEventsOptions{UserID: userID, Limit: 10})
		if err != nil {
			return err
		}
		if len(page.Items) != 1 {
			t.Fatalf("expected 1 event in page, got %d", len(page.Items))
		}
		return nil
	})
	assertReadOnly(t, "behavior.ListVisitorLinks", func() error {
		links, err := behStore.ListVisitorLinks(ctx, scope, time.Time{})
		if err != nil {
			return err
		}
		if len(links) != 1 {
			t.Fatalf("expected 1 visitor link, got %d", len(links))
		}
		return nil
	})
	assertReadOnly(t, "behavior.ListVisitorLinksByUser", func() error {
		links, err := behStore.ListVisitorLinksByUser(ctx, scope, userID)
		if err != nil {
			return err
		}
		if len(links) != 1 {
			t.Fatalf("expected 1 visitor link by user, got %d", len(links))
		}
		return nil
	})
	assertReadOnly(t, "client.SearchAnalytics", func() error {
		sum, err := sc.SearchAnalytics(ctx, behavior.SearchAnalyticsOptions{Limit: 10})
		if err != nil {
			return err
		}
		if sum.TotalSearches != 1 || sum.ZeroResultSearches != 1 {
			t.Fatalf("unexpected search analytics: %+v", sum)
		}
		return nil
	})
	assertReadOnly(t, "client.EventUsage", func() error {
		eu, err := sc.EventUsage(ctx, behavior.EventUsageOptions{Limit: 10})
		if err != nil {
			return err
		}
		if eu.TotalEvents == 0 || eu.UniqueSubjects == 0 {
			t.Fatalf("unexpected event usage: %+v", eu)
		}
		return nil
	})
	assertReadOnly(t, "client.ListReadingState", func() error {
		page, err := sc.ListReadingState(ctx, userID, activity.ListReadingStateOptions{Limit: 10})
		if err != nil {
			return err
		}
		if len(page.Items) != 1 || page.Items[0].ContentID != contentUUID.String() {
			t.Fatalf("unexpected reading state page: %+v", page.Items)
		}
		return nil
	})
	assertReadOnly(t, "client.ListReadingStateChanges", func() error {
		page, err := sc.ListReadingStateChanges(ctx, activity.ListReadingStateChangesOptions{UserID: userID, Limit: 10})
		if err != nil {
			return err
		}
		if len(page.Changes) != 1 {
			t.Fatalf("expected 1 reading state change, got %d", len(page.Changes))
		}
		return nil
	})
	assertReadOnly(t, "behavior.GetSchema", func() error {
		_, err := behStore.GetSchema(ctx, scope)
		return err
	})

	// 4. Polls: create & vote on primary, get & list on replica.
	var pollID string
	var firstOptID string
	assertWritePrimary(t, "CreatePoll", func() error {
		q, err := sc.CreatePoll(ctx, polls.CreateQuestionInput{
			Question: "Favorite sci-fi trope?",
			Options: []polls.OptionInput{
				{Label: "Warp drives"},
				{Label: "Time loops"},
			},
		})
		if err != nil {
			return err
		}
		pollID = q.ID
		firstOptID = q.Options[0].ID
		return nil
	})
	assertWritePrimary(t, "VotePoll", func() error {
		_, err := sc.VotePoll(ctx, pollID, []string{firstOptID}, polls.ViewerRef{UserID: userID})
		return err
	})
	assertReadOnly(t, "GetPoll", func() error {
		q, err := sc.GetPoll(ctx, pollID, polls.ViewerRef{UserID: userID})
		if err != nil {
			return err
		}
		if q.TotalVoters != 1 || len(q.ViewerChoices) != 1 {
			t.Fatalf("unexpected poll state: %+v", q)
		}
		return nil
	})
	assertReadOnly(t, "ListPolls", func() error {
		page, err := sc.ListPolls(ctx, polls.ViewerRef{UserID: userID})
		if err != nil {
			return err
		}
		if len(page.Items) != 1 {
			t.Fatalf("expected 1 poll, got %d", len(page.Items))
		}
		return nil
	})

	// 5. Feedback: record on primary, list on replica.
	assertWritePrimary(t, "RecordFeedback", func() error {
		_, err := sc.RecordFeedback(ctx, feedback.Input{
			CustomerID: userID,
			Prompt:     "onboarding",
			Text:       "Smooth setup!",
			Producer:   feedback.ProducerCustomer,
		})
		return err
	})
	assertReadOnly(t, "ListFeedback", func() error {
		page, err := sc.ListFeedback(ctx, feedback.ListOptions{CustomerID: userID, Limit: 10})
		if err != nil {
			return err
		}
		if len(page.Answers) != 1 || page.Answers[0].Text != "Smooth setup!" {
			t.Fatalf("unexpected feedback answers: %+v", page.Answers)
		}
		return nil
	})

	// 6. Journey: save funnel on primary, read/evaluate on replica.
	jrnStore := eng.JourneyFunnel().(*journeypg.Store)
	assertWritePrimary(t, "journey.SaveFunnel", func() error {
		_, err := jrnStore.SaveFunnel(ctx, journey.FunnelDefinition{
			Scope: scope,
			Slug:  "search-funnel",
			Name:  "Search Funnel",
			Steps: []journey.FunnelStepDef{
				{Name: "Search", Event: journey.EventKind(behavior.KindSearchPerformed)},
				{Name: "Paid", Event: journey.EventKind(behavior.KindCheckoutPaid)},
			},
		})
		return err
	})
	assertReadOnly(t, "journey.GetFunnel", func() error {
		_, err := jrnStore.GetFunnel(ctx, scope, "search-funnel")
		return err
	})
	assertReadOnly(t, "journey.ListFunnels", func() error {
		fs, err := jrnStore.ListFunnels(ctx, scope)
		if err != nil {
			return err
		}
		if len(fs) != 1 {
			t.Fatalf("expected 1 funnel, got %d", len(fs))
		}
		return nil
	})
	assertReadOnly(t, "journey.EvaluateFunnel", func() error {
		ev, err := sc.EvaluateFunnel(ctx, journey.EvaluateFunnelParams{Slug: "search-funnel"})
		if err != nil {
			return err
		}
		if len(ev.Steps) != 2 || ev.Steps[0].Actors != 1 {
			t.Fatalf("unexpected funnel evaluation: %+v", ev.Steps)
		}
		return nil
	})
	assertReadOnly(t, "journey.Funnel", func() error {
		_, err := jrnStore.Funnel(ctx, journey.FunnelParams{Scope: scope})
		return err
	})
	assertReadOnly(t, "journey.DropoffReasons", func() error {
		_, err := jrnStore.DropoffReasons(ctx, journey.DropoffParams{Scope: scope})
		return err
	})
	assertReadOnly(t, "journey.Timeline", func() error {
		_, err := jrnStore.Timeline(ctx, journey.TimelineParams{Scope: scope, UserID: userID})
		return err
	})

	// 7. Inbox / Notify: publish on primary, list/get/marketing on replica.
	notifyStore, err := eng.Inbox().Store(scope)
	if err != nil {
		t.Fatalf("eng.Inbox().Store: %v", err)
	}
	pub, err := notifyStore.Publisher(notify.Producer{
		Origin:     notify.OriginScope{System: "app", Scope: scope},
		Visibility: notify.VisibilityTenant,
	})
	if err != nil {
		t.Fatalf("notifyStore.Publisher: %v", err)
	}
	assertWritePrimary(t, "notify.Publish", func() error {
		return pub.Publish(ctx, []hnotify.Publication{{
			RecipientID: userID,
			ID:          "welcome-1",
			Sequence:    1,
			Kind:        "welcome",
			Data:        json.RawMessage(`{"title":"Welcome"}`),
			CreatedAt:   fixedNow,
		}})
	})
	var noticeID string
	assertReadOnly(t, "notify.List", func() error {
		page, err := notifyStore.List(ctx, notify.User(userID), notify.ListOptions{Limit: 10})
		if err != nil {
			return err
		}
		if len(page.Items) != 1 {
			t.Fatalf("expected 1 notice, got %d", len(page.Items))
		}
		noticeID = page.Items[0].ID
		return nil
	})
	assertReadOnly(t, "notify.Get", func() error {
		it, err := notifyStore.Get(ctx, notify.User(userID), noticeID)
		if err != nil {
			return err
		}
		if it.ID != noticeID {
			t.Fatalf("unexpected notice ID %q", it.ID)
		}
		return nil
	})
	assertReadOnly(t, "notify.Marketing", func() error {
		c, err := notifyStore.Marketing(ctx, userID)
		if err != nil {
			return err
		}
		if !c.OptedIn {
			t.Fatalf("expected marketing opt-in from UpsertProfile consent sync")
		}
		return nil
	})

	// 8. Outbox: suppress on primary; ListSuppressions, ListDeliveries, ListDeliverySummaries, Summary on replica.
	scopedOutbox, err := eng.Outbox().ForScope(scope)
	if err != nil {
		t.Fatalf("eng.Outbox().ForScope: %v", err)
	}
	assertWritePrimary(t, "outbox.Suppress", func() error {
		return scopedOutbox.Suppress(ctx, scope, outbox.ChannelEmail, userID, "", outbox.ReasonHardBounce, "test")
	})
	assertReadOnly(t, "outbox.ListSuppressions", func() error {
		sups, err := sc.ListSuppressions(ctx, client.ListSuppressionsOptions{Channel: outbox.ChannelEmail, Limit: 10})
		if err != nil {
			return err
		}
		if len(sups) != 1 {
			t.Fatalf("expected 1 suppression, got %d", len(sups))
		}
		return nil
	})
	assertReadOnly(t, "outbox.ListDeliveries", func() error {
		_, err := scopedOutbox.ListDeliveries(ctx, outbox.ListDeliveriesOptions{UserID: userID, Limit: 10})
		return err
	})
	assertReadOnly(t, "outbox.ListDeliverySummaries", func() error {
		_, err := scopedOutbox.ListDeliverySummaries(ctx, scope, userID, 10)
		return err
	})
	assertReadOnly(t, "outbox.Summary", func() error {
		_, err := scopedOutbox.Summary(ctx, outbox.SummaryOptions{})
		return err
	})
	assertReadOnly(t, "outbox.CheckNotifiedCategory", func() error {
		_, err := sc.CheckNotifiedCategory(ctx, "security-notice-2026-01", []string{userID})
		return err
	})
	var inbThreadID string
	assertWritePrimary(t, "outbox.RecordInboundMessage", func() error {
		res, err := sc.RecordInboundMessage(ctx, client.InboundMessageRequest{
			UserID:      userID,
			FromAddress: "reader@example.com",
			ToAddress:   "support@example.com",
			Subject:     "Replica check",
			BodyText:    "Hello",
		})
		if err != nil {
			return err
		}
		inbThreadID = res.Message.ThreadID
		return nil
	})
	assertReadOnly(t, "outbox.ListUserHistory", func() error {
		page, err := sc.ListUserHistory(ctx, userID, client.ListUserHistoryOptions{Limit: 10})
		if err != nil {
			return err
		}
		if len(page.Items) != 1 {
			t.Fatalf("expected 1 history item, got %d", len(page.Items))
		}
		return nil
	})
	assertReadOnly(t, "outbox.GetThread", func() error {
		th, err := sc.GetThread(ctx, inbThreadID, client.GetThreadOptions{})
		if err != nil {
			return err
		}
		if len(th.Messages) != 1 {
			t.Fatalf("expected 1 thread message, got %d", len(th.Messages))
		}
		return nil
	})

	// 9. Standalone server.NewPostgres with ReadPool routes HTTP reads to replica.
	t.Run("server-postgres-read-pool", func(t *testing.T) {
		const svcKey = "ui_sk_read_replica_test_key_0123456789"
		srv, err := server.NewPostgres(server.PostgresConfig{
			Pool:     primaryPool,
			ReadPool: readPool,
			Schema:   schema,
			Keys: []server.APIKey{
				{Scope: scope, Secret: svcKey, Role: server.RoleService, Name: "ro-test"},
			},
			Now: nowFn,
		})
		if err != nil {
			t.Fatalf("server.NewPostgres: %v", err)
		}
		ts := httptest.NewServer(srv)
		defer ts.Close()

		remoteClient, err := client.New(client.Config{
			BaseURL:       ts.URL,
			APIKey:        svcKey,
			ExpectedScope: scope,
		})
		if err != nil {
			t.Fatalf("client.New: %v", err)
		}
		assertReadOnly(t, "remote.GetProfile", func() error {
			p, err := remoteClient.GetProfile(ctx, userID)
			if err != nil {
				return err
			}
			if p.UserID != userID {
				t.Fatalf("unexpected remote user_id %q", p.UserID)
			}
			return nil
		})
		assertReadOnly(t, "remote.Search", func() error {
			res, err := remoteClient.Search(ctx, recommend.SearchQuery{Query: "Starlight", Limit: 5})
			if err != nil {
				return err
			}
			if len(res.Items) != 1 {
				t.Fatalf("expected 1 remote search hit, got %d", len(res.Items))
			}
			return nil
		})
	})

	// 10. PostgresRead: nil falls back cleanly to primary Postgres.
	t.Run("nil-read-pool-fallback", func(t *testing.T) {
		fallbackEng, err := embedded.New(ctx, embedded.Config{
			Schema:         schema,
			SkipMigrations: true,
			Now:            nowFn,
		}, embedded.Deps{
			Postgres:     primaryPool,
			PostgresRead: nil,
		})
		if err != nil {
			t.Fatalf("embedded.New(PostgresRead: nil): %v", err)
		}
		fsc := fallbackEng.Scope(scope)
		pBefore := primaryTracer.Count()
		rBefore := readTracer.Count()

		p, err := fsc.GetProfile(ctx, userID)
		if err != nil {
			t.Fatalf("fallback GetProfile: %v", err)
		}
		if p.UserID != userID {
			t.Fatalf("unexpected fallback profile: %+v", p)
		}
		res, err := fsc.Search(ctx, recommend.SearchQuery{Query: "Starlight", Limit: 5})
		if err != nil {
			t.Fatalf("fallback Search: %v", err)
		}
		if len(res.Items) != 1 {
			t.Fatalf("expected 1 fallback search hit, got %d", len(res.Items))
		}
		if primaryTracer.Count() <= pBefore {
			t.Fatalf("expected fallback reads to execute on primary pool")
		}
		if readTracer.Count() != rBefore {
			t.Fatalf("expected 0 read-pool queries when PostgresRead is nil")
		}
	})
}
