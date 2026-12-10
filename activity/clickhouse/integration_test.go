package clickhouse

import (
	"context"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/recommend"
)

type chTestEnv struct {
	addr     string
	tlsAddr  string
	caFile   string
	user     string
	password string
	cluster  string
	pgURL    string
}

func requireClickHouse(t *testing.T) chTestEnv {
	t.Helper()
	addr := strings.TrimSpace(os.Getenv("USER_INTELLIGENCE_CH_ADDR"))
	if addr == "" {
		t.Skip("USER_INTELLIGENCE_CH_ADDR not set; skipping ClickHouse integration test")
	}
	return chTestEnv{
		addr:     addr,
		tlsAddr:  strings.TrimSpace(os.Getenv("USER_INTELLIGENCE_CH_TLS_ADDR")),
		caFile:   strings.TrimSpace(os.Getenv("USER_INTELLIGENCE_CH_CA_FILE")),
		user:     envOr("USER_INTELLIGENCE_CH_USER", "userintel"),
		password: envOr("USER_INTELLIGENCE_CH_PASSWORD", "userintel"),
		cluster:  strings.TrimSpace(os.Getenv("USER_INTELLIGENCE_CH_CLUSTER")),
		pgURL:    strings.TrimSpace(os.Getenv("USER_INTELLIGENCE_TEST_URL")),
	}
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func uniqueDBName(prefix string) string {
	return prefix + "_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
}

func openTestStore(t *testing.T, env chTestEnv, replicated bool) (*Store, string) {
	t.Helper()
	ctx := context.Background()
	dbName := uniqueDBName("ui_test")
	cluster := ""
	if replicated {
		cluster = env.cluster
	}
	admin, err := Open(Config{
		Addr:     env.addr,
		Database: "default",
		Username: env.user,
		Password: env.password,
	})
	if err != nil {
		t.Fatalf("Open admin: %v", err)
	}
	t.Cleanup(func() {
		dropSQL := "DROP DATABASE IF EXISTS " + dbName
		if cluster != "" {
			dropSQL += " ON CLUSTER " + cluster
		}
		dropSQL += " SYNC"
		_ = admin.Exec(context.Background(), dropSQL)
		_ = admin.Close()
	})
	if err := MigrateStandalone(ctx, admin, dbName, cluster, replicated); err != nil {
		t.Fatalf("MigrateStandalone(replicated=%v): %v", replicated, err)
	}
	conn, err := Open(Config{
		Addr:     env.addr,
		Database: dbName,
		Username: env.user,
		Password: env.password,
	})
	if err != nil {
		t.Fatalf("Open db %s: %v", dbName, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	st, err := NewStore(conn, dbName, StoreOptions{Cluster: cluster})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return st, dbName
}

func TestIntegration_MigrateReplicatedSingleNodeAndTLS(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()

	// 1. Single-node non-replicated MigrateStandalone + CheckSchema + plain Erase.
	singleStore, singleDB := openTestStore(t, env, false)
	if err := CheckSchema(ctx, singleStore.Conn(), singleDB); err != nil {
		t.Fatalf("single-node CheckSchema: %v", err)
	}
	if err := singleStore.Erase(ctx, "scope-single", []uuid.UUID{uuid.New()}, time.Now().UTC()); err != nil {
		t.Fatalf("single-node Erase: %v", err)
	}

	// 2. Replicated Migrate with Postgres chmigrate ledger + idempotent re-run + CheckSchema.
	if env.pgURL != "" {
		pgPool, err := pgxpool.New(ctx, env.pgURL)
		if err != nil {
			t.Fatalf("pgxpool.New: %v", err)
		}
		defer pgPool.Close()

		repDB := uniqueDBName("ui_rep")
		cfg := Config{
			Addr:      env.addr,
			Database:  repDB,
			Username:  env.user,
			Password:  env.password,
			Cluster:   env.cluster,
			LedgerApp: "ui_test_" + repDB,
		}
		admin, err := Open(Config{Addr: env.addr, Database: "default", Username: env.user, Password: env.password})
		if err != nil {
			t.Fatalf("Open admin: %v", err)
		}
		defer func() {
			dropSQL := "DROP DATABASE IF EXISTS " + repDB
			if env.cluster != "" {
				dropSQL += " ON CLUSTER " + env.cluster
			}
			dropSQL += " SYNC"
			_ = admin.Exec(context.Background(), dropSQL)
			_ = admin.Close()
		}()

		if err := Migrate(ctx, pgPool, cfg); err != nil {
			t.Fatalf("Migrate (1st): %v", err)
		}
		// Idempotent re-run must succeed cleanly.
		if err := Migrate(ctx, pgPool, cfg); err != nil {
			t.Fatalf("Migrate (2nd idempotent): %v", err)
		}
		if err := CheckSchema(ctx, admin, repDB); err != nil {
			t.Fatalf("replicated CheckSchema: %v", err)
		}

		// 3. TLS dial + Ping + CheckSchema when TLS env is configured.
		if env.tlsAddr != "" && env.caFile != "" {
			tlsConn, err := Open(Config{
				Addr:     env.tlsAddr,
				Database: repDB,
				Username: env.user,
				Password: env.password,
				TLS:      true,
				CAFile:   env.caFile,
			})
			if err != nil {
				t.Fatalf("Open TLS: %v", err)
			}
			defer tlsConn.Close()
			if err := tlsConn.Ping(ctx); err != nil {
				t.Fatalf("TLS Ping: %v", err)
			}
			if err := CheckSchema(ctx, tlsConn, repDB); err != nil {
				t.Fatalf("TLS CheckSchema: %v", err)
			}
		}
	}
}

func TestIntegration_SignalPlaneAndAsyncWriter(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()
	_, dbName := openTestStore(t, env, env.cluster != "")

	plane := NewSignalPlane(
		Config{
			Addr:     env.addr,
			Database: dbName,
			Username: env.user,
			Password: env.password,
			Cluster:  env.cluster,
		},
		WithPlaneSkipMigrations(true),
		WithPlaneLogger(quietLogger()),
	)
	plane.Start(ctx)
	defer plane.Close()

	if plane.Store() == nil {
		t.Fatalf("expected SignalPlane.Store() != nil, ready=%v", plane.Ready(ctx))
	}

	w := NewWriter(plane.Store, quietLogger(), WithFlushInterval(50*time.Millisecond))
	w.Start()

	now := utcDay(time.Now()).AddDate(0, 0, -1).Add(12 * time.Hour)
	subjA := uuid.New()
	subjB := uuid.New()
	contentID := uuid.New()
	w.Add("scope-a", activity.Row{
		Subject: subjA, At: now, Action: activity.ActionOpen,
		ContentKind: "gallery", ContentID: contentID, Domain: "a.example", Language: "en", Access: activity.AccessAccount,
	})
	w.Add("scope-b", activity.Row{
		Subject: subjB, At: now, Action: activity.ActionOpen,
		ContentKind: "gallery", ContentID: contentID, Domain: "b.example", Language: "ja", Access: activity.AccessAnonymous,
	})
	if err := w.Close(ctx); err != nil {
		t.Fatalf("Writer.Close: %v", err)
	}

	activeA, err := plane.Store().ActiveSubjects(ctx, "scope-a", now)
	if err != nil {
		t.Fatalf("ActiveSubjects(scope-a): %v", err)
	}
	if len(activeA) != 1 || activeA[0] != subjA {
		t.Fatalf("ActiveSubjects(scope-a) = %v, want [%s]", activeA, subjA)
	}
	activeB, err := plane.Store().ActiveSubjects(ctx, "scope-b", now)
	if err != nil {
		t.Fatalf("ActiveSubjects(scope-b): %v", err)
	}
	if len(activeB) != 1 || activeB[0] != subjB {
		t.Fatalf("ActiveSubjects(scope-b) = %v, want [%s]", activeB, subjB)
	}
}

func TestIntegration_OutcomeClassificationAndPaceGuard(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()
	st, _ := openTestStore(t, env, env.cluster != "")

	scope := "scope-outcomes"
	day := utcDay(time.Now()).AddDate(0, 0, -2).Add(12 * time.Hour)
	u := uuid.New()
	cBounce := uuid.New()
	cFastFlip := uuid.New()
	cGoodPage := uuid.New()
	cCompletePage := uuid.New()
	cVideoComplete := uuid.New()
	cVideoFastSeek := uuid.New()
	cReactionOnly := uuid.New()
	cDislikeNotInto := uuid.New()

	rows := []activity.Row{
		// Bounce: open + 3s active + furthest=1, no reaction.
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cBounce, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(3 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: cBounce, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 3000, Furthest: 1, Current: 1, Length: 20, Unit: activity.UnitPage},

		// Fast flipper: reached last page (20/20) in only 5s (< 20 * 1.5s = 30s) -> neutral, NOT complete!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cFastFlip, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(5 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: cFastFlip, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 5000, Furthest: 20, Current: 20, Length: 20, Unit: activity.UnitPage},

		// Good page read: 4/10 pages (40% >= 30%), active_ms=8000 (>= 4 * 1500 = 6000) -> good.
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cGoodPage, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(8 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: cGoodPage, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 8000, Furthest: 4, Current: 4, Length: 10, Unit: activity.UnitPage},

		// Complete page read: 10/10 pages, active_ms=20000 (>= 15000) -> complete.
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cCompletePage, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(20 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: cCompletePage, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 20000, Furthest: 10, Current: 10, Length: 10, Unit: activity.UnitPage},

		// Complete video: 90/100 seconds (90% >= 0.9), active_ms=50000 (>= 90 * 500 = 45000) -> complete.
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "video", ContentID: cVideoComplete, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(50 * time.Second), Action: activity.ActionProgress, ContentKind: "video", ContentID: cVideoComplete, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 50000, Furthest: 90, Current: 90, Length: 100, Unit: activity.UnitSecond},

		// Video fast seek: 95/100 seconds in only 12s (< 95 * 500 = 47500ms) -> neutral (NOT bounce because active_ms >= 10s).
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "video", ContentID: cVideoFastSeek, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(12 * time.Second), Action: activity.ActionProgress, ContentKind: "video", ContentID: cVideoFastSeek, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 12000, Furthest: 95, Current: 95, Length: 100, Unit: activity.UnitSecond},

		// Reaction-only day: no open/progress -> Class="", FirstAt/LastAt zero, Reaction=favorite.
		{Subject: u, At: day.Add(time.Minute), Action: activity.ActionFavorite, ContentKind: "gallery", ContentID: cReactionOnly, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},

		// Reaction precedence: like -> dislike(not_into) -> latest wins, prevents bounce!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cDislikeNotInto, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(2 * time.Second), Action: activity.ActionReaction, ContentKind: "gallery", ContentID: cDislikeNotInto, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: u, At: day.Add(4 * time.Second), Action: activity.ActionReaction, ContentKind: "gallery", ContentID: cDislikeNotInto, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: -1, Reason: activity.NotInto},
	}
	if _, err := st.Insert(ctx, scope, rows); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	outcomes, err := st.Outcomes(ctx, scope, activity.DefaultThresholds, []uuid.UUID{u}, nil, utcDay(day), utcDay(day).AddDate(0, 0, 1))
	if err != nil {
		t.Fatalf("Outcomes: %v", err)
	}
	byID := map[uuid.UUID]activity.Outcome{}
	for _, o := range outcomes {
		byID[o.ContentID] = o
	}

	check := func(id uuid.UUID, wantClass, wantReaction, wantReason string) {
		t.Helper()
		o, ok := byID[id]
		if !ok {
			t.Fatalf("missing outcome for %s", id)
		}
		if o.Class != wantClass || o.Reaction != wantReaction || o.Reason != wantReason {
			t.Fatalf("content %s: got class=%q reaction=%q reason=%q, want (%q, %q, %q)",
				id, o.Class, o.Reaction, o.Reason, wantClass, wantReaction, wantReason)
		}
	}
	check(cBounce, activity.ClassBounce, "", "")
	check(cFastFlip, activity.ClassNeutral, "", "")
	check(cGoodPage, activity.ClassGood, "", "")
	check(cCompletePage, activity.ClassComplete, "", "")
	check(cVideoComplete, activity.ClassComplete, "", "")
	check(cVideoFastSeek, activity.ClassNeutral, "", "")
	check(cReactionOnly, activity.ClassNone, activity.ReactionFavorite, "")
	if !byID[cReactionOnly].FirstAt.IsZero() {
		t.Fatalf("reaction-only FirstAt should be zero, got %v", byID[cReactionOnly].FirstAt)
	}
	check(cDislikeNotInto, activity.ClassNeutral, activity.ReactionDislike, activity.NotInto)
}

func TestIntegration_DailyRollupGenerationSwapAndLinkFolding(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()
	st, _ := openTestStore(t, env, env.cluster != "")

	scope := "scope-rollup"
	day := utcDay(time.Now()).AddDate(0, 0, -1).Add(10 * time.Hour)
	anon := uuid.New()
	acct := uuid.New()
	contentID := uuid.New()

	// Anonymous opens and reads part 1, then signs in as acct and completes it.
	rows := []activity.Row{
		{Subject: anon, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: contentID, Domain: "site.test", Language: "en", Access: activity.AccessAnonymous},
		{Subject: anon, At: day.Add(5 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: contentID, Domain: "site.test", Language: "en", Access: activity.AccessAnonymous, ActiveMS: 5000, Furthest: 3, Current: 3, Length: 10, Unit: activity.UnitPage},
		{Subject: acct, At: day.Add(20 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: contentID, Domain: "site.test", Language: "en", Access: "vip", ActiveMS: 15000, Furthest: 10, Current: 10, Length: 10, Unit: activity.UnitPage},
	}
	if _, err := st.Insert(ctx, scope, rows); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	links := []activity.Link{{Anonymous: anon, Account: acct}}
	gen1 := day.Add(time.Hour)
	if err := st.RebuildDay(ctx, scope, activity.DefaultThresholds, day, links, activity.Audience{}, gen1); err != nil {
		t.Fatalf("RebuildDay gen1: %v", err)
	}
	// Rebuild a second time with a newer generation -> older generation deleted cleanly.
	gen2 := day.Add(2 * time.Hour)
	if err := st.RebuildDay(ctx, scope, activity.DefaultThresholds, day, links, activity.Audience{}, gen2); err != nil {
		t.Fatalf("RebuildDay gen2: %v", err)
	}

	activeDays, err := st.ActiveDays(ctx, scope, day, day.AddDate(0, 0, 1))
	if err != nil {
		t.Fatalf("ActiveDays: %v", err)
	}
	byAccess := activeDays[utcDay(day)]
	if byAccess["vip"] != 1 || byAccess[activity.AccessAnonymous] != 0 {
		t.Fatalf("expected folded single person with latest access 'vip', got %v", byAccess)
	}

	// Verify content_daily folded both subjects into 1 complete read.
	pop, err := st.Popularity(ctx, scope, activity.PopularityQuery{
		Domain:   "site.test",
		Language: "en",
		Windows:  []time.Time{utcDay(day)},
		Until:    utcDay(day).AddDate(0, 0, 1),
		Quality:  map[string]map[string]float64{"gallery": activity.Defaults().Segment(activity.Gallery)},
		Strong:   0.5,
	})
	if err != nil {
		t.Fatalf("Popularity: %v", err)
	}
	if len(pop) != 1 || pop[0].Opens[0] != 1 {
		t.Fatalf("expected 1 content with 1 folded open, got %+v", pop)
	}
}

func TestIntegration_PopularityGatedBoostAndRecommender(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()
	st, _ := openTestStore(t, env, env.cluster != "")

	scope := "scope-rec"
	now := utcDay(time.Now()).AddDate(0, 0, -1).Add(12 * time.Hour)
	today := utcDay(now)

	// 4 catalog items with real UUID IDs + varied Algolia-style facets.
	idFreeHot := uuid.New()
	idVIPGated := uuid.New()
	idMechaCandidate := uuid.New()
	idMechaBlockedDE := uuid.New()
	idRomanceDisliked := uuid.New()

	cat := &memCatalog{}
	pub := today.AddDate(0, 0, -2)
	if err := cat.Upsert(ctx, scope,
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idFreeHot.String(),
			Title: "Galaxy Express", Tags: []string{"sci-fi"}, Creators: []string{"studio-a"},
			Language: "en", PublishedAt: &pub, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idVIPGated.String(),
			Title: "Galaxy VIP Special", Tags: []string{"sci-fi"}, Creators: []string{"studio-b"},
			Language: "en", AccessTiers: []string{"vip"}, PublishedAt: &pub, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idMechaCandidate.String(),
			Title: "Galaxy Mecha Chronicle", Tags: []string{"mecha", "sci-fi"}, Creators: []string{"creator-mecha"},
			Language: "en", PublishedAt: &pub, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idMechaBlockedDE.String(),
			Title: "Galaxy Mecha DE Blocked", Tags: []string{"mecha"}, Creators: []string{"creator-mecha"},
			Language: "en", BlockedCountries: []string{"DE"}, PublishedAt: &pub, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idRomanceDisliked.String(),
			Title: "Galaxy Romance", Tags: []string{"romance"}, Creators: []string{"creator-rom"},
			Language: "en", PublishedAt: &pub, Active: true,
		},
	); err != nil {
		t.Fatal(err)
	}

	// 4 total active users: 3 free/account + 1 VIP.
	// 2 free users complete idFreeHot (raw score = 2 * q(complete)).
	// 1 VIP user favorites idVIPGated (raw score = 1 * q(favorite)), and with
	// gated scaling (4 total / 1 vip = 4x), idVIPGated beats idFreeHot!
	u1, u2, u3, uVIP := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	targetUser := uuid.New()
	rows := []activity.Row{
		// u1, u2 complete idFreeHot
		{Subject: u1, At: now.Add(-2 * time.Hour), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idFreeHot, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u1, At: now.Add(-2*time.Hour + 20*time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: idFreeHot, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 20000, Furthest: 10, Current: 10, Length: 10, Unit: activity.UnitPage},
		{Subject: u2, At: now.Add(-2 * time.Hour), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idFreeHot, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u2, At: now.Add(-2*time.Hour + 20*time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: idFreeHot, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 20000, Furthest: 10, Current: 10, Length: 10, Unit: activity.UnitPage},
		// u3 active on site (adds to total denominator)
		{Subject: u3, At: now.Add(-time.Hour), Action: activity.ActionSearch, Domain: "d.test", Language: "en", Access: activity.AccessAnonymous, Query: "galaxy"},
		// uVIP favorites idVIPGated
		{Subject: uVIP, At: now.Add(-time.Hour), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idVIPGated, Domain: "d.test", Language: "en", Access: "vip"},
		{Subject: uVIP, At: now.Add(-time.Hour + 5*time.Second), Action: activity.ActionFavorite, ContentKind: "gallery", ContentID: idVIPGated, Domain: "d.test", Language: "en", Access: "vip", Value: 1},

		// targetUser loves mecha (favorites idMechaBlockedDE) and dislikes idRomanceDisliked.
		{Subject: targetUser, At: now.Add(-30 * time.Minute), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idMechaBlockedDE, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: targetUser, At: now.Add(-29 * time.Minute), Action: activity.ActionFavorite, ContentKind: "gallery", ContentID: idMechaBlockedDE, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: targetUser, At: now.Add(-20 * time.Minute), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idRomanceDisliked, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: targetUser, At: now.Add(-19 * time.Minute), Action: activity.ActionReaction, ContentKind: "gallery", ContentID: idRomanceDisliked, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: -1, Reason: activity.NotInto},
	}
	if _, err := st.Insert(ctx, scope, rows); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if err := st.RebuildDay(ctx, scope, activity.DefaultThresholds, today, nil, activity.Audience{}, now); err != nil {
		t.Fatalf("RebuildDay: %v", err)
	}

	// Verify multi-window Popularity with gated boost scaling:
	// 5 total active people (u1, u2, u3, uVIP, targetUser), 1 vip -> 5x boost for idVIPGated!
	qFav := activity.Defaults().Of(activity.Gallery, "", activity.ReactionFavorite, "")
	pop, err := st.Popularity(ctx, scope, activity.PopularityQuery{
		Domain:   "d.test",
		Language: "en",
		Windows:  []time.Time{today, today.AddDate(0, 0, -6)},
		Until:    today.AddDate(0, 0, 1),
		Quality:  map[string]map[string]float64{"gallery": activity.Defaults().Segment(activity.Gallery)},
		Strong:   0.5,
		Gated: []activity.GatedDays{{
			ContentID: idVIPGated.String(),
			From:      today,
			Until:     today.AddDate(0, 0, 1),
			Tiers:     []string{"vip"},
		}},
	})
	if err != nil {
		t.Fatalf("Popularity: %v", err)
	}
	popMap := indexPopularity(pop)
	vipPop := popMap[contentKey{kind: "gallery", id: idVIPGated.String()}]
	if len(vipPop.Score) != 2 {
		t.Fatalf("expected 2 window scores for VIP item, got %+v", vipPop)
	}
	wantScaled := qFav * 5.0
	if math.Abs(vipPop.Score[0]-wantScaled) > 0.01 {
		t.Fatalf("VIP gated score = %.4f, want %.4f (5x scaling)", vipPop.Score[0], wantScaled)
	}

	// Wire Recommender over real ClickHouse.
	rec := NewRecommender(
		func() *Store { return st },
		cat,
		nil,
		WithRecommenderNow(func() time.Time { return now }),
		WithRecommenderDomain("d.test"),
		WithRecommenderGatedDays(func(_ context.Context, _, _ string, _, _ time.Time) ([]activity.GatedDays, error) {
			return []activity.GatedDays{{ContentID: idVIPGated.String(), From: today, Until: today.AddDate(0, 0, 1), Tiers: []string{"vip"}}}, nil
		}),
	)

	// 1. Rankings with AllowedAccessTiers=["free"] excludes idVIPGated, returns idFreeHot first.
	rankRes, err := rec.Rankings(ctx, scope, recommend.RankingsQuery{
		Window: 7 * 24 * time.Hour, Language: "en", AllowedAccessTiers: []string{"free"}, Country: "DE",
	})
	if err != nil {
		t.Fatalf("Rankings: %v", err)
	}
	if rankRes.Model != ModelPopularity {
		t.Fatalf("Rankings model = %q, want %q", rankRes.Model, ModelPopularity)
	}
	if len(rankRes.Items) == 0 || rankRes.Items[0].ID != idFreeHot.String() {
		t.Fatalf("expected idFreeHot top ranked for free tier, got %+v", rankRes.Items)
	}
	for _, it := range rankRes.Items {
		if it.ID == idVIPGated.String() || it.ID == idMechaBlockedDE.String() {
			t.Fatalf("facet leak in Rankings: %s", it.ID)
		}
	}

	// 2. Recommend for targetUser: favors idMechaCandidate (creator-mecha + mecha tag affinity),
	// excludes disliked idRomanceDisliked, excludes seen idMechaBlockedDE, respects facets.
	recRes, err := rec.Recommend(ctx, scope, recommend.RecommendQuery{
		UserID: targetUser.String(), Language: "en", AllowedAccessTiers: []string{"free"}, ExcludeSeen: true,
	})
	if err != nil {
		t.Fatalf("Recommend: %v", err)
	}
	if recRes.Model != ModelAffinity {
		t.Fatalf("Recommend model = %q, want %q", recRes.Model, ModelAffinity)
	}
	if len(recRes.Items) == 0 || recRes.Items[0].ID != idMechaCandidate.String() {
		t.Fatalf("expected idMechaCandidate #1 for mecha fan, got %+v", recRes.Items)
	}
	for _, it := range recRes.Items {
		if it.ID == idRomanceDisliked.String() || it.ID == idMechaBlockedDE.String() || it.ID == idVIPGated.String() {
			t.Fatalf("unexpected excluded item in Recommend: %s", it.ID)
		}
	}

	// 3. Cold-start Recommend for unknown user backfills from ClickHouse Rankings.
	coldRes, err := rec.Recommend(ctx, scope, recommend.RecommendQuery{
		UserID: uuid.NewString(), Language: "en", AllowedAccessTiers: []string{"free"},
	})
	if err != nil {
		t.Fatalf("Cold Recommend: %v", err)
	}
	if coldRes.Model != ModelAffinity || len(coldRes.Items) == 0 || coldRes.Items[0].ID != idFreeHot.String() {
		t.Fatalf("expected cold-start backfill from ClickHouse Rankings (idFreeHot first), got %+v", coldRes)
	}

	// 4. Search "Galaxy" for targetUser boosts idMechaCandidate above generic "Galaxy Express"
	// while enforcing Country="DE" (blocks idMechaBlockedDE) and ExcludeIDs.
	searchRes, err := rec.Search(ctx, scope, recommend.SearchQuery{
		Query:              "Galaxy",
		UserID:             targetUser.String(),
		Language:           "en",
		AllowedAccessTiers: []string{"free"},
		Country:            "DE",
		ExcludeIDs:         []string{idRomanceDisliked.String()},
	})
	if err != nil {
		t.Fatalf("Search: %v", err)
	}
	if searchRes.Model != ModelSearch {
		t.Fatalf("Search model = %q, want %q", searchRes.Model, ModelSearch)
	}
	if len(searchRes.Items) != 2 || searchRes.Items[0].ID != idMechaCandidate.String() {
		t.Fatalf("expected affinity-boosted idMechaCandidate #1 in Search, got %+v", searchRes.Items)
	}
}

func TestIntegration_GDPRErasureEndToEnd(t *testing.T) {
	env := requireClickHouse(t)
	if env.pgURL == "" {
		t.Skip("USER_INTELLIGENCE_TEST_URL not set; skipping Postgres + ClickHouse GDPR E2E test")
	}
	ctx := context.Background()

	pgPool, err := pgxpool.New(ctx, env.pgURL)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pgPool.Close()

	chStore, chDB := openTestStore(t, env, env.cluster != "")
	writer := NewWriter(func() *Store { return chStore }, quietLogger())

	schema := "ui_ch_gdpr_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:10]
	t.Cleanup(func() {
		_, _ = pgPool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	})

	now := utcDay(time.Now()).AddDate(0, 0, -1).Add(12 * time.Hour)
	eng, err := embedded.New(ctx, embedded.Config{
		Schema:         schema,
		Logger:         quietLogger(),
		Now:            func() time.Time { return now.Add(time.Minute) },
		ActivityWriter: writer,
		ActivityEraser: chStore,
	}, embedded.Deps{Postgres: pgPool})
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	defer eng.Close(context.Background())

	scope := "site-gdpr"
	ui := eng.Scope(scope)
	userID := uuid.NewString()
	visitorToken := "anon_tok_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	contentID := uuid.NewString()

	// 1. Record anonymous content activity, identify visitor -> user, record signed-in activity.
	if _, err := ui.RecordEvent(ctx, behavior.EventInput{
		Event:       behavior.KindContentViewed,
		AnonymousID: visitorToken,
		Subject:     &behavior.Subject{System: "contentkit", Type: "gallery", ID: contentID},
		OccurredAt:  now,
		Properties:  map[string]any{"domain": "gdpr.test", "language": "en"},
	}); err != nil {
		t.Fatalf("RecordEvent anonymous: %v", err)
	}
	if _, err := ui.Identify(ctx, visitorToken, userID); err != nil {
		t.Fatalf("Identify: %v", err)
	}
	if _, err := ui.RecordEvent(ctx, behavior.EventInput{
		Event:      behavior.KindContentProgress,
		UserID:     userID,
		Subject:    &behavior.Subject{System: "contentkit", Type: "gallery", ID: contentID},
		OccurredAt: now.Add(20 * time.Second),
		Properties: map[string]any{"domain": "gdpr.test", "language": "en", "active_ms": 20000, "furthest": 10, "current": 10, "length": 10, "unit": "page"},
	}); err != nil {
		t.Fatalf("RecordEvent signed-in: %v", err)
	}
	if err := writer.Flush(ctx); err != nil {
		t.Fatalf("writer.Flush: %v", err)
	}

	acctUUID := activity.SubjectUUID(scope, userID, nil)
	anonUUID := activity.SubjectUUID(scope, "", behavior.HashVisitor(scope, visitorToken))
	subjects := []uuid.UUID{acctUUID, anonUUID}

	// Both subjects visible before erasure.
	before, err := chStore.Outcomes(ctx, scope, activity.DefaultThresholds, subjects, nil, utcDay(now), utcDay(now).AddDate(0, 0, 1))
	if err != nil {
		t.Fatalf("Outcomes before erase: %v", err)
	}
	if len(before) != 2 {
		t.Fatalf("expected 2 outcomes before erasure (anon + acct), got %d", len(before))
	}

	// 2. EraseUser via embedded.Engine -> immediate ClickHouse read suppression!
	if err := ui.EraseUser(ctx, userID); err != nil {
		t.Fatalf("EraseUser: %v", err)
	}
	suppressed, err := chStore.Outcomes(ctx, scope, activity.DefaultThresholds, subjects, nil, utcDay(now), utcDay(now).AddDate(0, 0, 1))
	if err != nil {
		t.Fatalf("Outcomes after erase: %v", err)
	}
	if len(suppressed) != 0 {
		t.Fatalf("expected 0 outcomes immediately after EraseUser (read-time suppression), got %d", len(suppressed))
	}

	// 3. DeleteErased removes underlying activity rows completely (0 rows remain).
	newest, err := chStore.DeleteErased(ctx, scope, time.Time{})
	if err != nil {
		t.Fatalf("DeleteErased: %v", err)
	}
	if newest.IsZero() {
		t.Fatal("expected non-zero newest erasure timestamp from DeleteErased")
	}

	rows, err := chStore.Conn().Query(ctx,
		fmt.Sprintf("SELECT count() FROM %s.activity WHERE tenant = ? AND subject IN ?", chDB),
		scope, uuidStrings(subjects),
	)
	if err != nil {
		t.Fatalf("count remaining activity: %v", err)
	}
	defer rows.Close()
	var remaining uint64
	if rows.Next() {
		if err := rows.Scan(&remaining); err != nil {
			t.Fatalf("scan count: %v", err)
		}
	}
	if remaining != 0 {
		t.Fatalf("expected 0 rows remaining in activity after DeleteErased, got %d", remaining)
	}
}

func TestIntegration_SubjectExclusionsAndDiscoveryFlags(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()
	st, _ := openTestStore(t, env, env.cluster != "")

	scope := "scope-excl"
	now := utcDay(time.Now()).AddDate(0, 0, -1).Add(12 * time.Hour)
	day1 := utcDay(now).AddDate(0, 0, -2)
	day2 := utcDay(now)

	idSeen := uuid.New()
	idHidden := uuid.New()
	idUnhidden := uuid.New()
	idFresh := uuid.New()

	cat := &memCatalog{}
	pub := day1
	if err := cat.Upsert(ctx, scope,
		catalog.Item{System: "contentkit", Type: "gallery", ID: idSeen.String(), Title: "Nebula Seen", Tags: []string{"sci-fi"}, Language: "en", PublishedAt: &pub, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: idHidden.String(), Title: "Nebula Hidden", Tags: []string{"sci-fi"}, Language: "en", PublishedAt: &pub, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: idUnhidden.String(), Title: "Nebula Unhidden", Tags: []string{"sci-fi"}, Language: "en", PublishedAt: &pub, Active: true},
		catalog.Item{System: "contentkit", Type: "gallery", ID: idFresh.String(), Title: "Nebula Fresh", Tags: []string{"sci-fi"}, Language: "en", PublishedAt: &pub, Active: true},
	); err != nil {
		t.Fatal(err)
	}

	userID := uuid.NewString()
	acct := activity.SubjectUUID(scope, userID, nil)
	anonToken := "anon_excl_visitor_token_1234567890"
	anon := activity.SubjectUUID(scope, "", behavior.HashVisitor(scope, anonToken))
	other := uuid.New()

	rows := []activity.Row{
		// Popularity baseline so ClickHouse Rankings is warm for all 4 items.
		{Subject: other, At: day2.Add(time.Hour), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idSeen, Domain: "e.test", Language: "en", Access: activity.AccessAccount},
		{Subject: other, At: day2.Add(time.Hour), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idHidden, Domain: "e.test", Language: "en", Access: activity.AccessAccount},
		{Subject: other, At: day2.Add(time.Hour), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idUnhidden, Domain: "e.test", Language: "en", Access: activity.AccessAccount},
		{Subject: other, At: day2.Add(time.Hour), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idFresh, Domain: "e.test", Language: "en", Access: activity.AccessAccount},

		// Anonymous subject opened idSeen (folded into account via link!).
		{Subject: anon, At: day1.Add(2 * time.Hour), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: idSeen, Domain: "e.test", Language: "en", Access: activity.AccessAnonymous},
		// Account hid idHidden on day1.
		{Subject: acct, At: day1.Add(3 * time.Hour), Action: activity.ActionHide, ContentKind: "gallery", ContentID: idHidden, Domain: "e.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		// Account hid idUnhidden on day1, then unhid (value=0) on day2 -> must reappear!
		{Subject: acct, At: day1.Add(4 * time.Hour), Action: activity.ActionHide, ContentKind: "gallery", ContentID: idUnhidden, Domain: "e.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: acct, At: day2.Add(4 * time.Hour), Action: activity.ActionHide, ContentKind: "gallery", ContentID: idUnhidden, Domain: "e.test", Language: "en", Access: activity.AccessAccount, Value: 0},
	}
	if _, err := st.Insert(ctx, scope, rows); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	if err := st.RebuildDay(ctx, scope, activity.DefaultThresholds, day2, nil, activity.Audience{}, now); err != nil {
		t.Fatalf("RebuildDay: %v", err)
	}

	links := []activity.Link{{Anonymous: anon, Account: acct}}
	from := day1.AddDate(0, 0, -1)
	to := day2.AddDate(0, 0, 1)

	seen, hidden, err := st.SubjectExclusions(ctx, scope, []uuid.UUID{acct}, links, from, to, true, true, MaxExcludedContentIDs)
	if err != nil {
		t.Fatalf("SubjectExclusions: %v", err)
	}
	if _, ok := seen[idSeen]; !ok {
		t.Fatalf("expected linked anonymous open idSeen in seen map: %v", seen)
	}
	if _, ok := seen[idHidden]; ok {
		t.Fatalf("hide-only item should not be in seen map: %v", seen)
	}
	if _, ok := hidden[idHidden]; !ok {
		t.Fatalf("expected idHidden in hidden map: %v", hidden)
	}
	if _, ok := hidden[idUnhidden]; ok {
		t.Fatalf("cross-day unhidden item must NOT be in hidden map: %v", hidden)
	}

	rec := NewRecommender(
		func() *Store { return st },
		cat,
		nil,
		WithRecommenderNow(func() time.Time { return now }),
		WithRecommenderDomain("e.test"),
		WithRecommenderLinks(func(_ context.Context, _ string, _ time.Time) ([]activity.Link, error) {
			return links, nil
		}),
	)

	hasID := func(items []recommend.RankedItem, id uuid.UUID) bool {
		want := id.String()
		for _, it := range items {
			if it.ID == want {
				return true
			}
		}
		return false
	}

	// Rankings with ExcludeSeen + ExcludeHidden drops idSeen & idHidden, keeps idUnhidden & idFresh.
	rankRes, err := rec.Rankings(ctx, scope, recommend.RankingsQuery{
		UserID: userID, Language: "en", ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil || rankRes.Model != ModelPopularity {
		t.Fatalf("Rankings: model=%q err=%v", rankRes.Model, err)
	}
	if hasID(rankRes.Items, idSeen) || hasID(rankRes.Items, idHidden) || !hasID(rankRes.Items, idUnhidden) || !hasID(rankRes.Items, idFresh) {
		t.Fatalf("unexpected Rankings items: %+v", rankRes.Items)
	}

	// Recommend with ExcludeSeen + ExcludeHidden drops idSeen & idHidden, keeps idUnhidden & idFresh.
	recRes, err := rec.Recommend(ctx, scope, recommend.RecommendQuery{
		UserID: userID, Language: "en", ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil || recRes.Model != ModelAffinity {
		t.Fatalf("Recommend: model=%q err=%v", recRes.Model, err)
	}
	if hasID(recRes.Items, idSeen) || hasID(recRes.Items, idHidden) || !hasID(recRes.Items, idUnhidden) || !hasID(recRes.Items, idFresh) {
		t.Fatalf("unexpected Recommend items: %+v", recRes.Items)
	}

	// Search with ExcludeSeen + ExcludeHidden drops idSeen & idHidden, keeps idUnhidden & idFresh.
	sRes, err := rec.Search(ctx, scope, recommend.SearchQuery{
		Query: "Nebula", UserID: userID, Language: "en", ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil || sRes.Model != ModelSearch {
		t.Fatalf("Search: model=%q err=%v", sRes.Model, err)
	}
	if hasID(sRes.Items, idSeen) || hasID(sRes.Items, idHidden) || !hasID(sRes.Items, idUnhidden) || !hasID(sRes.Items, idFresh) {
		t.Fatalf("unexpected Search items: %+v", sRes.Items)
	}

	// GDPR erasure immediately suppresses exclusions for erased subject.
	if err := st.Erase(ctx, scope, []uuid.UUID{acct, anon}, now); err != nil {
		t.Fatalf("Erase: %v", err)
	}
	seenAfter, hiddenAfter, err := st.SubjectExclusions(ctx, scope, []uuid.UUID{acct}, links, from, to, true, true, MaxExcludedContentIDs)
	if err != nil {
		t.Fatalf("SubjectExclusions after erase: %v", err)
	}
	if len(seenAfter) != 0 || len(hiddenAfter) != 0 {
		t.Fatalf("expected empty exclusions after erasure, got seen=%v hidden=%v", seenAfter, hiddenAfter)
	}
}
