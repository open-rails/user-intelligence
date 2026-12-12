package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/migratekit/chmigrate"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	catalogpg "github.com/open-rails/user-intelligence/catalog/postgres"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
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

func TestIntegration_MigrationUpgrade0001To0002(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()

	admin, err := Open(Config{
		Addr:     env.addr,
		Database: "default",
		Username: env.user,
		Password: env.password,
	})
	if err != nil {
		t.Fatalf("Open admin: %v", err)
	}
	defer admin.Close()

	// 1. Standalone 0001 -> seed v1 row -> MigrateStandalone (applies 0002) -> CheckSchema + v1 row preserved.
	standaloneDB := uniqueDBName("ui_upg_solo")
	t.Cleanup(func() {
		_ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+standaloneDB+" SYNC")
	})
	if err := CreateDatabase(ctx, admin, standaloneDB, ""); err != nil {
		t.Fatalf("CreateDatabase standalone: %v", err)
	}
	singleSteps, err := loadMigrations(false)
	if err != nil {
		t.Fatalf("loadMigrations(false): %v", err)
	}
	for _, stmt := range splitSQL(renderStandaloneSQL(singleSteps[0].Content, standaloneDB, "")) {
		if err := admin.Exec(ctx, stmt); err != nil {
			t.Fatalf("apply 0001 standalone: %v", err)
		}
	}
	v1Subj := uuid.New()
	v1Content := uuid.New()
	now := utcDay(time.Now()).Add(-12 * time.Hour)
	if err := admin.Exec(ctx,
		`INSERT INTO `+standaloneDB+`.activity (tenant, subject, ts, action, content_kind, content_id, domain, language, access, utc_offset, request_id, surface, position, active_ms, furthest, current, length, unit, value, reason, query, results)
VALUES (?, ?, ?, 'open', 'gallery', ?, 'v1.test', 'en', 'account', 0, '00000000-0000-0000-0000-000000000000', 'home', 0, 0, 0, 0, 0, '', 0, '', '', [])`,
		"site-v1", v1Subj.String(), now.UTC().Format(tsLayout), v1Content.String(),
	); err != nil {
		t.Fatalf("insert v1 row: %v", err)
	}
	if err := MigrateStandalone(ctx, admin, standaloneDB, "", false); err != nil {
		t.Fatalf("MigrateStandalone 0001->0002: %v", err)
	}
	if err := CheckSchema(ctx, admin, standaloneDB); err != nil {
		t.Fatalf("CheckSchema after standalone upgrade: %v", err)
	}
	soloConn, err := Open(Config{Addr: env.addr, Database: standaloneDB, Username: env.user, Password: env.password})
	if err != nil {
		t.Fatalf("Open soloConn: %v", err)
	}
	defer soloConn.Close()
	soloStore, err := NewStore(soloConn, standaloneDB)
	if err != nil {
		t.Fatalf("NewStore solo: %v", err)
	}
	v1Page, err := soloStore.ListEvents(ctx, "site-v1", behavior.ListEventsOptions{UserID: v1Subj.String()}, nil)
	if err != nil || len(v1Page.Items) != 1 || v1Page.Items[0].Event != "open" {
		t.Fatalf("v1 row after 0002 upgrade = %+v, err=%v", v1Page, err)
	}

	// 2. Replicated Migrate 0001 -> 0002 via chmigrate Postgres ledger.
	if env.pgURL != "" {
		pgPool, err := pgxpool.New(ctx, env.pgURL)
		if err != nil {
			t.Fatalf("pgxpool.New: %v", err)
		}
		defer pgPool.Close()

		repDB := uniqueDBName("ui_upg_rep")
		t.Cleanup(func() {
			dropSQL := "DROP DATABASE IF EXISTS " + repDB
			if env.cluster != "" {
				dropSQL += " ON CLUSTER " + env.cluster
			}
			dropSQL += " SYNC"
			_ = admin.Exec(context.Background(), dropSQL)
		})
		if err := CreateDatabase(ctx, admin, repDB, env.cluster); err != nil {
			t.Fatalf("CreateDatabase rep: %v", err)
		}
		cfg := Config{
			Addr:      env.addr,
			Database:  repDB,
			Username:  env.user,
			Password:  env.password,
			Cluster:   env.cluster,
			LedgerApp: "ui_upg_" + repDB,
		}
		repSteps, err := loadMigrations(cfg.isReplicated())
		if err != nil {
			t.Fatalf("loadMigrations(rep): %v", err)
		}
		sqlDB := stdlib.OpenDBFromPool(pgPool)
		defer sqlDB.Close()
		m := chmigrate.New(&chmigrate.Config{
			ClientAddr: env.addr,
			Database:   repDB,
			Username:   env.user,
			Password:   env.password,
			Cluster:    env.cluster,
			App:        cfg.LedgerApp,
			PostgresDB: sqlDB,
		})
		if err := m.ApplyMigrations(ctx, repSteps[:1]); err != nil {
			m.Close()
			t.Fatalf("apply 0001 replicated: %v", err)
		}
		m.Close()

		// Now run full Migrate (applies 0002) and verify CheckSchema passes!
		if err := Migrate(ctx, pgPool, cfg); err != nil {
			t.Fatalf("Migrate 0001->0002 replicated: %v", err)
		}
		if err := CheckSchema(ctx, admin, repDB); err != nil {
			t.Fatalf("CheckSchema after replicated upgrade: %v", err)
		}
	}
}

func TestIntegration_UnifiedEventsFunnelsSearchConversionsAndAudienceDaily(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()
	st, _ := openTestStore(t, env, env.cluster != "")

	scope := "site-unified"
	day1 := utcDay(time.Now()).AddDate(0, 0, -2)
	day2 := day1.AddDate(0, 0, 1)
	t1 := day1.Add(10 * time.Hour)
	t2 := day2.Add(11 * time.Hour)

	alice := uuid.New()
	bob := uuid.New()
	charlie := uuid.New()
	erasedUser := uuid.New()
	anonAliceTok := "vis_alice_0123456789abcdef01234567"
	anonAliceHash := behavior.HashVisitor(scope, anonAliceTok)
	anonAliceUUID := activity.SubjectUUID(scope, "", anonAliceHash)
	links := []activity.Link{{Anonymous: anonAliceUUID, Account: alice}}

	contentA := uuid.New()
	contentB := uuid.New()

	sc, err := behavior.NewSchema(behavior.SchemaSpec{
		Rules: []behavior.EventRule{
			{
				Event:               "lesson_watched",
				Signal:              behavior.SignalProgress,
				Completed:           true,
				ExtractReadingState: true,
				PropertyMap:         &behavior.PropertyMap{Length: "total_secs", Unit: "unit_kind"},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSchema: %v", err)
	}

	mustRow := func(in behavior.EventInput) activity.Row {
		t.Helper()
		in.Scope = scope
		val, err := behavior.Validate(in)
		if err != nil {
			t.Fatalf("Validate(%s): %v", in.Event, err)
		}
		row, _, ok := activity.FromValidatedEventWithSchema(sc, val, val.OccurredAt)
		if !ok {
			t.Fatalf("FromValidatedEventWithSchema(%s) = false", in.Event)
		}
		return row
	}

	pos1 := 1
	pos2 := 2
	rc0 := 0
	rc3 := 3

	rows := []activity.Row{
		// Alice: anonymous pricing page -> CTA -> signed-in checkout_paid (with duplicate idempotency_key!)
		mustRow(behavior.EventInput{
			Event: behavior.KindPageViewed, AnonymousID: anonAliceTok,
			Path: "/pricing/pro", Country: "US", UTMSource: "google", UTMCampaign: "q4",
			DeviceClass: behavior.DeviceDesktop, OccurredAt: t1,
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindCTAClicked, AnonymousID: anonAliceTok,
			Path: "/pricing/pro", Country: "US", UTMSource: "google", UTMCampaign: "q4",
			Properties: map[string]any{"cta": "start_pro"}, OccurredAt: t1.Add(5 * time.Minute),
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindCheckoutPaid, UserID: alice.String(), SignedIn: true,
			Country: "US", UTMSource: "google", UTMCampaign: "q4", ProductKey: "pro",
			IdempotencyKey: "ord_alice_1", Value: behavior.Float64(49.50), ValueCurrency: "USD",
			Properties: map[string]any{"event_type": "subscription_started"}, OccurredAt: t1.Add(15 * time.Minute),
		}),
		// Duplicate delivery of same idempotency_key must dedup in Conversions!
		mustRow(behavior.EventInput{
			Event: behavior.KindCheckoutPaid, UserID: alice.String(), SignedIn: true,
			Country: "US", UTMSource: "google", UTMCampaign: "q4", ProductKey: "pro",
			IdempotencyKey: "ord_alice_1", Value: behavior.Float64(49.50), ValueCurrency: "USD",
			OccurredAt: t1.Add(15*time.Minute + 2*time.Second),
		}),
		// Custom event with PropertyMap + ZSTD properties.
		mustRow(behavior.EventInput{
			Event: "lesson_watched", UserID: alice.String(), SignedIn: true,
			Subject:    &behavior.Subject{System: "lms", Type: "video", ID: contentA.String()},
			Properties: map[string]any{"domain": "learn.test", "language": "en", "total_secs": 120, "unit_kind": "second", "chapter": "intro"},
			OccurredAt: t1.Add(20 * time.Minute),
		}),

		// Bob: enters funnel on day2, clicks CTA, does NOT convert within 1h window (converts 3h later!).
		mustRow(behavior.EventInput{
			Event: behavior.KindPageViewed, UserID: bob.String(), SignedIn: true,
			Path: "/pricing/basic", Country: "US", UTMSource: "google", UTMCampaign: "q4",
			OccurredAt: t2,
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindCTAClicked, UserID: bob.String(), SignedIn: true,
			Path: "/pricing/basic", Country: "US", UTMSource: "google", UTMCampaign: "q4",
			Properties: map[string]any{"cta": "start_pro"}, OccurredAt: t2.Add(10 * time.Minute),
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindCheckoutPaid, UserID: bob.String(), SignedIn: true,
			Country: "US", UTMSource: "google", UTMCampaign: "q4", ProductKey: "basic",
			IdempotencyKey: "ord_bob_1", Value: behavior.Float64(19.00), ValueCurrency: "USD",
			OccurredAt: t2.Add(3 * time.Hour),
		}),

		// Charlie: background server-only billing conversion on day1 (NO content activity!) -> must NOT skew audience_daily!
		mustRow(behavior.EventInput{
			Event: behavior.KindCommerceSubscriptionRenew, UserID: charlie.String(),
			Value: behavior.Float64(25.00), ValueCurrency: "USD",
			Properties: map[string]any{"domain": "learn.test", "language": "en"},
			OccurredAt: t1.Add(30 * time.Minute),
		}),

		// Erased user: enters funnel + converts + searches -> must be completely excluded after Erase!
		mustRow(behavior.EventInput{
			Event: behavior.KindPageViewed, UserID: erasedUser.String(), SignedIn: true,
			Path: "/pricing/pro", Country: "US", UTMSource: "google", UTMCampaign: "q4",
			OccurredAt: t1,
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindCTAClicked, UserID: erasedUser.String(), SignedIn: true,
			Path: "/pricing/pro", Country: "US", UTMSource: "google", UTMCampaign: "q4",
			Properties: map[string]any{"cta": "start_pro"}, OccurredAt: t1.Add(time.Minute),
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindCheckoutPaid, UserID: erasedUser.String(), SignedIn: true,
			Country: "US", UTMSource: "google", UTMCampaign: "q4",
			Value: behavior.Float64(99.00), ValueCurrency: "USD", OccurredAt: t1.Add(2 * time.Minute),
		}),

		// Search analytics: 3 searches (1 zero-result, 2 with results; 1 clicked at pos 2, 1 clicked at pos 1).
		mustRow(behavior.EventInput{
			Event: behavior.KindSearchPerformed, UserID: alice.String(),
			RequestID: "req_s_1", ResultCount: &rc3, Surface: "search",
			Properties: map[string]any{"query": "golang"}, OccurredAt: t1.Add(40 * time.Minute),
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindSearchResultClicked, UserID: alice.String(),
			ItemID: contentB.String(), RequestID: "req_s_1", Position: &pos2, Surface: "search",
			OccurredAt: t1.Add(40*time.Minute + 5*time.Second),
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindSearchPerformed, UserID: bob.String(),
			RequestID: "req_s_2", ResultCount: &rc3, Surface: "search",
			Properties: map[string]any{"query": "clickhouse"}, OccurredAt: t1.Add(41 * time.Minute),
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindSearchResultClicked, UserID: bob.String(),
			ItemID: contentA.String(), RequestID: "req_s_2", Position: &pos1, Surface: "search",
			OccurredAt: t1.Add(41*time.Minute + 3*time.Second),
		}),
		mustRow(behavior.EventInput{
			Event: behavior.KindSearchPerformed, UserID: bob.String(),
			RequestID: "req_s_3", ResultCount: &rc0, Surface: "search",
			Properties: map[string]any{"query": "  NoMatchQuery  "}, OccurredAt: t1.Add(42 * time.Minute),
		}),
	}

	if n, err := st.Insert(ctx, scope, rows); err != nil || n != len(rows) {
		t.Fatalf("Insert = (%d, %v), want (%d, nil)", n, err, len(rows))
	}
	// Erase erasedUser immediately.
	if err := st.Erase(ctx, scope, []uuid.UUID{erasedUser}, t2.Add(time.Hour)); err != nil {
		t.Fatalf("Erase: %v", err)
	}

	// 1. audience_daily must count ONLY Alice (lesson_watched=progress + search), NOT Charlie (billing conversion)!
	if err := st.RebuildDay(ctx, scope, activity.DefaultThresholds, day1, links, activity.Audience{}, time.Now().UTC()); err != nil {
		t.Fatalf("RebuildDay(day1): %v", err)
	}
	activeDays, err := st.ActiveDays(ctx, scope, day1, day2)
	if err != nil {
		t.Fatalf("ActiveDays: %v", err)
	}
	// Alice is active on learn.test (lesson_watched) and '' (search); Bob is active on '' (search).
	// Charlie only had ActionConversion on learn.test and MUST NOT appear in audience_daily!
	var totalLearnTest uint64
	for _, cnt := range activeDays[day1] {
		totalLearnTest += cnt
	}
	// Alice (learn.test + '' = 2 site buckets) + Bob ('' = 1 site bucket) = 3; Charlie would have made it 4!
	if totalLearnTest != 3 {
		t.Fatalf("ActiveDays[day1] = %+v (sum=%d), want 3 (billing conversion must not skew audience_daily)", activeDays[day1], totalLearnTest)
	}

	// 2. ListEvents: keyset pagination, ui_links stitching, _meta stripped back into top-level fields.
	page1, err := st.ListEvents(ctx, scope, behavior.ListEventsOptions{
		UserID: alice.String(),
		Limit:  2,
	}, links)
	if err != nil || len(page1.Items) != 2 || !page1.HasMore || page1.NextCursor == "" {
		t.Fatalf("ListEvents page1 = %+v, err=%v", page1, err)
	}
	var allAlice []behavior.Event
	allAlice = append(allAlice, page1.Items...)
	cur := page1.NextCursor
	for cur != "" {
		next, err := st.ListEvents(ctx, scope, behavior.ListEventsOptions{
			UserID: alice.String(),
			Limit:  2,
			Cursor: cur,
		}, links)
		if err != nil {
			t.Fatalf("ListEvents next: %v", err)
		}
		allAlice = append(allAlice, next.Items...)
		cur = next.NextCursor
	}
	// Alice has 7 events total (2 anon stitched + 2 checkout_paid + 1 lesson_watched + 1 search + 1 search_result_clicked).
	if len(allAlice) != 7 {
		t.Fatalf("stitched ListEvents(alice) = %d items, want 7", len(allAlice))
	}
	var foundLesson, foundAnonPage bool
	for _, ev := range allAlice {
		if _, leaked := ev.Properties["_meta"]; leaked {
			t.Fatalf("_meta leaked in ListEvents: %+v", ev.Properties)
		}
		if ev.Event == "lesson_watched" && ev.Subject != nil && ev.Subject.System == "lms" && ev.Properties["chapter"] == "intro" {
			foundLesson = true
		}
		if ev.Event == behavior.KindPageViewed && ev.UserID == alice.String() && ev.Path == "/pricing/pro" && ev.Country == "US" && ev.UTMSource == "google" {
			foundAnonPage = true
		}
	}
	if !foundLesson || !foundAnonPage {
		t.Fatalf("ListEvents round-trip failed: foundLesson=%v foundAnonPage=%v", foundLesson, foundAnonPage)
	}

	// 3. EvaluateFunnel: windowFunnel('strict_once') + ui_links + global/step filters + day & hour grain + erasure!
	funnelRes, err := st.EvaluateFunnel(ctx, journey.EvaluateFunnelParams{
		Scope:         scope,
		WindowSeconds: 3600, // 1h window: Alice converts in 15m, Bob converts in 3h (out of window!)
		From:          day1,
		To:            day2.AddDate(0, 0, 1),
		Grain:         "day",
		Country:       "US",
		Source:        "google",
		Campaign:      "q4",
		Steps: []journey.FunnelStepDef{
			{Name: "Pricing", Event: "page_viewed", Path: "/pricing*"},
			{Name: "CTA", Event: "cta_clicked", CTA: "start_pro"},
			{Name: "Paid", Event: "checkout_paid"},
		},
	}, links)
	if err != nil {
		t.Fatalf("EvaluateFunnel(day): %v", err)
	}
	// Overall: Pricing=2 (alice, bob; erasedUser excluded), CTA=2 (alice, bob), Paid=1 (alice only; bob outside 1h window!).
	if len(funnelRes.Steps) != 3 || funnelRes.Steps[0].Actors != 2 || funnelRes.Steps[1].Actors != 2 || funnelRes.Steps[2].Actors != 1 {
		t.Fatalf("EvaluateFunnel overall steps = %+v, want [2, 2, 1]", funnelRes.Steps)
	}
	if len(funnelRes.Buckets) != 2 {
		t.Fatalf("EvaluateFunnel day buckets = %d, want 2: %+v", len(funnelRes.Buckets), funnelRes.Buckets)
	}
	if funnelRes.Buckets[0].Steps[0].Actors != 1 || funnelRes.Buckets[0].Steps[2].Actors != 1 {
		t.Fatalf("day1 bucket = %+v, want [1, 1, 1]", funnelRes.Buckets[0].Steps)
	}
	if funnelRes.Buckets[1].Steps[0].Actors != 1 || funnelRes.Buckets[1].Steps[1].Actors != 1 || funnelRes.Buckets[1].Steps[2].Actors != 0 {
		t.Fatalf("day2 bucket = %+v, want [1, 1, 0]", funnelRes.Buckets[1].Steps)
	}

	// Hour grain check.
	hourRes, err := st.EvaluateFunnel(ctx, journey.EvaluateFunnelParams{
		Scope:         scope,
		WindowSeconds: 3600,
		From:          day1,
		To:            day2.AddDate(0, 0, 1),
		Grain:         "hour",
		Steps: []journey.FunnelStepDef{
			{Name: "Pricing", Event: "page_viewed", Path: "/pricing*"},
			{Name: "Paid", Event: "checkout_paid"},
		},
	}, links)
	if err != nil || len(hourRes.Buckets) != 2 {
		t.Fatalf("EvaluateFunnel(hour) buckets=%d err=%v", len(hourRes.Buckets), err)
	}

	// 4. HasMatchingEvent: fast PK lookup + subject filter + erasure.
	hasAlice, err := st.HasMatchingEvent(ctx, activity.HasMatchingEventQuery{
		Scope:         scope,
		UserID:        alice.String(),
		Events:        []behavior.Kind{"lesson_watched"},
		SubjectSystem: "lms",
		SubjectType:   "video",
		SubjectID:     contentA.String(),
		Since:         day1,
	})
	if err != nil || !hasAlice {
		t.Fatalf("HasMatchingEvent(alice lesson_watched) = (%v, %v), want (true, nil)", hasAlice, err)
	}
	hasErased, err := st.HasMatchingEvent(ctx, activity.HasMatchingEventQuery{
		Scope:  scope,
		UserID: erasedUser.String(),
		Events: []behavior.Kind{behavior.KindCheckoutPaid},
		Since:  day1,
	})
	if err != nil || hasErased {
		t.Fatalf("HasMatchingEvent(erasedUser) = (%v, %v), want (false, nil)", hasErased, err)
	}

	// 5. SubjectsMatchingEvent: ui_links + MinCount + erasure.
	matchedSubjs, err := st.SubjectsMatchingEvent(ctx, activity.SubjectsMatchingEventQuery{
		Scope:    scope,
		Event:    behavior.KindCTAClicked,
		Since:    day1,
		MinCount: 1,
		Links:    links,
	})
	if err != nil || len(matchedSubjs) != 2 {
		t.Fatalf("SubjectsMatchingEvent(cta_clicked) = %v, err=%v, want [alice, bob]", matchedSubjs, err)
	}

	// 6. Conversions: idempotency dedup (Alice's duplicate ord_alice_1 counted ONCE!), erasedUser excluded!
	convs, err := st.Conversions(ctx, activity.ConversionsQuery{
		Scope:            scope,
		Since:            day1,
		Before:           day2.AddDate(0, 0, 1),
		ConversionEvents: []string{"checkout_paid", "commerce.subscription_renewed"},
		Links:            links,
	})
	if err != nil {
		t.Fatalf("Conversions: %v", err)
	}
	// Expect 3 deduplicated conversions: Alice (49.50), Charlie (25.00), Bob (19.00).
	if len(convs) != 3 {
		t.Fatalf("Conversions = %+v (len=%d), want 3 deduplicated rows", convs, len(convs))
	}

	// 7. SearchAnalytics: 3 searches, 1 zero-result ("nomatchquery"), 2 clicked searches (pos 2 & pos 1 -> avg 1.5, MRR (0.5+1.0)/3 = 0.5).
	sa, err := st.SearchAnalytics(ctx, scope, behavior.SearchAnalyticsOptions{
		Since: day1,
		Until: day2,
	})
	if err != nil {
		t.Fatalf("SearchAnalytics: %v", err)
	}
	if sa.TotalSearches != 3 || sa.ZeroResultSearches != 1 || sa.AttributedClicks != 2 ||
		math.Abs(sa.ClickThroughRate-(2.0/3.0)) > 1e-6 ||
		math.Abs(sa.AverageClickPosition-1.5) > 1e-6 ||
		math.Abs(sa.MRR-0.5) > 1e-6 ||
		len(sa.TopNoResultQueries) != 1 || sa.TopNoResultQueries[0].Query != "nomatchquery" {
		t.Fatalf("unexpected SearchAnalytics: %+v", sa)
	}
	if len(sa.TopQueries) != 3 {
		t.Fatalf("unexpected TopQueries (want 3): %+v", sa.TopQueries)
	}
	topByQ := map[string]behavior.TopSearchQuery{}
	for _, tq := range sa.TopQueries {
		topByQ[tq.Query] = tq
	}
	if q := topByQ["golang"]; q.Count != 1 || q.ZeroResultCount != 0 || q.AttributedClicks != 1 || math.Abs(q.ClickThroughRate-1.0) > 1e-6 {
		t.Fatalf("unexpected TopQueries[golang]: %+v", q)
	}
	if q := topByQ["clickhouse"]; q.Count != 1 || q.ZeroResultCount != 0 || q.AttributedClicks != 1 || math.Abs(q.ClickThroughRate-1.0) > 1e-6 {
		t.Fatalf("unexpected TopQueries[clickhouse]: %+v", q)
	}
	if q := topByQ["nomatchquery"]; q.Count != 1 || q.ZeroResultCount != 1 || q.AttributedClicks != 0 || q.ClickThroughRate != 0 {
		t.Fatalf("unexpected TopQueries[nomatchquery]: %+v", q)
	}

	// 8. EventUsage: aggregates non-erased events, unique subjects (users + anonymous), by_kind, by_surface, daily.
	eu, err := st.EventUsage(ctx, scope, behavior.EventUsageOptions{
		Since: day1,
		Until: day2,
	})
	if err != nil {
		t.Fatalf("EventUsage: %v", err)
	}
	if eu.Scope != scope || eu.TotalEvents == 0 || eu.UniqueSubjects == 0 || len(eu.ByKind) == 0 || len(eu.BySurface) == 0 || len(eu.Daily) == 0 {
		t.Fatalf("unexpected EventUsage: %+v", eu)
	}
	var dailySearches int64
	for _, b := range eu.Daily {
		dailySearches += b.Searches
	}
	if dailySearches != 3 {
		t.Fatalf("EventUsage daily searches = %d, want 3 (daily=%+v)", dailySearches, eu.Daily)
	}
}

func TestIntegration_EmbeddedUnifiedZeroPostgresBehaviorWritesAndGDPR(t *testing.T) {
	env := requireClickHouse(t)
	if env.pgURL == "" {
		t.Skip("USER_INTELLIGENCE_TEST_URL not set; skipping embedded Postgres+ClickHouse unified test")
	}
	ctx := context.Background()

	pgPool, err := pgxpool.New(ctx, env.pgURL)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pgPool.Close()

	chStore, _ := openTestStore(t, env, env.cluster != "")
	writer := NewWriter(func() *Store { return chStore }, quietLogger())

	schema := "ui_ch_unif_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:10]
	t.Cleanup(func() {
		_, _ = pgPool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	})

	now := utcDay(time.Now()).AddDate(0, 0, -1).Add(14 * time.Hour)
	eng, err := embedded.New(ctx, embedded.Config{
		Schema:         schema,
		Logger:         quietLogger(),
		Now:            func() time.Time { return now },
		ActivityWriter: writer,
		ActivityEraser: chStore, // auto-detects ActivityEvents (EventQueryStore)!
	}, embedded.Deps{Postgres: pgPool})
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	defer eng.Close(context.Background())

	scope := "site-e2e"
	ui := eng.Scope(scope)
	alice := uuid.NewString()
	bob := uuid.NewString()

	for _, uid := range []string{alice, bob} {
		if _, err := ui.UpsertProfile(ctx, client.ProfileUpsert{
			UserID: uid,
			Traits: map[string]any{"cohort": "beta"},
			Consent: &profiles.Consent{
				EmailMarketing:    true,
				ProactiveOutreach: true,
			},
		}); err != nil {
			t.Fatalf("UpsertProfile(%s): %v", uid, err)
		}
	}

	// Register custom rule via client SDK (persisted to PG behavior_event_schemas!).
	if _, err := ui.RegisterEventSchema(ctx, behavior.EventRule{
		Event:  "custom_milestone",
		Signal: behavior.SignalPositive,
		Weight: 3.0,
	}); err != nil {
		t.Fatalf("RegisterEventSchema: %v", err)
	}

	// Record funnel + commerce + custom events through embedded client -> 100% ClickHouse, ZERO PG behavior_events!
	if _, err := ui.RecordEvents(ctx,
		behavior.EventInput{Event: behavior.KindCTAClicked, UserID: alice, Path: "/pricing", OccurredAt: now.Add(-10 * time.Minute)},
		behavior.EventInput{Event: "custom_milestone", UserID: alice, OccurredAt: now.Add(-5 * time.Minute)},
		behavior.EventInput{Event: behavior.KindCheckoutPaid, UserID: alice, Value: behavior.Float64(39.0), ValueCurrency: "USD", OccurredAt: now.Add(-2 * time.Minute)},
		behavior.EventInput{Event: behavior.KindCTAClicked, UserID: bob, Path: "/pricing", OccurredAt: now.Add(-8 * time.Minute)},
	); err != nil {
		t.Fatalf("RecordEvents: %v", err)
	}
	if err := writer.Flush(ctx); err != nil {
		t.Fatalf("writer.Flush: %v", err)
	}

	// Prove ZERO rows in PostgreSQL behavior_events!
	var pgBehaviorCount int64
	if err := pgPool.QueryRow(ctx, `SELECT count(*) FROM `+schema+`.behavior_events WHERE scope=$1`, scope).Scan(&pgBehaviorCount); err != nil {
		t.Fatalf("count pg behavior_events: %v", err)
	}
	if pgBehaviorCount != 0 {
		t.Fatalf("expected 0 rows in PG behavior_events when ClickHouse attached, got %d", pgBehaviorCount)
	}

	// QuerySegments resolves HasEvent/NotEvent via ClickHouse EventResolver!
	segPage, err := ui.QuerySegments(ctx, profiles.SegmentQuery{
		HasEvent: &profiles.SegmentEventFilter{Event: "cta_clicked", WithinSeconds: 3600},
		NotEvent: &profiles.SegmentEventFilter{Event: "checkout_paid", WithinSeconds: 3600},
	})
	if err != nil {
		t.Fatalf("QuerySegments: %v", err)
	}
	if len(segPage.Items) != 1 || segPage.Items[0].UserID != bob {
		t.Fatalf("QuerySegments = %+v, want only bob", segPage.Items)
	}

	// Outbox Dispatch aborts Alice via ClickHouse abort_if_event!
	dispRes, err := eng.Outbox().Dispatch(ctx, scope, outbox.DispatchRequest{
		ID:             "abort-ch-1",
		UserID:         alice,
		Channel:        outbox.ChannelInbox,
		Category:       "recovery.cart",
		Classification: outbox.ClassificationOutreach,
		Title:          "Still thinking?",
		Guardrails: &outbox.GuardrailPolicy{
			AbortIfEvent: &outbox.AbortIfEvent{
				Events: []behavior.Kind{behavior.KindCheckoutPaid},
				Since:  now.Add(-time.Hour),
			},
		},
	})
	if err != nil {
		t.Fatalf("Outbox.Dispatch: %v", err)
	}
	if dispRes.Decision != outbox.DecisionAborted {
		t.Fatalf("Outbox.Dispatch(alice) = %+v, want DecisionAborted via ClickHouse", dispRes)
	}

	// Atomic GDPR EraseUser erases Alice's custom/funnel/commerce events from ClickHouse reads immediately!
	if err := ui.EraseUser(ctx, alice); err != nil {
		t.Fatalf("EraseUser(alice): %v", err)
	}
	aliceEvents, err := ui.ListEvents(ctx, behavior.ListEventsOptions{UserID: alice})
	if err != nil {
		t.Fatalf("ListEvents(alice after erase): %v", err)
	}
	if len(aliceEvents.Items) != 0 {
		t.Fatalf("expected 0 ClickHouse events for erased Alice, got %+v", aliceEvents.Items)
	}
}

type boundedHydrationSpy struct {
	*catalogpg.Store
	listCalls           atomic.Int64
	listByIDsCalls      atomic.Int64
	listKindsCalls      atomic.Int64
	browseCalls         atomic.Int64
	countAndFacetsCalls atomic.Int64
}

func (s *boundedHydrationSpy) List(ctx context.Context, scope string, filter catalog.ListFilter) (catalog.ItemPage, error) {
	s.listCalls.Add(1)
	return s.Store.List(ctx, scope, filter)
}

func (s *boundedHydrationSpy) ListByIDs(ctx context.Context, scope string, ids []string, filter catalog.ListFilter) ([]catalog.Item, error) {
	s.listByIDsCalls.Add(1)
	return s.Store.ListByIDs(ctx, scope, ids, filter)
}

func (s *boundedHydrationSpy) ListKinds(ctx context.Context, scope, system string) ([]string, error) {
	s.listKindsCalls.Add(1)
	return s.Store.ListKinds(ctx, scope, system)
}

func (s *boundedHydrationSpy) Browse(ctx context.Context, scope string, q catalog.BrowseQuery) (catalog.BrowseResult, error) {
	s.browseCalls.Add(1)
	return s.Store.Browse(ctx, scope, q)
}

func (s *boundedHydrationSpy) CountAndFacets(ctx context.Context, scope string, q catalog.BrowseQuery) (int, map[string][]catalog.FacetCount, error) {
	s.countAndFacetsCalls.Add(1)
	return s.Store.CountAndFacets(ctx, scope, q)
}

func TestIntegration_DiscoveryCompletenessAllTimeRangeSimilarAndBoundedHydration(t *testing.T) {
	env := requireClickHouse(t)
	if env.pgURL == "" {
		t.Skip("USER_INTELLIGENCE_TEST_URL not set; skipping Postgres + ClickHouse discovery completeness test")
	}
	ctx := context.Background()

	pgPool, err := pgxpool.New(ctx, env.pgURL)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pgPool.Close()

	schema := "ui_ch_disc_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:10]
	t.Cleanup(func() {
		_, _ = pgPool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	})
	if err := catalogpg.Migrate(ctx, pgPool, schema); err != nil {
		t.Fatalf("catalogpg.Migrate: %v", err)
	}
	pgCat, err := catalogpg.New(pgPool, catalogpg.Config{Schema: schema})
	if err != nil {
		t.Fatalf("catalogpg.New: %v", err)
	}
	spyCat := &boundedHydrationSpy{Store: pgCat}

	st, chDB := openTestStore(t, env, env.cluster != "")
	scope := "site-disc-complete"
	now := utcDay(time.Now()).Add(12 * time.Hour)
	today := utcDay(now)
	oldDay := today.AddDate(0, 0, -150) // >90 days ago (outside rolling MaxRankingsWindow!)

	idOldChampion := uuid.New()
	idRecentHot := uuid.New()
	idCoEngaged := uuid.New()
	idCoFiltered := uuid.New()
	idCoHidden := uuid.New()
	idCoSeen := uuid.New()
	idMetaOnly := uuid.New()
	idSeedInactive := uuid.New()

	tOld := oldDay
	tMid := today.AddDate(0, 0, -20)
	tNew := today.AddDate(0, 0, -1)

	if err := pgCat.Upsert(ctx, scope,
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idOldChampion.String(), Title: "Ancient Champion",
			Tags: []string{"classic"}, Creators: []string{"old_master"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 300},
			PublishedAt: &tOld, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idRecentHot.String(), Title: "Recent Spark",
			Tags: []string{"action"}, Creators: []string{"nova"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 80},
			PublishedAt: &tNew, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idCoEngaged.String(), Title: "CoEngaged Gem",
			Tags: []string{"mystery"}, Creators: []string{"other_author"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 150},
			PublishedAt: &tMid, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idCoFiltered.String(), Title: "CoEngaged Mature",
			Tags: []string{"mystery"}, Creators: []string{"other_author"}, Language: "en",
			Facets: map[string][]string{"rating": {"r18"}}, NumericFacets: map[string]float64{"pages": 90},
			PublishedAt: &tMid, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idCoHidden.String(), Title: "CoEngaged Hidden",
			Tags: []string{"mystery"}, Creators: []string{"other_author"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 70},
			PublishedAt: &tMid, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idCoSeen.String(), Title: "CoEngaged Seen",
			Tags: []string{"mystery"}, Creators: []string{"other_author"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 60},
			PublishedAt: &tMid, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idMetaOnly.String(), Title: "Meta Similar Only",
			Tags: []string{"mecha"}, Creators: []string{"rin"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 40},
			PublishedAt: &tMid, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: idSeedInactive.String(), Title: "Archived Seed",
			Tags: []string{"mecha"}, Creators: []string{"rin"}, Language: "en",
			Facets: map[string][]string{"rating": {"all_ages"}}, NumericFacets: map[string]float64{"pages": 50},
			PublishedAt: &tOld, Active: false, // inactive seed must still work!
		},
	); err != nil {
		t.Fatalf("pgCat.Upsert: %v", err)
	}

	// Seed historical content_daily >90 days ago (with two generations to verify latest-generation dedup)
	// plus today's content_daily so idOldChampion wins AllTime/[oldDay, oldDay+2d), while idRecentHot wins 7d.
	genOld1 := oldDay.Add(1 * time.Hour)
	genOld2 := oldDay.Add(2 * time.Hour)
	genToday := today.Add(2 * time.Hour)
	insertDaily := `INSERT INTO ` + chDB + `.content_daily (tenant, domain, language, day, content_kind, content_id, audience, class, reaction, reason, people, generation) VALUES (?, ?, ?, toDate(?), ?, toUUID(?), ?, ?, ?, ?, ?, ?)`
	for _, row := range []struct {
		day    time.Time
		cid    uuid.UUID
		people uint32
		gen    time.Time
	}{
		// Stale generation (must be ignored by max(generation)!)
		{oldDay, idRecentHot, 999, genOld1},
		// Latest generation for oldDay: idOldChampion dominates with 50 favorites.
		{oldDay, idOldChampion, 50, genOld2},
		// Today: idRecentHot has 5 favorites.
		{today, idRecentHot, 5, genToday},
	} {
		if err := st.conn.Exec(ctx, insertDaily,
			scope, "disc.test", "en", row.day.Format(time.DateOnly),
			"gallery", row.cid.String(), true, activity.ClassComplete, activity.ReactionFavorite, "", row.people, row.gen,
		); err != nil {
			t.Fatalf("insert content_daily: %v", err)
		}
	}

	// Seed ClickHouse activity for co-engagement (3 readers of idSeedInactive also read idCoEngaged, idCoFiltered, idCoHidden, idCoSeen)
	// and viewer exclusions (viewer saw idCoSeen and hid idCoHidden).
	viewer := uuid.New()
	r1, r2, r3 := uuid.New(), uuid.New(), uuid.New()
	var actRows []activity.Row
	for _, reader := range []uuid.UUID{r1, r2, r3} {
		for _, cid := range []uuid.UUID{idSeedInactive, idCoEngaged, idCoFiltered, idCoHidden, idCoSeen} {
			actRows = append(actRows, activity.Row{
				Subject: reader, At: now.Add(-2 * time.Hour), Action: activity.ActionOpen,
				ContentKind: "gallery", ContentID: cid, Domain: "disc.test", Language: "en", Access: activity.AccessAccount,
			})
		}
	}
	actRows = append(actRows,
		activity.Row{
			Subject: viewer, At: now.Add(-1 * time.Hour), Action: activity.ActionOpen,
			ContentKind: "gallery", ContentID: idCoSeen, Domain: "disc.test", Language: "en", Access: activity.AccessAccount,
		},
		activity.Row{
			Subject: viewer, At: now.Add(-30 * time.Minute), Action: activity.ActionHide, Value: 1,
			ContentKind: "gallery", ContentID: idCoHidden, Domain: "disc.test", Language: "en", Access: activity.AccessAccount,
		},
	)
	if _, err := st.Insert(ctx, scope, actRows); err != nil {
		t.Fatalf("st.Insert: %v", err)
	}

	rec := NewRecommender(
		func() *Store { return st },
		spyCat,
		nil,
		WithRecommenderNow(func() time.Time { return now }),
		WithRecommenderDomain("disc.test"),
	)

	// 1. AllTime rankings finds >90-day idOldChampion #1 via bounded ListByIDs (zero Store.List full scan!).
	allTimeRes, err := rec.Rankings(ctx, scope, recommend.RankingsQuery{
		System:          "contentkit",
		AllTime:         true,
		Language:        "en",
		Limit:           2,
		Offset:          0,
		FacetsRequested: []string{"rating", "tags"},
	})
	if err != nil {
		t.Fatalf("Rankings(AllTime): %v", err)
	}
	if allTimeRes.Model != ModelPopularity || allTimeRes.Total != 7 || !allTimeRes.HasMore {
		t.Fatalf("Rankings(AllTime) envelope unexpected: model=%s total=%d hasMore=%v", allTimeRes.Model, allTimeRes.Total, allTimeRes.HasMore)
	}
	if len(allTimeRes.Items) != 2 || allTimeRes.Items[0].ID != idOldChampion.String() || allTimeRes.Items[0].Reason != "popular_all_time" {
		t.Fatalf("Rankings(AllTime) items = %+v, want idOldChampion #1", allTimeRes.Items)
	}
	if spyCat.listCalls.Load() != 0 || spyCat.listByIDsCalls.Load() == 0 || spyCat.listKindsCalls.Load() == 0 || spyCat.countAndFacetsCalls.Load() == 0 {
		t.Fatalf("expected bounded ListByIDs hydration without Store.List scan: list=%d listByIDs=%d listKinds=%d countFacets=%d",
			spyCat.listCalls.Load(), spyCat.listByIDsCalls.Load(), spyCat.listKindsCalls.Load(), spyCat.countAndFacetsCalls.Load())
	}

	// 2. Explicit calendar range [oldDay, oldDay+2d) (>90d ago, no 90d cap!) ranks idOldChampion #1 and ignores today's idRecentHot.
	rangeFrom := oldDay
	rangeTo := oldDay.AddDate(0, 0, 2)
	rangeRes, err := rec.Rankings(ctx, scope, recommend.RankingsQuery{
		System:   "contentkit",
		From:     &rangeFrom,
		To:       &rangeTo,
		Language: "en",
		Limit:    1,
	})
	if err != nil {
		t.Fatalf("Rankings(From/To): %v", err)
	}
	if len(rangeRes.Items) != 1 || rangeRes.Items[0].ID != idOldChampion.String() || rangeRes.Items[0].Reason != "popular_range" {
		t.Fatalf("Rankings(From/To) = %+v, want idOldChampion", rangeRes)
	}

	// 3. Similar on inactive seed blends ClickHouse co-engagement (co_readers=3 >= 2) with metadata similarity,
	// enforces Filter (rating=all_ages excludes idCoFiltered), excludes already-constrained FacetEq keys
	// (rating=all_ages must NOT drag in unrelated idOldChampion/idRecentHot), and enforces ExcludeSeen + ExcludeHidden!
	simRes, err := rec.Similar(ctx, scope, recommend.SimilarQuery{
		System:          "contentkit",
		Type:            "gallery",
		ID:              idSeedInactive.String(),
		UserID:          viewer.String(),
		ExcludeSeen:     true,
		ExcludeHidden:   true,
		Filter:          &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
		FacetsRequested: []string{"tags"},
		Limit:           10,
	})
	if err != nil {
		t.Fatalf("Similar: %v", err)
	}
	if simRes.Model != ModelSimilar || simRes.Total != 2 || simRes.HasMore {
		t.Fatalf("Similar envelope unexpected: %+v", simRes)
	}
	var sawCoEngaged, sawMetaOnly bool
	for _, it := range simRes.Items {
		switch it.ID {
		case idCoEngaged.String():
			sawCoEngaged = true
			if it.Reason != "co_engaged" {
				t.Fatalf("expected co_engaged reason for idCoEngaged, got %q", it.Reason)
			}
		case idMetaOnly.String():
			sawMetaOnly = true
		case idCoFiltered.String(), idCoHidden.String(), idCoSeen.String(), idSeedInactive.String(), idOldChampion.String(), idRecentHot.String():
			t.Fatalf("unexpected excluded/filtered/unrelated item in Similar: %s", it.ID)
		}
	}
	if !sawCoEngaged || !sawMetaOnly {
		t.Fatalf("expected both idCoEngaged and idMetaOnly in Similar, got %+v", simRes.Items)
	}
	// Top 2 must be idMetaOnly & idCoEngaged.
	top2 := map[string]bool{simRes.Items[0].ID: true, simRes.Items[1].ID: true}
	if !top2[idCoEngaged.String()] || !top2[idMetaOnly.String()] {
		t.Fatalf("expected idMetaOnly and idCoEngaged in top 2, got %+v", simRes.Items)
	}
	if _, err := rec.Similar(ctx, scope, recommend.SimilarQuery{
		System: "contentkit", Type: "gallery", ID: uuid.NewString(),
	}); !errors.Is(err, recommend.ErrNotFound) {
		t.Fatalf("expected recommend.ErrNotFound for missing seed, got %v", err)
	}

	// 4. Empty-query Search with sort: popular_all, newest, numeric:pages:desc + Offset + FacetCounts.
	popAllSearch, err := rec.Search(ctx, scope, recommend.SearchQuery{
		System:          "contentkit",
		Sort:            recommend.SortPopularAll,
		Language:        "en",
		Limit:           1,
		Offset:          0,
		FacetsRequested: []string{"rating"},
	})
	if err != nil {
		t.Fatalf("Search(sort=popular_all): %v", err)
	}
	if popAllSearch.Model != ModelSearch || popAllSearch.Total != 7 || !popAllSearch.HasMore || popAllSearch.Items[0].ID != idOldChampion.String() {
		t.Fatalf("Search(sort=popular_all) = %+v", popAllSearch)
	}

	numBrowse, err := rec.Search(ctx, scope, recommend.SearchQuery{
		System:          "contentkit",
		Sort:            "numeric:pages:desc",
		Limit:           2,
		Offset:          1,
		FacetsRequested: []string{"rating", "kind"},
	})
	if err != nil {
		t.Fatalf("Search(sort=numeric:pages:desc): %v", err)
	}
	if numBrowse.Total != 7 || !numBrowse.HasMore || len(numBrowse.Items) != 2 || numBrowse.Items[0].ID != idCoEngaged.String() {
		t.Fatalf("Search(sort=numeric:pages:desc, offset=1) = %+v (want idCoEngaged at offset 1 after 300-page idOldChampion)", numBrowse)
	}
	if spyCat.browseCalls.Load() == 0 {
		t.Fatal("expected DiscoveryStore.Browse to be invoked for SQL-sorted empty-query Search")
	}
}

func TestIntegration_MigrationUpgrade0002To0003(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()

	admin, err := Open(Config{
		Addr:     env.addr,
		Database: "default",
		Username: env.user,
		Password: env.password,
	})
	if err != nil {
		t.Fatalf("Open admin: %v", err)
	}
	defer admin.Close()

	// 1. Standalone 0001+0002 -> seed v2 row -> MigrateStandalone (applies 0003) -> CheckSchema + version_id round-trip!
	standaloneDB := uniqueDBName("ui_upg3_solo")
	t.Cleanup(func() {
		_ = admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+standaloneDB+" SYNC")
	})
	if err := CreateDatabase(ctx, admin, standaloneDB, ""); err != nil {
		t.Fatalf("CreateDatabase standalone: %v", err)
	}
	singleSteps, err := loadMigrations(false)
	if err != nil {
		t.Fatalf("loadMigrations(false): %v", err)
	}
	for _, step := range singleSteps[:2] {
		for _, stmt := range splitSQL(renderStandaloneSQL(step.Content, standaloneDB, "")) {
			if err := admin.Exec(ctx, stmt); err != nil {
				t.Fatalf("apply %s standalone: %v", step.Name, err)
			}
		}
	}
	v2Subj := uuid.New()
	v2Content := uuid.New()
	now := utcDay(time.Now()).Add(-12 * time.Hour)
	if err := admin.Exec(ctx,
		`INSERT INTO `+standaloneDB+`.activity (tenant, subject, ts, action, content_kind, content_id, domain, language, access, utc_offset, request_id, surface, position, active_ms, furthest, current, length, unit, value, reason, query, results, event_id, event, signal, currency, amount, properties)
VALUES (?, ?, ?, 'open', 'gallery', ?, 'v2.test', 'en', 'account', 0, '00000000-0000-0000-0000-000000000000', 'home', 0, 0, 0, 0, 0, '', 0, '', '', [], 'ev-v2-1', 'content_viewed', 'open', '', 0, '')`,
		"site-v2", v2Subj.String(), now.UTC().Format(tsLayout), v2Content.String(),
	); err != nil {
		t.Fatalf("insert v2 row: %v", err)
	}
	if err := MigrateStandalone(ctx, admin, standaloneDB, "", false); err != nil {
		t.Fatalf("MigrateStandalone 0002->0003: %v", err)
	}
	if err := CheckSchema(ctx, admin, standaloneDB); err != nil {
		t.Fatalf("CheckSchema after standalone 0003 upgrade: %v", err)
	}

	soloConn, err := Open(Config{Addr: env.addr, Database: standaloneDB, Username: env.user, Password: env.password})
	if err != nil {
		t.Fatalf("Open soloConn: %v", err)
	}
	defer soloConn.Close()
	soloStore, err := NewStore(soloConn, standaloneDB)
	if err != nil {
		t.Fatalf("NewStore solo: %v", err)
	}
	v3Content := uuid.New()
	if _, err := soloStore.Insert(ctx, "site-v2", []activity.Row{{
		Subject:     v2Subj,
		At:          now.Add(time.Minute),
		Action:      activity.ActionProgress,
		ContentKind: "gallery",
		ContentID:   v3Content,
		VersionID:   "rev-2026-12-10",
		Access:      activity.AccessAccount,
		ActiveMS:    5000,
		Furthest:    3,
		Current:     3,
		Length:      10,
		Unit:        activity.UnitPage,
	}}); err != nil {
		t.Fatalf("Insert v3 row with VersionID: %v", err)
	}
	var gotVersion string
	rows, err := soloConn.Query(ctx, `SELECT version_id FROM `+standaloneDB+`.activity WHERE tenant = ? AND content_id = ?`, "site-v2", v3Content.String())
	if err != nil {
		t.Fatalf("query version_id: %v", err)
	}
	if rows.Next() {
		if err := rows.Scan(&gotVersion); err != nil {
			rows.Close()
			t.Fatalf("scan version_id: %v", err)
		}
	}
	rows.Close()
	if gotVersion != "rev-2026-12-10" {
		t.Fatalf("version_id round-trip = %q, want %q", gotVersion, "rev-2026-12-10")
	}

	// 2. Replicated Migrate 0002 -> 0003 via chmigrate Postgres ledger.
	if env.pgURL != "" {
		pgPool, err := pgxpool.New(ctx, env.pgURL)
		if err != nil {
			t.Fatalf("pgxpool.New: %v", err)
		}
		defer pgPool.Close()

		repDB := uniqueDBName("ui_upg3_rep")
		t.Cleanup(func() {
			dropSQL := "DROP DATABASE IF EXISTS " + repDB
			if env.cluster != "" {
				dropSQL += " ON CLUSTER " + env.cluster
			}
			dropSQL += " SYNC"
			_ = admin.Exec(context.Background(), dropSQL)
		})
		if err := CreateDatabase(ctx, admin, repDB, env.cluster); err != nil {
			t.Fatalf("CreateDatabase rep: %v", err)
		}
		cfg := Config{
			Addr:      env.addr,
			Database:  repDB,
			Username:  env.user,
			Password:  env.password,
			Cluster:   env.cluster,
			LedgerApp: "ui_upg3_" + repDB,
		}
		repSteps, err := loadMigrations(cfg.isReplicated())
		if err != nil {
			t.Fatalf("loadMigrations(rep): %v", err)
		}
		sqlDB := stdlib.OpenDBFromPool(pgPool)
		defer sqlDB.Close()
		m := chmigrate.New(&chmigrate.Config{
			ClientAddr: env.addr,
			Database:   repDB,
			Username:   env.user,
			Password:   env.password,
			Cluster:    env.cluster,
			App:        cfg.LedgerApp,
			PostgresDB: sqlDB,
		})
		if err := m.ApplyMigrations(ctx, repSteps[:2]); err != nil {
			m.Close()
			t.Fatalf("apply 0001+0002 replicated: %v", err)
		}
		m.Close()

		if err := Migrate(ctx, pgPool, cfg); err != nil {
			t.Fatalf("Migrate 0002->0003 replicated: %v", err)
		}
		if err := CheckSchema(ctx, admin, repDB); err != nil {
			t.Fatalf("CheckSchema after replicated 0003 upgrade: %v", err)
		}
	}
}

func TestIntegration_OutcomePaceGuardAndIndependentReactions(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()
	st, _ := openTestStore(t, env, env.cluster != "")

	scope := "scope-outcome-fixes"
	day := utcDay(time.Now()).AddDate(0, 0, -2).Add(12 * time.Hour)
	u := uuid.New()

	cDay2Resume := uuid.New()
	cIntroSkip := uuid.New()
	cVideo2x := uuid.New()
	cFavThenLike := uuid.New()
	cFavLikeUnfav := uuid.New()
	cHideUnhideFav := uuid.New()
	cHideUnhideDislike := uuid.New()

	rows := []activity.Row{
		// 1. Day-2 resume: opens at page 80 -> reads to page 100 in 32s (only 20 pages advancement * 1.5s = 30s!) -> complete!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cDay2Resume, VersionID: "v1", Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(2 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: cDay2Resume, VersionID: "v1", Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 2000, Furthest: 80, Current: 80, Length: 100, Unit: activity.UnitPage},
		{Subject: u, At: day.Add(34 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: cDay2Resume, VersionID: "v1", Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 30000, Furthest: 100, Current: 100, Length: 100, Unit: activity.UnitPage},

		// 2. Intro-skip video: 300s video, skips 90s intro, watches 90->280s in 80s (>= 190 * 400ms = 76s) -> complete!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "video", ContentID: cIntroSkip, VersionID: "enc-2", Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(5 * time.Second), Action: activity.ActionProgress, ContentKind: "video", ContentID: cIntroSkip, VersionID: "enc-2", Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 5000, Furthest: 90, Current: 90, Length: 300, Unit: activity.UnitSecond},
		{Subject: u, At: day.Add(85 * time.Second), Action: activity.ActionProgress, ContentKind: "video", ContentID: cIntroSkip, VersionID: "enc-2", Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 75000, Furthest: 280, Current: 280, Length: 300, Unit: activity.UnitSecond},

		// 3. 2x video playback (400ms threshold): 90/100s in 40s (>= 90 * 400ms = 36s; previously failed at 500ms = 45s!) -> complete!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "video", ContentID: cVideo2x, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(40 * time.Second), Action: activity.ActionProgress, ContentKind: "video", ContentID: cVideo2x, Domain: "d.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 40000, Furthest: 90, Current: 90, Length: 100, Unit: activity.UnitSecond},

		// 4. Favorite then Like: liking a favorited item MUST keep 'favorite' (not downgrade to 'like')!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cFavThenLike, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(1 * time.Second), Action: activity.ActionFavorite, ContentKind: "gallery", ContentID: cFavThenLike, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: u, At: day.Add(2 * time.Second), Action: activity.ActionReaction, ContentKind: "gallery", ContentID: cFavThenLike, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},

		// 5. Favorite + Like + Unfavorite: unfavoriting MUST preserve active 'like'!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cFavLikeUnfav, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(1 * time.Second), Action: activity.ActionFavorite, ContentKind: "gallery", ContentID: cFavLikeUnfav, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: u, At: day.Add(2 * time.Second), Action: activity.ActionReaction, ContentKind: "gallery", ContentID: cFavLikeUnfav, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: u, At: day.Add(3 * time.Second), Action: activity.ActionFavorite, ContentKind: "gallery", ContentID: cFavLikeUnfav, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 0},

		// 6. Favorite + Hide + Unhide: unhiding falls back cleanly to active 'favorite'!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cHideUnhideFav, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(1 * time.Second), Action: activity.ActionFavorite, ContentKind: "gallery", ContentID: cHideUnhideFav, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: u, At: day.Add(2 * time.Second), Action: activity.ActionHide, ContentKind: "gallery", ContentID: cHideUnhideFav, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1, Reason: "spam"},
		{Subject: u, At: day.Add(3 * time.Second), Action: activity.ActionHide, ContentKind: "gallery", ContentID: cHideUnhideFav, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 0},

		// 7. Dislike(not_into) + Hide + Unhide: unhiding falls back cleanly to 'dislike' with reason 'not_into'!
		{Subject: u, At: day, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: cHideUnhideDislike, Domain: "d.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: day.Add(1 * time.Second), Action: activity.ActionReaction, ContentKind: "gallery", ContentID: cHideUnhideDislike, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: -1, Reason: activity.NotInto},
		{Subject: u, At: day.Add(2 * time.Second), Action: activity.ActionHide, ContentKind: "gallery", ContentID: cHideUnhideDislike, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: u, At: day.Add(3 * time.Second), Action: activity.ActionHide, ContentKind: "gallery", ContentID: cHideUnhideDislike, Domain: "d.test", Language: "en", Access: activity.AccessAccount, Value: 0},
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
	check(cDay2Resume, activity.ClassComplete, "", "")
	check(cIntroSkip, activity.ClassComplete, "", "")
	check(cVideo2x, activity.ClassComplete, "", "")
	check(cFavThenLike, activity.ClassNeutral, activity.ReactionFavorite, "")
	check(cFavLikeUnfav, activity.ClassNeutral, activity.ReactionLike, "")
	check(cHideUnhideFav, activity.ClassNeutral, activity.ReactionFavorite, "")
	check(cHideUnhideDislike, activity.ClassNeutral, activity.ReactionDislike, activity.NotInto)

	// Per-kind threshold override via OutcomesWithQuery: stricter video SecondTime (500ms) downgrades cVideo2x (40s for 90s) to neutral while keeping gallery complete!
	strictOut, err := st.OutcomesWithQuery(ctx, activity.OutcomesQuery{
		Scope:      scope,
		Thresholds: activity.DefaultThresholds,
		KindThresholds: map[string]activity.Thresholds{
			"video": {SecondTime: 500 * time.Millisecond},
		},
		Subjects: []uuid.UUID{u},
		From:     utcDay(day),
		To:       utcDay(day).AddDate(0, 0, 1),
	})
	if err != nil {
		t.Fatalf("OutcomesWithQuery: %v", err)
	}
	strictByID := map[uuid.UUID]activity.Outcome{}
	for _, o := range strictOut {
		strictByID[o.ContentID] = o
	}
	if strictByID[cVideo2x].Class != activity.ClassNeutral {
		t.Fatalf("strict video kind threshold: cVideo2x class = %q, want neutral", strictByID[cVideo2x].Class)
	}
	if strictByID[cDay2Resume].Class != activity.ClassComplete {
		t.Fatalf("strict video kind threshold must not affect gallery: cDay2Resume class = %q, want complete", strictByID[cDay2Resume].Class)
	}
}

func TestIntegration_ForgetHistoryClearsExclusionsWithoutErasingAccount(t *testing.T) {
	env := requireClickHouse(t)
	ctx := context.Background()
	st, _ := openTestStore(t, env, env.cluster != "")

	scope := "scope-forget"
	now := utcDay(time.Now()).AddDate(0, 0, -1).Add(12 * time.Hour)
	u := uuid.New()
	g1 := uuid.New()
	g2 := uuid.New()
	v1 := uuid.New()

	rows := []activity.Row{
		// g1: open + progress + hide + favorite (Forget(g1) must clear open/progress/hide while preserving favorite!)
		{Subject: u, At: now, Action: activity.ActionOpen, ContentKind: "gallery", ContentID: g1, Domain: "f.test", Language: "en", Access: activity.AccessAccount},
		{Subject: u, At: now.Add(5 * time.Second), Action: activity.ActionProgress, ContentKind: "gallery", ContentID: g1, Domain: "f.test", Language: "en", Access: activity.AccessAccount, ActiveMS: 5000, Furthest: 5, Current: 5, Length: 10, Unit: activity.UnitPage},
		{Subject: u, At: now.Add(6 * time.Second), Action: activity.ActionHide, ContentKind: "gallery", ContentID: g1, Domain: "f.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		{Subject: u, At: now.Add(7 * time.Second), Action: activity.ActionFavorite, ContentKind: "gallery", ContentID: g1, Domain: "f.test", Language: "en", Access: activity.AccessAccount, Value: 1},
		// g2: open (gallery)
		{Subject: u, At: now.Add(10 * time.Second), Action: activity.ActionOpen, ContentKind: "gallery", ContentID: g2, Domain: "f.test", Language: "en", Access: activity.AccessAccount},
		// v1: open (video)
		{Subject: u, At: now.Add(12 * time.Second), Action: activity.ActionOpen, ContentKind: "video", ContentID: v1, Domain: "f.test", Language: "en", Access: activity.AccessAccount},
	}
	if _, err := st.Insert(ctx, scope, rows); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	from := utcDay(now).AddDate(0, 0, -1)
	to := utcDay(now).AddDate(0, 0, 2)

	// 1. Before Forget: g1, g2, v1 are seen; g1 is hidden.
	seen, hidden, err := st.SubjectExclusions(ctx, scope, []uuid.UUID{u}, nil, from, to, true, true, MaxExcludedContentIDs)
	if err != nil {
		t.Fatalf("SubjectExclusions before: %v", err)
	}
	if len(seen) != 3 || len(hidden) != 1 {
		t.Fatalf("before Forget: seen=%v hidden=%v, want 3 seen / 1 hidden", seen, hidden)
	}

	// 2. Forget single item g1: g1 removed from seen & hidden; g2 & v1 still seen; favorite on g1 preserved!
	if err := st.Forget(ctx, scope, []uuid.UUID{u}, "", []uuid.UUID{g1}); err != nil {
		t.Fatalf("Forget(g1): %v", err)
	}
	seen, hidden, err = st.SubjectExclusions(ctx, scope, []uuid.UUID{u}, nil, from, to, true, true, MaxExcludedContentIDs)
	if err != nil {
		t.Fatalf("SubjectExclusions after Forget(g1): %v", err)
	}
	if _, ok := seen[g1]; ok {
		t.Fatalf("g1 still in seen after Forget(g1)")
	}
	if _, ok := hidden[g1]; ok {
		t.Fatalf("g1 still in hidden after Forget(g1)")
	}
	if _, ok := seen[g2]; !ok {
		t.Fatalf("g2 missing from seen after Forget(g1)")
	}
	if _, ok := seen[v1]; !ok {
		t.Fatalf("v1 missing from seen after Forget(g1)")
	}

	// Verify favorite on g1 was NOT erased (account still alive, non-reading reaction preserved).
	outcomes, err := st.Outcomes(ctx, scope, activity.DefaultThresholds, []uuid.UUID{u}, nil, utcDay(now), utcDay(now).AddDate(0, 0, 1))
	if err != nil {
		t.Fatalf("Outcomes after Forget(g1): %v", err)
	}
	foundG1Fav := false
	for _, o := range outcomes {
		if o.ContentID == g1 && o.Reaction == activity.ReactionFavorite && o.Class == activity.ClassNone {
			foundG1Fav = true
		}
	}
	if !foundG1Fav {
		t.Fatalf("expected g1 favorite preserved after Forget(g1), got outcomes=%+v", outcomes)
	}

	// 3. Forget by kind "gallery": clears g2 while keeping v1 (video)!
	if err := st.Forget(ctx, scope, []uuid.UUID{u}, "gallery", nil); err != nil {
		t.Fatalf("Forget(gallery): %v", err)
	}
	seen, _, err = st.SubjectExclusions(ctx, scope, []uuid.UUID{u}, nil, from, to, true, true, MaxExcludedContentIDs)
	if err != nil {
		t.Fatalf("SubjectExclusions after Forget(gallery): %v", err)
	}
	if _, ok := seen[g2]; ok {
		t.Fatalf("g2 still in seen after Forget(gallery)")
	}
	if _, ok := seen[v1]; !ok {
		t.Fatalf("v1 (video) should remain in seen after Forget(gallery)")
	}
}
