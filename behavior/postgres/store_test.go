package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/migratekit"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
)

const (
	alice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob   = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
	vtokA = "visitor_token_alpha_0123456789abcdef"
	vtokB = "visitor_token_bravo_fedcba9876543210"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func database(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL behavior tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_behavior_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})
	check(t, Migrate(t.Context(), pool, schema))
	db, err := sql.Open("pgx", url)
	check(t, err)
	defer db.Close()
	check(t, MigrateDB(t.Context(), db, schema))
	check(t, Validate(t.Context(), pool, schema))
	return pool, schema
}

func explainPlan(t *testing.T, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	var plan strings.Builder
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
			return err
		}
		rows, err := tx.Query(t.Context(), `EXPLAIN `+query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				return err
			}
			plan.WriteString(line)
			plan.WriteByte('\n')
		}
		return rows.Err()
	}))
	return plan.String()
}

func TestNewValidation(t *testing.T) {
	if _, err := New(nil, Config{Schema: "crm"}); !errors.Is(err, behavior.ErrInvalid) {
		t.Fatalf("nil pool: got %v, want ErrInvalid", err)
	}
	if err := Migrate(t.Context(), nil, "crm"); err == nil {
		t.Fatal("Migrate(nil pool) expected error")
	}
	if err := MigrateDB(t.Context(), nil, "crm"); err == nil {
		t.Fatal("MigrateDB(nil db) expected error")
	}
	if err := Validate(t.Context(), nil, "crm"); err == nil {
		t.Fatal("Validate(nil pool) expected error")
	}
}

func TestRecordBatchIdentifyListAndRecentSubjects(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	// 1. Anonymous events: one 40 days old (outside 30d backfill), two recent.
	oldEv, err := s.Record(t.Context(), behavior.EventInput{
		Scope:       "site",
		Event:       behavior.KindPageViewed,
		AnonymousID: vtokA,
		Surface:     "web",
		Properties:  map[string]any{"path": "/home", "ip": "1.2.3.4", "email": "drop@example.com"},
		OccurredAt:  now.Add(-40 * 24 * time.Hour),
	})
	check(t, err)
	if oldEv.UserID != "" || len(oldEv.VisitorHash) != 32 || !bytes.Equal(oldEv.VisitorHash, behavior.HashVisitor("site", vtokA)) {
		t.Fatalf("unexpected anonymous event: %+v", oldEv)
	}
	if _, hasIP := oldEv.Properties["ip"]; hasIP || oldEv.Properties["path"] != "/home" {
		t.Fatalf("PII not stripped on Record: %+v", oldEv.Properties)
	}

	batch, err := s.RecordBatch(t.Context(), []behavior.EventInput{
		{
			Scope:       "site",
			Event:       behavior.KindContentViewed,
			AnonymousID: vtokA,
			Subject:     &behavior.Subject{System: "contentkit", Type: "content", ID: "cnt_1"},
			Surface:     "reader",
			OccurredAt:  now.Add(-2 * time.Hour),
		},
		{
			Scope:       "site",
			Event:       behavior.KindContentProgress,
			AnonymousID: vtokA,
			Subject:     &behavior.Subject{System: "contentkit", Type: "content", ID: "cnt_1"},
			Surface:     "reader",
			Value:       behavior.Float64(0.85),
			OccurredAt:  now.Add(-time.Hour),
		},
	})
	check(t, err)
	if len(batch) != 2 {
		t.Fatalf("batch len = %d, want 2", len(batch))
	}

	// 2. Identify links vtokA -> alice and backfills only the 2 recent events (not the 40d-old one).
	backfilled, err := s.Identify(t.Context(), "site", strings.ToUpper(alice), vtokA)
	check(t, err)
	if backfilled != 2 {
		t.Fatalf("backfilled = %d, want 2", backfilled)
	}

	// Shared device protection: bob calling Identify with vtokA cannot steal alice's link.
	bobBackfilled, err := s.Identify(t.Context(), "site", bob, vtokA)
	check(t, err)
	if bobBackfilled != 0 {
		t.Fatalf("bob steal backfilled = %d, want 0", bobBackfilled)
	}

	// Subsequent trusted server event with vtokA automatically resolves alice's user_id!
	autoLinked, err := s.Record(t.Context(), behavior.EventInput{
		Scope:       "site",
		Event:       behavior.KindContentCompleted,
		AnonymousID: vtokA,
		Subject:     &behavior.Subject{System: "contentkit", Type: "content", ID: "cnt_2"},
		Surface:     "reader",
		Value:       behavior.Float64(1.0),
		OccurredAt:  now.Add(-10 * time.Minute),
	})
	check(t, err)
	if autoLinked.UserID != alice {
		t.Fatalf("auto-linked event user_id = %q, want %q", autoLinked.UserID, alice)
	}

	// Non-subject buying funnel event for alice.
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:      "site",
		Event:      behavior.KindCheckoutStarted,
		UserID:     alice,
		Surface:    "checkout",
		OccurredAt: now.Add(-5 * time.Minute),
	})
	check(t, err)

	// 3. ListByUser returns newest first and supports filters.
	allAlice, err := s.ListByUser(t.Context(), "site", alice, behavior.ListOptions{})
	check(t, err)
	if len(allAlice) != 4 || allAlice[0].Event != behavior.KindCheckoutStarted || allAlice[1].Event != behavior.KindContentCompleted {
		t.Fatalf("ListByUser all = %+v", allAlice)
	}
	readerOnly, err := s.ListByUser(t.Context(), "site", alice, behavior.ListOptions{
		Kinds:         []behavior.Kind{behavior.KindContentProgress, behavior.KindContentCompleted},
		SubjectSystem: "contentkit",
		Surface:       "reader",
	})
	check(t, err)
	if len(readerOnly) != 2 || readerOnly[0].Subject.ID != "cnt_2" || readerOnly[1].Subject.ID != "cnt_1" {
		t.Fatalf("ListByUser filtered = %+v", readerOnly)
	}

	// 4. RecentSubjects aggregates distinct subjects ordered by recency.
	recent, err := s.RecentSubjects(t.Context(), "site", alice, "contentkit", nil, 10)
	check(t, err)
	if len(recent) != 2 {
		t.Fatalf("RecentSubjects len = %d, want 2: %+v", len(recent), recent)
	}
	if recent[0].Subject.ID != "cnt_2" || recent[0].EventCount != 1 || recent[0].LastEvent != behavior.KindContentCompleted {
		t.Fatalf("RecentSubjects[0] = %+v", recent[0])
	}
	if recent[1].Subject.ID != "cnt_1" || recent[1].EventCount != 2 || recent[1].LastEvent != behavior.KindContentProgress || recent[1].LastValue == nil || *recent[1].LastValue != 0.85 {
		t.Fatalf("RecentSubjects[1] = %+v", recent[1])
	}
}

func TestIdempotencyItemIDAndAntiPoisoningCap(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	// 1. Idempotent Record + ItemID round-trip + ValueCurrency.
	first, err := s.Record(t.Context(), behavior.EventInput{
		Scope:          "site-a",
		Event:          behavior.KindCheckoutPaid,
		UserID:         alice,
		ItemID:         "plan_pro",
		Value:          behavior.Float64(19.99),
		ValueCurrency:  "usd",
		IdempotencyKey: "evt_idem_1",
		SignedIn:       true,
	})
	check(t, err)
	if first.ItemID != "plan_pro" || first.ValueCurrency != "USD" || first.IdempotencyKey != "evt_idem_1" {
		t.Fatalf("unexpected first event: %+v", first)
	}
	replay, err := s.Record(t.Context(), behavior.EventInput{
		Scope:          "site-a",
		Event:          behavior.KindCheckoutPaid,
		UserID:         alice,
		ItemID:         "plan_pro",
		Value:          behavior.Float64(19.99),
		ValueCurrency:  "USD",
		IdempotencyKey: "evt_idem_1",
		SignedIn:       true,
	})
	check(t, err)
	if replay.ID != first.ID {
		t.Fatalf("idempotent replay created duplicate row: %q vs %q", replay.ID, first.ID)
	}
	// Same idempotency key in another scope is independent.
	otherScope, err := s.Record(t.Context(), behavior.EventInput{
		Scope:          "site-b",
		Event:          behavior.KindCheckoutPaid,
		UserID:         alice,
		IdempotencyKey: "evt_idem_1",
	})
	check(t, err)
	if otherScope.ID == first.ID {
		t.Fatalf("cross-scope idempotency key collided")
	}

	// 2. RecordBatch idempotency (pre-existing + intra-batch duplicate).
	batchRes, err := s.RecordBatch(t.Context(), []behavior.EventInput{
		{Scope: "site-a", Event: behavior.KindCheckoutPaid, UserID: alice, IdempotencyKey: "evt_idem_1"},
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_2", IdempotencyKey: "evt_batch_dup"},
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_2", IdempotencyKey: "evt_batch_dup"},
	})
	check(t, err)
	if len(batchRes) != 3 {
		t.Fatalf("batch len = %d, want 3", len(batchRes))
	}
	if batchRes[0].ID != first.ID {
		t.Fatalf("batch[0] did not resolve pre-existing idempotent row: %q vs %q", batchRes[0].ID, first.ID)
	}
	if batchRes[1].ID != batchRes[2].ID {
		t.Fatalf("intra-batch duplicate created two rows: %q vs %q", batchRes[1].ID, batchRes[2].ID)
	}

	// 3. Anti-poisoning: unauthenticated browser call (SkipVisitorLinkResolve: true)
	//    sharing a linked anonymous_id must NOT attach to alice's timeline.
	const tok = "visitor-linked-cap-001"
	_, err = s.Identify(t.Context(), "site-a", alice, tok)
	check(t, err)

	spoofed, err := s.Record(t.Context(), behavior.EventInput{
		Scope:                  "site-a",
		Event:                  behavior.KindPageViewed,
		AnonymousID:            tok,
		SignedIn:               false,
		Path:                   "/spoofed",
		SkipVisitorLinkResolve: true,
	})
	check(t, err)
	if spoofed.UserID != "" {
		t.Fatalf("unauthenticated browser event attached to user_id %q, want empty", spoofed.UserID)
	}

	// 4. Identify caps new visitor links per (scope, user_id) at MaxVisitorLinksPerUser (64).
	for i := 1; i < behavior.MaxVisitorLinksPerUser; i++ {
		_, err := s.Identify(t.Context(), "site-a", alice, fmt.Sprintf("visitor-link-slot-%04d", i))
		check(t, err)
	}
	// Re-identifying an already-linked token remains idempotent even at the cap.
	if _, err := s.Identify(t.Context(), "site-a", alice, tok); err != nil {
		t.Fatalf("re-identifying existing token failed at cap: %v", err)
	}
	// A brand-new token past the cap is refused with ErrInvalid.
	if _, err := s.Identify(t.Context(), "site-a", alice, "visitor-link-overflow-99"); !errors.Is(err, behavior.ErrInvalid) {
		t.Fatalf("overflow Identify error = %v, want ErrInvalid", err)
	}
}

func TestSearchNoResultsAndSearchAnalytics(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return t0.Add(time.Hour) }})
	check(t, err)

	// 4 searches in site-a:
	// S1 (req_1, results=10): clicked at position 1 and position 3 -> best pos 1 (RR = 1.0)
	// S2 (req_2, results=5): clicked at position 2 -> best pos 2 (RR = 0.5)
	// S3 (req_3, results=0, query="  Rare Manga "): zero results, no clicks
	// S4 (req_4, results=0, query="rare manga"): zero results, no clicks
	_, err = s.RecordBatch(t.Context(), []behavior.EventInput{
		{Scope: "site-a", Event: behavior.KindSearchPerformed, UserID: alice, RequestID: "req_1", ResultCount: behavior.Int(10), Properties: map[string]any{"query": "mecha"}, OccurredAt: t0},
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_a", RequestID: "req_1", Position: behavior.Int(1), OccurredAt: t0.Add(5 * time.Second)},
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_b", RequestID: "req_1", Position: behavior.Int(3), OccurredAt: t0.Add(10 * time.Second)},
		{Scope: "site-a", Event: behavior.KindSearchPerformed, UserID: bob, RequestID: "req_2", ResultCount: behavior.Int(5), Properties: map[string]any{"query": "fantasy"}, OccurredAt: t0.Add(time.Minute)},
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: bob, ItemID: "item_c", RequestID: "req_2", Position: behavior.Int(2), OccurredAt: t0.Add(time.Minute + 4*time.Second)},
		{Scope: "site-a", Event: behavior.KindSearchPerformed, AnonymousID: vtokA, RequestID: "req_3", ResultCount: behavior.Int(0), Properties: map[string]any{"query": "  Rare Manga "}, OccurredAt: t0.Add(2 * time.Minute)},
		{Scope: "site-a", Event: behavior.KindSearchPerformed, AnonymousID: vtokB, RequestID: "req_4", ResultCount: behavior.Int(0), Properties: map[string]any{"query": "rare manga"}, OccurredAt: t0.Add(3 * time.Minute)},
		// Noise in site-b must never leak into site-a.
		{Scope: "site-b", Event: behavior.KindSearchPerformed, UserID: alice, RequestID: "req_b", ResultCount: behavior.Int(0), Properties: map[string]any{"query": "other"}, OccurredAt: t0.Add(time.Minute)},
	})
	check(t, err)

	noRes, err := s.SearchNoResults(t.Context(), "site-a", behavior.SearchAnalyticsOptions{
		Since: t0,
		Until: t0.Add(time.Hour),
		Limit: 10,
	})
	check(t, err)
	if len(noRes) != 1 || noRes[0].Query != "rare manga" || noRes[0].Count != 2 {
		t.Fatalf("SearchNoResults = %+v, want [{Query:rare manga Count:2}]", noRes)
	}

	summary, err := s.SearchAnalytics(t.Context(), "site-a", behavior.SearchAnalyticsOptions{
		Since: t0,
		Until: t0.Add(time.Hour),
		Limit: 10,
	})
	check(t, err)
	if summary.TotalSearches != 4 || summary.ZeroResultSearches != 2 || summary.AttributedClicks != 3 {
		t.Fatalf("unexpected search counts: %+v", summary)
	}
	if math.Abs(summary.ZeroResultRate-0.5) > 1e-9 ||
		math.Abs(summary.ClickThroughRate-0.5) > 1e-9 ||
		math.Abs(summary.AverageClickPosition-2.0) > 1e-9 ||
		math.Abs(summary.MRR-0.375) > 1e-9 {
		t.Fatalf("unexpected search metrics: %+v", summary)
	}
	if len(summary.TopNoResultQueries) != 1 || summary.TopNoResultQueries[0].Query != "rare manga" {
		t.Fatalf("unexpected TopNoResultQueries: %+v", summary.TopNoResultQueries)
	}
	// TopQueries ordered by count DESC, last_seen_at DESC, query ASC:
	// 1. "rare manga" (count=2, zero=2, clicks=0, ctr=0)
	// 2. "fantasy" (count=1, zero=0, clicks=1, ctr=1.0, last_seen=t0+1m)
	// 3. "mecha" (count=1, zero=0, clicks=2, ctr=1.0, last_seen=t0)
	if len(summary.TopQueries) != 3 {
		t.Fatalf("len(TopQueries) = %d (%+v), want 3", len(summary.TopQueries), summary.TopQueries)
	}
	if summary.TopQueries[0].Query != "rare manga" || summary.TopQueries[0].Count != 2 ||
		summary.TopQueries[0].ZeroResultCount != 2 || summary.TopQueries[0].AttributedClicks != 0 ||
		summary.TopQueries[0].ClickThroughRate != 0 {
		t.Fatalf("TopQueries[0] = %+v", summary.TopQueries[0])
	}
	if summary.TopQueries[1].Query != "fantasy" || summary.TopQueries[1].Count != 1 ||
		summary.TopQueries[1].AttributedClicks != 1 || math.Abs(summary.TopQueries[1].ClickThroughRate-1.0) > 1e-9 {
		t.Fatalf("TopQueries[1] = %+v", summary.TopQueries[1])
	}
	if summary.TopQueries[2].Query != "mecha" || summary.TopQueries[2].Count != 1 ||
		summary.TopQueries[2].AttributedClicks != 2 || math.Abs(summary.TopQueries[2].ClickThroughRate-1.0) > 1e-9 {
		t.Fatalf("TopQueries[2] = %+v", summary.TopQueries[2])
	}

	// Verify Limit bounds TopQueries.
	limited, err := s.SearchAnalytics(t.Context(), "site-a", behavior.SearchAnalyticsOptions{
		Since: t0,
		Until: t0.Add(time.Hour),
		Limit: 2,
	})
	check(t, err)
	if len(limited.TopQueries) != 2 {
		t.Fatalf("limited TopQueries = %+v, want len 2", limited.TopQueries)
	}
}

func TestEventUsage(t *testing.T) {
	pool, schema := database(t)
	day1 := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return day2.Add(time.Hour) }})
	check(t, err)

	_, err = s.RecordBatch(t.Context(), []behavior.EventInput{
		// Day 1: alice (user) views + searches on web/search; anon A searches on search
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_1", Surface: "web", OccurredAt: day1},
		{Scope: "site-a", Event: behavior.KindSearchPerformed, UserID: alice, Surface: "search", ResultCount: behavior.Int(4), Properties: map[string]any{"query": "alpha"}, OccurredAt: day1.Add(time.Minute)},
		{Scope: "site-a", Event: behavior.KindSearchPerformed, AnonymousID: vtokA, Surface: "search", ResultCount: behavior.Int(0), Properties: map[string]any{"query": "beta"}, OccurredAt: day1.Add(2 * time.Minute)},
		// Day 2: bob (user) favorites + views on web; anon B views on mobile
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: bob, ItemID: "item_2", Surface: "web", OccurredAt: day2},
		{Scope: "site-a", Event: behavior.KindContentFavorited, UserID: bob, ItemID: "item_2", Surface: "web", OccurredAt: day2.Add(time.Minute)},
		{Scope: "site-a", Event: behavior.KindContentViewed, AnonymousID: vtokB, ItemID: "item_3", Surface: "mobile", OccurredAt: day2.Add(2 * time.Minute)},
		// Other scope noise must never leak.
		{Scope: "site-b", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_x", Surface: "web", OccurredAt: day2},
	})
	check(t, err)

	usage, err := s.EventUsage(t.Context(), "site-a", behavior.EventUsageOptions{
		Since: day1.Add(-time.Hour),
		Until: day2.Add(time.Hour),
	})
	check(t, err)
	if usage.Scope != "site-a" || usage.TotalEvents != 6 ||
		usage.UniqueSubjects != 4 || usage.UniqueUsers != 2 || usage.UniqueAnonymous != 2 {
		t.Fatalf("unexpected EventUsage totals: %+v", usage)
	}
	if len(usage.ByKind) != 3 ||
		usage.ByKind[0].Kind != behavior.KindContentViewed || usage.ByKind[0].Count != 3 || usage.ByKind[0].UniqueSubjects != 3 ||
		usage.ByKind[1].Kind != behavior.KindSearchPerformed || usage.ByKind[1].Count != 2 || usage.ByKind[1].UniqueSubjects != 2 ||
		usage.ByKind[2].Kind != behavior.KindContentFavorited || usage.ByKind[2].Count != 1 || usage.ByKind[2].UniqueSubjects != 1 {
		t.Fatalf("unexpected ByKind: %+v", usage.ByKind)
	}
	if len(usage.BySurface) != 3 ||
		usage.BySurface[0].Surface != "web" || usage.BySurface[0].Count != 3 ||
		usage.BySurface[1].Surface != "search" || usage.BySurface[1].Count != 2 ||
		usage.BySurface[2].Surface != "mobile" || usage.BySurface[2].Count != 1 {
		t.Fatalf("unexpected BySurface: %+v", usage.BySurface)
	}
	if len(usage.Daily) != 2 ||
		usage.Daily[0].Day != "2026-12-09" || usage.Daily[0].TotalEvents != 3 || usage.Daily[0].UniqueSubjects != 2 || usage.Daily[0].Searches != 2 ||
		usage.Daily[1].Day != "2026-12-10" || usage.Daily[1].TotalEvents != 3 || usage.Daily[1].UniqueSubjects != 2 || usage.Daily[1].Searches != 0 {
		t.Fatalf("unexpected Daily: %+v", usage.Daily)
	}

	// Empty window returns zero totals and empty non-nil slices.
	empty, err := s.EventUsage(t.Context(), "site-empty", behavior.EventUsageOptions{})
	check(t, err)
	if empty.TotalEvents != 0 || empty.ByKind == nil || empty.BySurface == nil || empty.Daily == nil {
		t.Fatalf("unexpected empty EventUsage: %+v", empty)
	}
}

func TestEraseUserTxDeletesLinkedAndUnlinkedVisitorEvents(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	// Structural check matching inbox.UserEraser without importing inbox.
	type userEraser interface {
		EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error
	}
	var _ userEraser = s

	// Older than 30d anonymous event for vtokA (will remain user_id IS NULL after Identify).
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:       "tenant-a",
		Event:       behavior.KindPageViewed,
		AnonymousID: vtokA,
		OccurredAt:  now.Add(-45 * 24 * time.Hour),
	})
	check(t, err)
	// Recent event for vtokA (backfilled to alice).
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:       "tenant-a",
		Event:       behavior.KindContentViewed,
		AnonymousID: vtokA,
		OccurredAt:  now.Add(-time.Hour),
	})
	check(t, err)
	_, err = s.Identify(t.Context(), "tenant-a", alice, vtokA)
	check(t, err)
	// Direct authenticated event for alice (no visitor_hash).
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:      "tenant-a",
		Event:      behavior.KindCheckoutCompleted,
		UserID:     alice,
		OccurredAt: now,
	})
	check(t, err)
	// Bob's event in tenant-a and Alice's event in tenant-b must stay untouched.
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:       "tenant-a",
		Event:       behavior.KindPageViewed,
		UserID:      bob,
		AnonymousID: vtokB,
		OccurredAt:  now,
	})
	check(t, err)
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:      "tenant-b",
		Event:      behavior.KindPageViewed,
		UserID:     alice,
		OccurredAt: now,
	})
	check(t, err)

	// Rolled-back erasure preserves everything.
	tx, err := pool.Begin(t.Context())
	check(t, err)
	check(t, s.EraseUserTx(t.Context(), tx, "tenant-a", alice))
	check(t, tx.Rollback(t.Context()))

	// Committed erasure deletes links + user_id events + unlinked >30d events matching deleted visitor_hash!
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(t.Context(), tx, "tenant-a", alice)
	}))

	var remainingA int
	check(t, pool.QueryRow(t.Context(),
		`SELECT count(*) FROM `+s.events+` WHERE scope='tenant-a' AND (user_id=$1 OR visitor_hash=$2)`,
		alice, behavior.HashVisitor("tenant-a", vtokA),
	).Scan(&remainingA))
	if remainingA != 0 {
		t.Fatalf("expected 0 remaining events for alice or her visitor_hash in tenant-a, got %d", remainingA)
	}
	var remainingLinks int
	check(t, pool.QueryRow(t.Context(),
		`SELECT count(*) FROM `+s.links+` WHERE scope='tenant-a' AND user_id=$1`,
		alice,
	).Scan(&remainingLinks))
	if remainingLinks != 0 {
		t.Fatalf("expected 0 remaining visitor links for alice, got %d", remainingLinks)
	}

	// Bob in tenant-a and Alice in tenant-b remain intact.
	bobEvents, err := s.ListByUser(t.Context(), "tenant-a", bob, behavior.ListOptions{})
	check(t, err)
	if len(bobEvents) != 1 {
		t.Fatalf("bob events altered: %+v", bobEvents)
	}
	otherScope, err := s.ListByUser(t.Context(), "tenant-b", alice, behavior.ListOptions{})
	check(t, err)
	if len(otherScope) != 1 {
		t.Fatalf("tenant-b altered: %+v", otherScope)
	}

	if err := s.EraseUserTx(t.Context(), nil, "tenant-a", alice); !errors.Is(err, behavior.ErrInvalid) {
		t.Fatalf("nil tx: got %v, want ErrInvalid", err)
	}
}

func TestPruneRetentionAndTableChecks(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	// Expired unlinked (31d), fresh unlinked (10d), expired linked (200d), fresh linked (60d).
	_, err = s.RecordBatch(t.Context(), []behavior.EventInput{
		{Scope: "site", Event: behavior.KindPageViewed, AnonymousID: vtokA, OccurredAt: now.Add(-31 * 24 * time.Hour)},
		{Scope: "site", Event: behavior.KindPageViewed, AnonymousID: vtokA, OccurredAt: now.Add(-10 * 24 * time.Hour)},
		{Scope: "site", Event: behavior.KindContentViewed, UserID: alice, OccurredAt: now.Add(-200 * 24 * time.Hour)},
		{Scope: "site", Event: behavior.KindContentViewed, UserID: alice, OccurredAt: now.Add(-60 * 24 * time.Hour)},
	})
	check(t, err)

	// Seed stale orphaned link (>180d) and recent orphaned link to test PruneVisitorLinks.
	staleOrphan := behavior.HashVisitor("site", "visitor-stale-orphan-001")
	recentOrphan := behavior.HashVisitor("site", "visitor-recent-orphan-01")
	_, err = pool.Exec(t.Context(),
		`INSERT INTO `+s.links+` (scope, visitor_hash, user_id, linked_at) VALUES
		('site', $1, $3, $4),
		('site', $2, $3, $5)`,
		staleOrphan, recentOrphan, alice,
		now.Add(-200*24*time.Hour), now.Add(-10*24*time.Hour),
	)
	check(t, err)

	deleted, err := s.Prune(t.Context(), behavior.PruneOptions{Now: now, BatchSize: 10})
	check(t, err)
	if deleted != 2 {
		t.Fatalf("Prune deleted = %d, want 2", deleted)
	}

	var count int
	check(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM `+s.events).Scan(&count))
	if count != 2 {
		t.Fatalf("remaining events = %d, want 2", count)
	}
	var linksRemaining int
	check(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM `+s.links).Scan(&linksRemaining))
	if linksRemaining != 1 {
		t.Fatalf("remaining visitor links = %d, want 1", linksRemaining)
	}

	// Verify EXPLAIN plan uses both behavior_visitor_links_linked_at_idx and behavior_events_visitor_idx.
	plan := explainPlan(t, pool,
		`SELECT l.scope, l.visitor_hash
FROM `+s.links+` l
WHERE l.linked_at < $1
  AND NOT EXISTS (
    SELECT 1 FROM `+s.events+` e
    WHERE e.scope = l.scope AND e.visitor_hash = l.visitor_hash
  )
ORDER BY l.linked_at
LIMIT $2
FOR UPDATE OF l SKIP LOCKED`,
		now.Add(-180*24*time.Hour), behavior.DefaultPruneBatch,
	)
	if !strings.Contains(plan, "behavior_visitor_links_linked_at_idx") {
		t.Errorf("Prune plan missing behavior_visitor_links_linked_at_idx:\n%s", plan)
	}
	if !strings.Contains(plan, "behavior_events_visitor_idx") {
		t.Errorf("Prune plan missing behavior_events_visitor_idx:\n%s", plan)
	}

	// SQL CHECK constraints reject short visitor_hash, missing actor, and currency without value.
	if _, err := pool.Exec(t.Context(),
		`INSERT INTO `+s.events+` (scope,kind,visitor_hash) VALUES ('site','page_viewed',$1)`,
		[]byte("short"),
	); err == nil {
		t.Error("expected short visitor_hash to fail CHECK")
	}
	if _, err := pool.Exec(t.Context(),
		`INSERT INTO `+s.events+` (scope,kind) VALUES ('site','page_viewed')`,
	); err == nil {
		t.Error("expected missing actor to fail CHECK")
	}
	if _, err := pool.Exec(t.Context(),
		`INSERT INTO `+s.events+` (scope,kind,user_id,value_currency) VALUES ('site','checkout_paid',$1,'USD')`,
		alice,
	); err == nil {
		t.Error("expected value_currency without value to fail CHECK")
	}
}

func TestMigration0002BackfillsLegacyJourneyTables(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL behavior migration tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_beh_mig_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})

	// 1. Apply legacy journey migrations and behavior 0001 only.
	check(t, journeypg.Migrate(t.Context(), pool, schema))
	allMigs, err := chain.Load(schema)
	check(t, err)
	if len(allMigs) < 2 {
		t.Fatalf("expected at least 2 behavior migrations, got %d", len(allMigs))
	}
	m, err := migratekit.NewPostgresFromPGXPool(pool, App)
	check(t, err)
	defer m.Close()
	check(t, m.WithSchema(schema).WithImmutableMigrations().ApplyMigrations(t.Context(), allMigs[:1]))

	// 2. Seed legacy rows into journey_visitor_links and journey_events.
	hexHash := hex.EncodeToString(behavior.HashVisitor("site-a", vtokA))
	qSchema := pgx.Identifier{schema}.Sanitize()
	_, err = pool.Exec(t.Context(),
		`INSERT INTO `+qSchema+`.journey_visitor_links (scope, visitor_hash, user_id) VALUES ('site-a', $1, $2)`,
		hexHash, alice,
	)
	check(t, err)
	_, err = pool.Exec(t.Context(),
		`INSERT INTO `+qSchema+`.journey_events (scope, kind, user_id, visitor_hash, external_id, signed_in, country, device_class, path, product_key, utm_source)
		 VALUES ('site-a', 'checkout_paid', $1, $2, 'legacy_evt_1', true, 'US', 'mobile', '/checkout', 'pro', 'google')`,
		alice, hexHash,
	)
	check(t, err)

	// 3. Upgrade behavior chain (applies 0002) and validate.
	check(t, Migrate(t.Context(), pool, schema))
	check(t, Validate(t.Context(), pool, schema))

	// 4. Verify rows were backfilled into behavior_visitor_links and behavior_events.
	s, err := New(pool, Config{Schema: schema})
	check(t, err)
	evs, err := s.ListByUser(t.Context(), "site-a", alice, behavior.ListOptions{})
	check(t, err)
	if len(evs) != 1 || evs[0].IdempotencyKey != "legacy_evt_1" || evs[0].Country != "US" || evs[0].DeviceClass != behavior.DeviceMobile || evs[0].ProductKey != "pro" || evs[0].UTMSource != "google" {
		t.Fatalf("backfilled events unexpected: %+v", evs)
	}
	var linkCount int
	check(t, pool.QueryRow(t.Context(),
		`SELECT count(*) FROM `+s.links+` WHERE scope='site-a' AND user_id=$1 AND visitor_hash=$2`,
		alice, behavior.HashVisitor("site-a", vtokA),
	).Scan(&linkCount))
	if linkCount != 1 {
		t.Fatalf("backfilled visitor links = %d, want 1", linkCount)
	}
}

func TestListEventsPageCompositeCursor(t *testing.T) {
	pool, schema := database(t)
	ts := time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return ts }})
	check(t, err)

	// Record 3 events for alice at the exact same timestamp to exercise composite (occurred_at, id) keyset pagination.
	_, err = s.RecordBatch(t.Context(), []behavior.EventInput{
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_1", OccurredAt: ts},
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_1", OccurredAt: ts},
		{Scope: "site-a", Event: behavior.KindContentViewed, UserID: alice, ItemID: "item_1", OccurredAt: ts},
		{Scope: "site-a", Event: behavior.KindPageViewed, UserID: bob, OccurredAt: ts},
	})
	check(t, err)

	var seen []string
	var cur string
	for {
		page, perr := s.ListEventsPage(t.Context(), "site-a", behavior.ListEventsOptions{
			UserID: alice,
			Event:  behavior.KindContentViewed,
			ItemID: "item_1",
			Limit:  2,
			Cursor: cur,
		})
		check(t, perr)
		for _, ev := range page.Items {
			seen = append(seen, ev.ID)
		}
		if cur == "" && page.HasMore {
			if _, ferr := s.ListEventsPage(t.Context(), "site-a", behavior.ListEventsOptions{
				UserID: bob,
				Limit:  2,
				Cursor: page.NextCursor,
			}); !errors.Is(ferr, behavior.ErrInvalid) {
				t.Fatalf("cross-filter cursor: got %v, want ErrInvalid", ferr)
			}
		}
		if !page.HasMore {
			if page.NextCursor != "" {
				t.Fatalf("expected empty next_cursor when has_more=false, got %q", page.NextCursor)
			}
			break
		}
		cur = page.NextCursor
	}
	if len(seen) != 3 {
		t.Fatalf("expected 3 unique events across composite cursor pages, got %d (%v)", len(seen), seen)
	}
	if seen[0] == seen[1] || seen[1] == seen[2] || seen[0] == seen[2] {
		t.Fatalf("duplicate event IDs returned across pages: %v", seen)
	}
}

func TestListVisitorLinks(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	_, err = s.Identify(t.Context(), "site-a", alice, vtokA)
	check(t, err)
	now = now.Add(2 * time.Hour)
	_, err = s.Identify(t.Context(), "site-a", bob, vtokB)
	check(t, err)

	links, err := s.ListVisitorLinks(t.Context(), "site-a", time.Time{})
	check(t, err)
	if len(links) != 2 {
		t.Fatalf("ListVisitorLinks(all) = %d, want 2", len(links))
	}
	wantAnonA := activity.SubjectUUID("site-a", "", behavior.HashVisitor("site-a", vtokA))
	wantAcctA := activity.SubjectUUID("site-a", alice, nil)
	if links[0].Anonymous != wantAnonA || links[0].Account != wantAcctA {
		t.Fatalf("link[0] = %+v, want anon=%s acct=%s", links[0], wantAnonA, wantAcctA)
	}

	recent, err := s.ListVisitorLinks(t.Context(), "site-a", now.Add(-time.Hour))
	check(t, err)
	if len(recent) != 1 || recent[0].Account != activity.SubjectUUID("site-a", bob, nil) {
		t.Fatalf("ListVisitorLinks(since) = %+v, want only bob", recent)
	}

	byAlice, err := s.ListVisitorLinksByUser(t.Context(), "site-a", alice)
	check(t, err)
	if len(byAlice) != 1 || byAlice[0].Anonymous != wantAnonA || byAlice[0].Account != wantAcctA {
		t.Fatalf("ListVisitorLinksByUser(alice) = %+v, want [%s -> %s]", byAlice, wantAnonA, wantAcctA)
	}
	byInvalid, err := s.ListVisitorLinksByUser(t.Context(), "site-a", "not-a-uuid")
	check(t, err)
	if len(byInvalid) != 0 {
		t.Fatalf("ListVisitorLinksByUser(invalid) = %+v, want empty", byInvalid)
	}
}

func TestEventSchemaPersistence(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	// Empty scope returns non-strict empty rules without error.
	got, err := s.GetSchema(t.Context(), "site-a")
	check(t, err)
	if got.Strict || len(got.Rules) != 0 {
		t.Fatalf("initial GetSchema = %+v, want strict=false rules=[]", got)
	}

	// PutSchema upserts custom rules + PropertyMap + Strict flag.
	saved, err := s.PutSchema(t.Context(), "site-a", behavior.SchemaSpec{
		Strict: true,
		Rules: []behavior.EventRule{
			{
				Event:               "episode_progress",
				Signal:              behavior.SignalProgress,
				Weight:              1.5,
				ExtractReadingState: true,
				PropertyMap:         &behavior.PropertyMap{Current: "pos_sec", Furthest: "max_sec", Length: "duration_sec"},
			},
			{
				Event:      "vip_upgrade",
				Signal:     behavior.SignalConversion,
				Weight:     5.0,
				ServerOnly: true,
			},
		},
	})
	check(t, err)
	if !saved.Strict || len(saved.Rules) != 2 || saved.Rules[0].Event != "episode_progress" {
		t.Fatalf("PutSchema returned %+v", saved)
	}

	// Reload verifies round-trip and scope isolation.
	reloaded, err := s.GetSchema(t.Context(), "site-a")
	check(t, err)
	if !reloaded.Strict || len(reloaded.Rules) != 2 || reloaded.Rules[0].PropertyMap == nil || reloaded.Rules[0].PropertyMap.Length != "duration_sec" {
		t.Fatalf("reloaded GetSchema = %+v", reloaded)
	}
	other, err := s.GetSchema(t.Context(), "site-b")
	check(t, err)
	if other.Strict || len(other.Rules) != 0 {
		t.Fatalf("scope isolation violated: site-b got %+v", other)
	}

	// Registry backed by Postgres store survives cache invalidation.
	reg := behavior.NewSchemaRegistry(s, nil)
	spec, err := reg.UpsertRules(t.Context(), "site-a", behavior.EventRule{
		Event:   "bookmark_removed",
		Signal:  behavior.SignalNegative,
		Exclude: true,
	})
	check(t, err)
	if len(spec.Rules) != 3 {
		t.Fatalf("UpsertRules len = %d, want 3", len(spec.Rules))
	}
	reg.Invalidate("site-a")
	reloadedSpec, err := reg.GetSpec(t.Context(), "site-a")
	check(t, err)
	if !reloadedSpec.Strict || len(reloadedSpec.Rules) != 3 {
		t.Fatalf("registry reload = %+v", reloadedSpec)
	}
}

func TestReadingStateUpsertResurrectionPaginationChangesMergeAndErasure(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	aliceUUID := uuid.MustParse(alice)
	bobUUID := uuid.MustParse(bob)
	c1 := uuid.MustParse("11111111-1111-4111-8111-111111111111")
	c2 := uuid.MustParse("22222222-2222-4222-8222-222222222222")
	c3 := uuid.MustParse("33333333-3333-4333-8333-333333333333")
	c4 := uuid.MustParse("44444444-4444-4444-8444-444444444444")

	u32 := func(v uint32) *uint32 { return &v }
	bptr := func(v bool) *bool { return &v }
	i16 := func(v int16) *int16 { return &v }

	day1 := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	t1 := day1.Add(10 * time.Hour)
	t2 := day2.Add(15 * time.Hour)

	// 1. Batched ApplyReadingStates upsert: c1 (complete gallery), c2 (good video), c3 (hide-only NULL last_seen).
	check(t, s.ApplyReadingStates(t.Context(), "site-a", []activity.ReadingStateDelta{
		{
			Scope: "site-a", UserID: aliceUUID, ContentID: c1, ContentKind: "gallery", VersionID: "v1",
			Day: day2, LastSeen: t2, Outcome: activity.OutcomeGood, Furthest: 6, Position: u32(6),
		},
		{
			Scope: "site-a", UserID: aliceUUID, ContentID: c2, ContentKind: "video", VersionID: "enc-1",
			Day: day1, LastSeen: t1, Outcome: activity.OutcomeGood, Furthest: 40, Position: u32(40),
		},
		{
			Scope: "site-a", UserID: aliceUUID, ContentID: c3, ContentKind: "gallery",
			Hidden: bptr(true),
		},
	}))

	// Second ApplyReadingStates on c1 merges earliest day (day1), max outcome (Complete), max furthest (10),
	// latest position (8), latest version_id (v2), and leaves hidden=false!
	now = now.Add(time.Minute)
	check(t, s.ApplyReadingStates(t.Context(), "site-a", []activity.ReadingStateDelta{
		{
			Scope: "site-a", UserID: aliceUUID, ContentID: c1, ContentKind: "gallery", VersionID: "v2",
			Day: day1, LastSeen: t2.Add(time.Minute), Outcome: activity.OutcomeComplete, Furthest: 10, Position: u32(8),
		},
	}))

	// 2. ListReadingState keyset pagination across non-NULL and NULLS LAST rows!
	p1, err := s.ListReadingState(t.Context(), "site-a", alice, activity.ListReadingStateOptions{Limit: 2})
	check(t, err)
	if len(p1.Items) != 2 || !p1.HasMore || p1.NextCursor == "" {
		t.Fatalf("page 1 = %+v", p1)
	}
	if p1.Items[0].ContentID != c1.String() || p1.Items[0].Day != "2026-12-08" || p1.Items[0].VersionID != "v2" ||
		p1.Items[0].Outcome != activity.OutcomeComplete || p1.Items[0].Furthest != 10 || p1.Items[0].Position == nil || *p1.Items[0].Position != 8 {
		t.Fatalf("merged c1 mismatch: %+v", p1.Items[0])
	}
	if p1.Items[1].ContentID != c2.String() {
		t.Fatalf("page 1[1] = %+v, want c2", p1.Items[1])
	}
	p2, err := s.ListReadingState(t.Context(), "site-a", alice, activity.ListReadingStateOptions{Limit: 2, Cursor: p1.NextCursor})
	check(t, err)
	if len(p2.Items) != 1 || p2.HasMore || p2.Items[0].ContentID != c3.String() || !p2.Items[0].Hidden || p2.Items[0].LastSeen != nil {
		t.Fatalf("page 2 (NULLS LAST tail) = %+v", p2)
	}

	// Filters: content_kind, content_id list, hidden, min_outcome.
	filtered, err := s.ListReadingState(t.Context(), "site-a", alice, activity.ListReadingStateOptions{
		ContentKind: "gallery",
		ContentIDs:  []string{c1.String(), c3.String()},
		Hidden:      bptr(false),
		MinOutcome:  i16(activity.OutcomeComplete),
	})
	check(t, err)
	if len(filtered.Items) != 1 || filtered.Items[0].ContentID != c1.String() {
		t.Fatalf("filtered ListReadingState = %+v", filtered)
	}

	// 3. Initial ListReadingStateChanges captures all 3 active rows and returns high-water NextCursor.
	chg1, err := s.ListReadingStateChanges(t.Context(), "site-a", activity.ListReadingStateChangesOptions{Limit: 2})
	check(t, err)
	if len(chg1.Changes) != 2 || !chg1.HasMore || chg1.NextCursor == "" {
		t.Fatalf("chg1 = %+v", chg1)
	}
	chg2, err := s.ListReadingStateChanges(t.Context(), "site-a", activity.ListReadingStateChangesOptions{Cursor: chg1.NextCursor, Limit: 2})
	check(t, err)
	if len(chg2.Changes) != 1 || chg2.HasMore || chg2.NextCursor == "" {
		t.Fatalf("chg2 = %+v", chg2)
	}
	// Caught-up poll echoes NextCursor at high-water mark!
	caughtUp, err := s.ListReadingStateChanges(t.Context(), "site-a", activity.ListReadingStateChangesOptions{Cursor: chg2.NextCursor})
	check(t, err)
	if len(caughtUp.Changes) != 0 || caughtUp.HasMore || caughtUp.NextCursor != chg2.NextCursor {
		t.Fatalf("caughtUp = %+v, want empty with echoed NextCursor=%q", caughtUp, chg2.NextCursor)
	}

	// 4. DeleteReadingState soft-deletes c1 -> hidden from ListReadingState, visible as tombstone in ListReadingStateChanges!
	now = now.Add(time.Minute)
	check(t, s.DeleteReadingState(t.Context(), "site-a", alice, c1.String()))
	afterDel, err := s.ListReadingState(t.Context(), "site-a", alice, activity.ListReadingStateOptions{ContentIDs: []string{c1.String()}})
	check(t, err)
	if len(afterDel.Items) != 0 {
		t.Fatalf("soft-deleted c1 still visible in ListReadingState: %+v", afterDel.Items)
	}
	chgDel, err := s.ListReadingStateChanges(t.Context(), "site-a", activity.ListReadingStateChangesOptions{Cursor: caughtUp.NextCursor})
	check(t, err)
	if len(chgDel.Changes) != 1 || chgDel.Changes[0].ContentID != c1.String() || chgDel.Changes[0].DeletedAt == nil {
		t.Fatalf("expected tombstone for c1 in changes, got %+v", chgDel)
	}

	// 5. Resurrection after soft-delete resets outcome/furthest/position/hidden/day/version_id!
	now = now.Add(time.Minute)
	day3 := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	check(t, s.ApplyReadingStates(t.Context(), "site-a", []activity.ReadingStateDelta{
		{
			Scope: "site-a", UserID: aliceUUID, ContentID: c1, ContentKind: "gallery", VersionID: "v3",
			Day: day3, LastSeen: now, Outcome: activity.OutcomeNeutral, Furthest: 2, Position: u32(2),
		},
	}))
	resurrected, err := s.ListReadingState(t.Context(), "site-a", alice, activity.ListReadingStateOptions{ContentIDs: []string{c1.String()}})
	check(t, err)
	if len(resurrected.Items) != 1 || resurrected.Items[0].Outcome != activity.OutcomeNeutral ||
		resurrected.Items[0].Furthest != 2 || resurrected.Items[0].Day != "2026-12-10" ||
		resurrected.Items[0].VersionID != "v3" || resurrected.Items[0].DeletedAt != nil {
		t.Fatalf("resurrected c1 did not reset cleanly: %+v", resurrected.Items)
	}

	// 6. ClearReadingState with content_kind="video" clears only c2; returns count=1.
	now = now.Add(time.Minute)
	cleared, err := s.ClearReadingState(t.Context(), "site-a", alice, "video")
	check(t, err)
	if cleared != 1 {
		t.Fatalf("ClearReadingState(video) = %d, want 1", cleared)
	}

	// 7. Prune removes tombstones older than 30 days while keeping active rows and recent tombstones.
	pruneNow := now.Add(31 * 24 * time.Hour)
	_, err = s.Prune(t.Context(), behavior.PruneOptions{Now: pruneNow})
	check(t, err)
	var c2Exists bool
	check(t, pool.QueryRow(t.Context(), `SELECT EXISTS(SELECT 1 FROM `+schema+`.reading_state WHERE scope='site-a' AND user_id=$1 AND content_id=$2)`, alice, c2.String()).Scan(&c2Exists))
	if c2Exists {
		t.Fatal("expected 31-day-old tombstone c2 to be physically pruned")
	}

	// 8. MergeUserTx merges source (bob) into target (alice), resolving conflict on c1 and moving c4!
	check(t, s.ApplyReadingStates(t.Context(), "site-a", []activity.ReadingStateDelta{
		{
			Scope: "site-a", UserID: bobUUID, ContentID: c1, ContentKind: "gallery", VersionID: "v4-bob",
			Day: day1, LastSeen: now.Add(5 * time.Minute), Outcome: activity.OutcomeComplete, Furthest: 10, Position: u32(10),
		},
		{
			Scope: "site-a", UserID: bobUUID, ContentID: c4, ContentKind: "gallery", VersionID: "v1-c4",
			Day: day2, LastSeen: now, Outcome: activity.OutcomeGood, Furthest: 4, Position: u32(4),
		},
	}))
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.MergeUserTx(t.Context(), tx, "site-a", bob, alice)
	}))
	bobAfterMerge, err := s.ListReadingState(t.Context(), "site-a", bob, activity.ListReadingStateOptions{})
	check(t, err)
	if len(bobAfterMerge.Items) != 0 {
		t.Fatalf("expected 0 reading_state rows for bob after MergeUserTx, got %+v", bobAfterMerge.Items)
	}
	aliceAfterMerge, err := s.ListReadingState(t.Context(), "site-a", alice, activity.ListReadingStateOptions{ContentIDs: []string{c1.String(), c4.String()}})
	check(t, err)
	if len(aliceAfterMerge.Items) != 2 {
		t.Fatalf("expected c1 + c4 for alice after MergeUserTx, got %+v", aliceAfterMerge.Items)
	}
	for _, it := range aliceAfterMerge.Items {
		if it.ContentID == c1.String() && (it.Outcome != activity.OutcomeComplete || it.VersionID != "v4-bob" || it.Day != "2026-12-08") {
			t.Fatalf("merged c1 conflict resolution mismatch: %+v", it)
		}
	}

	// 9. GDPR EraseUserReturningHashesTx hard-deletes all reading_state rows for alice!
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		_, eerr := s.EraseUserReturningHashesTx(t.Context(), tx, "site-a", alice)
		return eerr
	}))
	var remaining int
	check(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM `+schema+`.reading_state WHERE scope='site-a' AND user_id=$1`, alice).Scan(&remaining))
	if remaining != 0 {
		t.Fatalf("expected 0 reading_state rows after GDPR erasure, got %d", remaining)
	}
}

func TestApplyReadingStatesSetBasedMonotonicityAndIdempotency(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	aliceUUID := uuid.MustParse(alice)
	c1 := uuid.MustParse("aaaa1111-1111-4111-8111-111111111111")
	c2 := uuid.MustParse("bbbb2222-2222-4222-8222-222222222222")
	c3 := uuid.MustParse("cccc3333-3333-4333-8333-333333333333")

	u32 := func(v uint32) *uint32 { return &v }
	bptr := func(v bool) *bool { return &v }

	day1 := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)

	// 1. Mixed batch with duplicate (user_id, content_id) in the same slice +
	// both implicit (Hidden == nil) and explicit (Hidden != nil) deltas.
	check(t, s.ApplyReadingStates(t.Context(), "site-rs", []activity.ReadingStateDelta{
		{UserID: aliceUUID, ContentID: c1, ContentKind: "gallery", VersionID: "v1", Day: day2, LastSeen: day2.Add(time.Hour), Outcome: activity.OutcomeNeutral, Furthest: 3, Position: u32(3)},
		// Duplicate c1 in same batch merges earliest day, max outcome/furthest, latest position/version.
		{UserID: aliceUUID, ContentID: c1, ContentKind: "gallery", VersionID: "v2", Day: day1, LastSeen: day2.Add(2 * time.Hour), Outcome: activity.OutcomeGood, Furthest: 7, Position: u32(5)},
		// Explicit hidden=true on c2.
		{UserID: aliceUUID, ContentID: c2, ContentKind: "video", Hidden: bptr(true)},
		// Implicit c3.
		{UserID: aliceUUID, ContentID: c3, ContentKind: "gallery", Day: day1, LastSeen: day1.Add(time.Hour), Outcome: activity.OutcomeComplete, Furthest: 12, Position: u32(12)},
	}))

	// Exactly 3 distinct rows inserted -> sequence advanced by exactly 3 (single nextval per row).
	chg1, err := s.ListReadingStateChanges(t.Context(), "site-rs", activity.ListReadingStateChangesOptions{UserID: alice, Limit: 10})
	check(t, err)
	if len(chg1.Changes) != 3 {
		t.Fatalf("initial changes = %d, want 3", len(chg1.Changes))
	}
	for i := 1; i < len(chg1.Changes); i++ {
		if chg1.Changes[i].ChangeSeq <= chg1.Changes[i-1].ChangeSeq {
			t.Fatalf("change_seq not strictly monotonic: %+v", chg1.Changes)
		}
	}
	maxSeq1 := chg1.Changes[len(chg1.Changes)-1].ChangeSeq
	if maxSeq1 != 3 {
		t.Fatalf("maxSeq after 3 inserts = %d, want 3 (no double nextval)", maxSeq1)
	}

	// 2. Re-applying c2 with Hidden=nil preserves hidden=true, and updates advance change_seq by 1 per row (NOT 2!).
	now = now.Add(time.Minute)
	check(t, s.ApplyReadingStates(t.Context(), "site-rs", []activity.ReadingStateDelta{
		{UserID: aliceUUID, ContentID: c2, ContentKind: "video", Day: day2, LastSeen: now, Outcome: activity.OutcomeGood, Furthest: 20, Position: u32(20)},
		// Idempotent re-apply of c1 with lower outcome/furthest keeps max values.
		{UserID: aliceUUID, ContentID: c1, ContentKind: "gallery", Day: day2, LastSeen: day1, Outcome: activity.OutcomeNeutral, Furthest: 2},
	}))

	chg2, err := s.ListReadingStateChanges(t.Context(), "site-rs", activity.ListReadingStateChangesOptions{
		UserID: alice,
		Cursor: chg1.NextCursor,
		Limit:  10,
	})
	check(t, err)
	if len(chg2.Changes) != 2 {
		t.Fatalf("changes after 2 updates = %d, want 2", len(chg2.Changes))
	}
	maxSeq2 := chg2.Changes[len(chg2.Changes)-1].ChangeSeq
	if maxSeq2 != maxSeq1+2 {
		t.Fatalf("maxSeq after 2 conflict updates = %d, want %d (single nextval per conflict row)", maxSeq2, maxSeq1+2)
	}

	// Verify merged fields preserved idempotently and hidden=true survived implicit update.
	listed, err := s.ListReadingState(t.Context(), "site-rs", alice, activity.ListReadingStateOptions{Limit: 10})
	check(t, err)
	byID := map[string]activity.ReadingState{}
	for _, it := range listed.Items {
		byID[it.ContentID] = it
	}
	if got := byID[c1.String()]; got.Day != "2026-12-08" || got.VersionID != "v2" || got.Outcome != activity.OutcomeGood || got.Furthest != 7 || got.Position == nil || *got.Position != 5 || got.Hidden {
		t.Fatalf("c1 idempotent merge mismatch: %+v", got)
	}
	if got := byID[c2.String()]; !got.Hidden || got.Outcome != activity.OutcomeGood || got.Furthest != 20 {
		t.Fatalf("c2 hidden preservation mismatch: %+v", got)
	}

	// 3. Explicit Hidden=false clears hidden flag cleanly.
	now = now.Add(time.Minute)
	check(t, s.ApplyReadingStates(t.Context(), "site-rs", []activity.ReadingStateDelta{
		{UserID: aliceUUID, ContentID: c2, Hidden: bptr(false)},
	}))
	afterUnhide, err := s.ListReadingState(t.Context(), "site-rs", alice, activity.ListReadingStateOptions{ContentIDs: []string{c2.String()}})
	check(t, err)
	if len(afterUnhide.Items) != 1 || afterUnhide.Items[0].Hidden {
		t.Fatalf("expected c2 hidden=false after explicit unhide, got %+v", afterUnhide.Items)
	}
}

func TestIdentifySkipEventBackfill(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{
		Schema:            schema,
		SkipEventBackfill: true,
		Now:               func() time.Time { return now },
	})
	check(t, err)

	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:       "site-skip",
		AnonymousID: vtokA,
		Event:       behavior.KindContentViewed,
		ItemID:      "g1",
		OccurredAt:  now.Add(-time.Minute),
	})
	check(t, err)

	n, err := s.Identify(t.Context(), "site-skip", alice, vtokA)
	check(t, err)
	if n != 0 {
		t.Fatalf("Identify with SkipEventBackfill returned %d backfilled, want 0", n)
	}
	links, err := s.ListVisitorLinks(t.Context(), "site-skip", time.Time{})
	check(t, err)
	if len(links) != 1 {
		t.Fatalf("expected 1 visitor link persisted, got %d", len(links))
	}
	events, err := s.ListByUser(t.Context(), "site-skip", alice, behavior.ListOptions{})
	check(t, err)
	if len(events) != 0 {
		t.Fatalf("expected behavior_events row to remain unbackfilled, got %d items", len(events))
	}
}
