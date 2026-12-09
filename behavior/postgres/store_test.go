package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/user-intelligence/behavior"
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
		Scope:        "site",
		Kind:         behavior.KindPageViewed,
		VisitorToken: vtokA,
		Surface:      "web",
		Properties:   map[string]any{"path": "/home", "ip": "1.2.3.4", "email": "drop@example.com"},
		OccurredAt:   now.Add(-40 * 24 * time.Hour),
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
			Scope:        "site",
			Kind:         behavior.KindContentViewed,
			VisitorToken: vtokA,
			Subject:      &behavior.Subject{System: "contentkit", Type: "content", ID: "cnt_1"},
			Surface:      "reader",
			OccurredAt:   now.Add(-2 * time.Hour),
		},
		{
			Scope:        "site",
			Kind:         behavior.KindContentProgress,
			VisitorToken: vtokA,
			Subject:      &behavior.Subject{System: "contentkit", Type: "content", ID: "cnt_1"},
			Surface:      "reader",
			Value:        behavior.Float64(0.85),
			OccurredAt:   now.Add(-time.Hour),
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

	// Subsequent anonymous event with vtokA automatically resolves alice's user_id!
	autoLinked, err := s.Record(t.Context(), behavior.EventInput{
		Scope:        "site",
		Kind:         behavior.KindContentCompleted,
		VisitorToken: vtokA,
		Subject:      &behavior.Subject{System: "contentkit", Type: "content", ID: "cnt_2"},
		Surface:      "reader",
		Value:        behavior.Float64(1.0),
		OccurredAt:   now.Add(-10 * time.Minute),
	})
	check(t, err)
	if autoLinked.UserID != alice {
		t.Fatalf("auto-linked event user_id = %q, want %q", autoLinked.UserID, alice)
	}

	// Non-subject buying funnel event for alice.
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:      "site",
		Kind:       behavior.KindCheckoutStarted,
		UserID:     alice,
		Surface:    "checkout",
		OccurredAt: now.Add(-5 * time.Minute),
	})
	check(t, err)

	// 3. ListByUser returns newest first and supports filters.
	allAlice, err := s.ListByUser(t.Context(), "site", alice, behavior.ListOptions{})
	check(t, err)
	if len(allAlice) != 4 || allAlice[0].Kind != behavior.KindCheckoutStarted || allAlice[1].Kind != behavior.KindContentCompleted {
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
	if recent[0].Subject.ID != "cnt_2" || recent[0].EventCount != 1 || recent[0].LastKind != behavior.KindContentCompleted {
		t.Fatalf("RecentSubjects[0] = %+v", recent[0])
	}
	if recent[1].Subject.ID != "cnt_1" || recent[1].EventCount != 2 || recent[1].LastKind != behavior.KindContentProgress || recent[1].LastValue == nil || *recent[1].LastValue != 0.85 {
		t.Fatalf("RecentSubjects[1] = %+v", recent[1])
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
		Scope:        "tenant-a",
		Kind:         behavior.KindPageViewed,
		VisitorToken: vtokA,
		OccurredAt:   now.Add(-45 * 24 * time.Hour),
	})
	check(t, err)
	// Recent event for vtokA (backfilled to alice).
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:        "tenant-a",
		Kind:         behavior.KindContentViewed,
		VisitorToken: vtokA,
		OccurredAt:   now.Add(-time.Hour),
	})
	check(t, err)
	_, err = s.Identify(t.Context(), "tenant-a", alice, vtokA)
	check(t, err)
	// Direct authenticated event for alice (no visitor_hash).
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:      "tenant-a",
		Kind:       behavior.KindCheckoutCompleted,
		UserID:     alice,
		OccurredAt: now,
	})
	check(t, err)
	// Bob's event in tenant-a and Alice's event in tenant-b must stay untouched.
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:        "tenant-a",
		Kind:         behavior.KindPageViewed,
		UserID:       bob,
		VisitorToken: vtokB,
		OccurredAt:   now,
	})
	check(t, err)
	_, err = s.Record(t.Context(), behavior.EventInput{
		Scope:      "tenant-b",
		Kind:       behavior.KindPageViewed,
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
		{Scope: "site", Kind: behavior.KindPageViewed, VisitorToken: vtokA, OccurredAt: now.Add(-31 * 24 * time.Hour)},
		{Scope: "site", Kind: behavior.KindPageViewed, VisitorToken: vtokA, OccurredAt: now.Add(-10 * 24 * time.Hour)},
		{Scope: "site", Kind: behavior.KindContentViewed, UserID: alice, OccurredAt: now.Add(-200 * 24 * time.Hour)},
		{Scope: "site", Kind: behavior.KindContentViewed, UserID: alice, OccurredAt: now.Add(-60 * 24 * time.Hour)},
	})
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

	// SQL CHECK constraints reject short visitor_hash and missing actor.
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
}
