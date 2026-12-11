package postgres

import (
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
	"github.com/open-rails/user-intelligence/profiles"
)

const (
	alice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob   = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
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
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL profiles tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_profiles_" + strings.ToLower(rand.Text())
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
	if _, err := New(nil, Config{Schema: "crm"}); !errors.Is(err, profiles.ErrInvalid) {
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

func TestProfileLifecycleAndProactiveWindow(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	// Missing profile returns ErrNotFound.
	if _, err := s.Get(t.Context(), "tenant-a", alice); !errors.Is(err, profiles.ErrNotFound) {
		t.Fatalf("missing Get: got %v, want ErrNotFound", err)
	}

	// UpsertTraits creates and merges traits; nil deletes a key.
	p, err := s.UpsertTraits(t.Context(), "tenant-a", strings.ToUpper(alice), map[string]any{
		"locale": "ja",
		"role":   "creator",
	})
	check(t, err)
	if p.UserID != alice || p.Traits["locale"] != "ja" || p.Traits["role"] != "creator" {
		t.Fatalf("unexpected initial traits: %+v", p)
	}

	p, err = s.UpsertTraits(t.Context(), "tenant-a", alice, map[string]any{
		"tier": "gold",
		"role": nil,
	})
	check(t, err)
	if p.Traits["locale"] != "ja" || p.Traits["tier"] != "gold" {
		t.Fatalf("merged traits missing keys: %+v", p.Traits)
	}
	if _, exists := p.Traits["role"]; exists {
		t.Fatalf("nil trait key was not stripped: %+v", p.Traits)
	}

	// UpdateBilling updates billing state cleanly.
	p, err = s.UpdateBilling(t.Context(), "tenant-a", alice, profiles.Billing{
		Status:  "active",
		PlanKey: "pro_annual",
		Active:  true,
	})
	check(t, err)
	if p.Billing.Status != "active" || p.Billing.PlanKey != "pro_annual" || !p.Billing.Active || p.Billing.UpdatedAt == nil {
		t.Fatalf("unexpected billing: %+v", p.Billing)
	}

	// SetConsent updates per-channel and per-topic flags.
	p, err = s.SetConsent(t.Context(), "tenant-a", alice, profiles.Consent{
		EmailMarketing:    true,
		SMSMarketing:      false,
		ProactiveOutreach: true,
		Topics:            map[string]bool{"recommendations": true, "winback": false},
	})
	check(t, err)
	if !p.Consent.EmailMarketing || p.Consent.SMSMarketing || !p.Consent.ProactiveOutreach || !p.Consent.Topics["recommendations"] {
		t.Fatalf("unexpected consent: %+v", p.Consent)
	}

	// Guardrail allows send before any sends.
	if ok, reason := profiles.CanSendProactive(p, "recommendations", now, 24*time.Hour, 2); !ok || reason != "" {
		t.Fatalf("CanSendProactive before send: (%v, %q)", ok, reason)
	}

	// Record 2 proactive sends; rolling 30d window tracks exact count.
	p, err = s.RecordProactiveSend(t.Context(), "tenant-a", alice, now)
	check(t, err)
	if p.ProactiveCount30d != 1 || p.LastProactiveAt == nil || !p.LastProactiveAt.Equal(now) {
		t.Fatalf("after 1st send: %+v", p)
	}
	if ok, reason := profiles.CanSendProactive(p, "recommendations", now.Add(time.Hour), 24*time.Hour, 2); ok || reason != profiles.ReasonCooldownActive {
		t.Fatalf("during cooldown: got (%v, %q), want cooldown_active", ok, reason)
	}

	now = now.Add(2 * 24 * time.Hour)
	p, err = s.RecordProactiveSend(t.Context(), "tenant-a", alice, now)
	check(t, err)
	if p.ProactiveCount30d != 2 {
		t.Fatalf("after 2nd send: count=%d, want 2", p.ProactiveCount30d)
	}
	if ok, reason := profiles.CanSendProactive(p, "recommendations", now.Add(48*time.Hour), 24*time.Hour, 2); ok || reason != profiles.ReasonMonthlyCapReached {
		t.Fatalf("at 30d cap: got (%v, %q), want monthly_cap_reached", ok, reason)
	}

	// Advance clock 31 days: rolling count drops to 0 on Get without extra writes.
	now = now.Add(31 * 24 * time.Hour)
	got, err := s.Get(t.Context(), "tenant-a", alice)
	check(t, err)
	if got.ProactiveCount30d != 0 {
		t.Fatalf("after 31d: count=%d, want 0", got.ProactiveCount30d)
	}

	// GetMany returns only matching profiles in scope.
	_, err = s.UpsertTraits(t.Context(), "tenant-b", bob, map[string]any{"other": true})
	check(t, err)
	many, err := s.GetMany(t.Context(), "tenant-a", []string{alice, bob, strings.ToUpper(alice)})
	check(t, err)
	if len(many) != 1 || many[alice].UserID != alice {
		t.Fatalf("GetMany = %+v, want only alice", many)
	}
}

func TestEraseUserTxClearsAndFencesFutureWrites(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	// Structural check matching inbox.UserEraser without importing inbox.
	type userEraser interface {
		EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error
	}
	var _ userEraser = s

	_, err = s.UpsertTraits(t.Context(), "tenant-a", alice, map[string]any{"plan": "pro"})
	check(t, err)
	_, err = s.UpdateBilling(t.Context(), "tenant-a", alice, profiles.Billing{Status: "active", PlanKey: "pro", Active: true})
	check(t, err)
	_, err = s.SetConsent(t.Context(), "tenant-a", alice, profiles.Consent{
		EmailMarketing: true, SMSMarketing: true, ProactiveOutreach: true,
		Topics: map[string]bool{"tips": true},
	})
	check(t, err)
	_, err = s.RecordProactiveSend(t.Context(), "tenant-a", alice, now)
	check(t, err)
	// Alice also has a profile in tenant-b that must remain untouched.
	_, err = s.UpsertTraits(t.Context(), "tenant-b", alice, map[string]any{"keep": true})
	check(t, err)

	// Rolled-back erasure preserves everything.
	tx, err := pool.Begin(t.Context())
	check(t, err)
	check(t, s.EraseUserTx(t.Context(), tx, "tenant-a", alice))
	check(t, tx.Rollback(t.Context()))
	stillLive, err := s.Get(t.Context(), "tenant-a", alice)
	check(t, err)
	if stillLive.ErasedAt != nil || stillLive.Traits["plan"] != "pro" {
		t.Fatalf("rollback did not preserve profile: %+v", stillLive)
	}

	// Committed erasure clears all fields, sets erased_at, and fences future writes.
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(t.Context(), tx, "tenant-a", alice)
	}))

	erased, err := s.Get(t.Context(), "tenant-a", alice)
	check(t, err)
	if erased.ErasedAt == nil || len(erased.Traits) != 0 || erased.Billing.Active || erased.Billing.Status != "" ||
		erased.Billing.PlanKey != "" || erased.Billing.UpdatedAt != nil ||
		erased.Consent.EmailMarketing || erased.Consent.SMSMarketing || erased.Consent.ProactiveOutreach ||
		len(erased.Consent.Topics) != 0 || erased.LastProactiveAt != nil || erased.ProactiveCount30d != 0 {
		t.Fatalf("erased profile not cleanly cleared: %+v", erased)
	}
	if ok, reason := profiles.CanSendProactive(erased, "tips", now, 0, 0); ok || reason != profiles.ReasonErased {
		t.Fatalf("erased guardrail: (%v, %q)", ok, reason)
	}

	// All write operations on erased profile return ErrErased.
	if _, err := s.UpsertTraits(t.Context(), "tenant-a", alice, map[string]any{"x": 1}); !errors.Is(err, profiles.ErrErased) {
		t.Fatalf("UpsertTraits after erase: got %v, want ErrErased", err)
	}
	if _, err := s.UpdateBilling(t.Context(), "tenant-a", alice, profiles.Billing{Active: true}); !errors.Is(err, profiles.ErrErased) {
		t.Fatalf("UpdateBilling after erase: got %v, want ErrErased", err)
	}
	if _, err := s.SetConsent(t.Context(), "tenant-a", alice, profiles.Consent{ProactiveOutreach: true}); !errors.Is(err, profiles.ErrErased) {
		t.Fatalf("SetConsent after erase: got %v, want ErrErased", err)
	}
	if _, err := s.RecordProactiveSend(t.Context(), "tenant-a", alice, now); !errors.Is(err, profiles.ErrErased) {
		t.Fatalf("RecordProactiveSend after erase: got %v, want ErrErased", err)
	}

	// Erasing a user who had no prior profile still creates a tombstone fencing future writes.
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(t.Context(), tx, "tenant-a", bob)
	}))
	if _, err := s.UpsertTraits(t.Context(), "tenant-a", bob, map[string]any{"late": true}); !errors.Is(err, profiles.ErrErased) {
		t.Fatalf("UpsertTraits after tombstone erase: got %v, want ErrErased", err)
	}

	// Other scope is completely isolated.
	other, err := s.Get(t.Context(), "tenant-b", alice)
	check(t, err)
	if other.ErasedAt != nil || other.Traits["keep"] != true {
		t.Fatalf("tenant-b altered: %+v", other)
	}

	// Nil tx rejected.
	if err := s.EraseUserTx(t.Context(), nil, "tenant-a", alice); !errors.Is(err, profiles.ErrInvalid) {
		t.Fatalf("nil tx: got %v, want ErrInvalid", err)
	}
}

func TestStoreUpsertSingleStatementAtomicity(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	consentHookCalls := 0
	s, err := New(pool, Config{
		Schema: schema,
		Now:    func() time.Time { return now },
		OnConsentTx: func(_ context.Context, _ pgx.Tx, scope, userID string, c profiles.Consent) error {
			consentHookCalls++
			if scope != "tenant-u" || userID != alice || !c.EmailMarketing {
				t.Errorf("unexpected OnConsentTx args: scope=%q user=%q consent=%+v", scope, userID, c)
			}
			return nil
		},
	})
	check(t, err)

	tz := "America/New_York"
	p, err := s.Upsert(t.Context(), "tenant-u", alice, profiles.UpsertInput{
		Traits: map[string]any{"locale": "en", "tier": "pro"},
		Billing: &profiles.Billing{
			Status:  "active",
			PlanKey: "pro_annual",
			Active:  true,
		},
		Consent: &profiles.Consent{
			EmailMarketing:    true,
			ProactiveOutreach: true,
			Topics:            map[string]bool{"digest": true},
			ConsentSource:     "signup",
		},
		Timezone: &tz,
	})
	check(t, err)
	if consentHookCalls != 1 {
		t.Fatalf("OnConsentTx calls = %d, want 1", consentHookCalls)
	}
	if p.Traits["locale"] != "en" || p.Traits["tier"] != "pro" ||
		!p.Billing.Active || p.Billing.PlanKey != "pro_annual" ||
		!p.Consent.EmailMarketing || !p.Consent.ProactiveOutreach || !p.Consent.Topics["digest"] ||
		p.Timezone != "America/New_York" {
		t.Fatalf("Upsert full profile mismatch: %+v", p)
	}

	// Partial Upsert (billing only) preserves existing traits, consent, and timezone without firing OnConsentTx.
	p2, err := s.Upsert(t.Context(), "tenant-u", alice, profiles.UpsertInput{
		Billing: &profiles.Billing{Status: "past_due", PlanKey: "pro_annual", Active: false},
	})
	check(t, err)
	if consentHookCalls != 1 {
		t.Fatalf("partial Upsert without consent unexpectedly fired OnConsentTx (%d)", consentHookCalls)
	}
	if p2.Billing.Status != "past_due" || p2.Billing.Active || p2.Traits["locale"] != "en" || !p2.Consent.EmailMarketing || p2.Timezone != "America/New_York" {
		t.Fatalf("partial Upsert lost untouched fields: %+v", p2)
	}

	// Oversized merged traits rolls back the entire combined upsert atomically (billing stays past_due).
	huge := strings.Repeat("x", profiles.MaxTraitsBytes-64)
	_, err = s.Upsert(t.Context(), "tenant-u", alice, profiles.UpsertInput{
		Traits: map[string]any{"big1": huge[:4000], "big2": huge[4000:], "big3": strings.Repeat("y", 200)},
		Billing: &profiles.Billing{
			Status: "should_rollback",
			Active: true,
		},
	})
	if !errors.Is(err, profiles.ErrInvalid) {
		t.Fatalf("oversized Upsert got %v, want ErrInvalid", err)
	}
	afterRollback, err := s.Get(t.Context(), "tenant-u", alice)
	check(t, err)
	if afterRollback.Billing.Status != "past_due" || afterRollback.Billing.Active {
		t.Fatalf("oversized Upsert did not roll back billing: %+v", afterRollback.Billing)
	}

	// Erased user rejects Upsert with ErrErased.
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(t.Context(), tx, "tenant-u", alice)
	}))
	if _, err := s.Upsert(t.Context(), "tenant-u", alice, profiles.UpsertInput{
		Traits: map[string]any{"a": 1},
	}); !errors.Is(err, profiles.ErrErased) {
		t.Fatalf("Upsert after erase got %v, want ErrErased", err)
	}
}
