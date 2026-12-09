package postgres_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	"github.com/open-rails/user-intelligence/journey"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
)

const (
	alice   = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob     = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
	charlie = "b3c4d5e6-1234-4a5b-8c9d-0e1f2a3b4c5d"
	dana    = "c4d5e6f7-2345-4b6c-9d0e-1f2a3b4c5d6e"
	erin    = "d5e6f7a8-3456-4c7d-8e0f-2a3b4c5d6e7f"
	frank   = "e6f7a8b9-4567-4d8e-9f1a-3b4c5d6e7f80"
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
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL journey tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_journey_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})
	check(t, journeypg.Migrate(t.Context(), pool, schema))
	check(t, behaviorpg.Migrate(t.Context(), pool, schema))
	db, err := sql.Open("pgx", url)
	check(t, err)
	defer db.Close()
	check(t, journeypg.MigrateDB(t.Context(), db, schema))
	check(t, behaviorpg.MigrateDB(t.Context(), db, schema))
	check(t, journeypg.Validate(t.Context(), pool, schema))
	check(t, behaviorpg.Validate(t.Context(), pool, schema))
	return pool, schema
}

func newStore(t *testing.T, pool *pgxpool.Pool, schema string, cfg journeypg.Config) *journeypg.Store {
	t.Helper()
	cfg.Schema = schema
	s, err := journeypg.New(pool, cfg)
	check(t, err)
	return s
}

func newBehaviorStore(t *testing.T, pool *pgxpool.Pool, schema string, now func() time.Time) *behaviorpg.Store {
	t.Helper()
	bs, err := behaviorpg.New(pool, behaviorpg.Config{Schema: schema, Now: now})
	check(t, err)
	return bs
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

func TestFunnelNonBuyersDropoffAndMultiScopeIsolation(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return t0.Add(2 * time.Hour) }
	s := newStore(t, pool, schema, journeypg.Config{Now: nowFn})
	bs := newBehaviorStore(t, pool, schema, nowFn)

	record := func(in behavior.EventInput) {
		t.Helper()
		_, err := bs.Record(t.Context(), in)
		check(t, err)
	}

	// 1. Alice: full paying funnel (anonymous page_viewed + cta_clicked -> stitched -> auth_completed -> checkout_created -> checkout_paid).
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, AnonymousID: "visitor-alice-0001", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(2 * time.Minute), Event: behavior.KindCTAClicked, AnonymousID: "visitor-alice-0001", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	_, err := bs.Identify(t.Context(), "site-a", alice, "visitor-alice-0001")
	check(t, err)
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(3 * time.Minute), Event: behavior.KindAuthCompleted, UserID: alice, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(4 * time.Minute), Event: behavior.KindCheckoutCreated, UserID: alice, IdempotencyKey: "evt_c_alice", SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(5 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: alice, IdempotencyKey: "evt_p_alice", SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})

	// 2. Anonymous bounce (pre_checkout_bounce).
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(10 * time.Minute), Event: behavior.KindPageViewed, AnonymousID: "visitor-bounce-0001", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})

	// 3. Anonymous login wall drop (login_wall_drop).
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(11 * time.Minute), Event: behavior.KindPageViewed, AnonymousID: "visitor-loginwall-0001", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(12 * time.Minute), Event: behavior.KindCTAClicked, AnonymousID: "visitor-loginwall-0001", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(13 * time.Minute), Event: behavior.KindAuthStarted, AnonymousID: "visitor-loginwall-0001", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})

	// 4. Bob: auth_to_checkout_drop (signed in, completed auth, never created checkout).
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(20 * time.Minute), Event: behavior.KindPageViewed, UserID: bob, SignedIn: true, Country: "GB", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(21 * time.Minute), Event: behavior.KindCTAClicked, UserID: bob, SignedIn: true, Country: "GB", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(22 * time.Minute), Event: behavior.KindAuthCompleted, UserID: bob, SignedIn: true, Country: "GB", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	// Unrelated content/search event for Bob must NOT distort buying-funnel intent count or drop-off classification.
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(23 * time.Minute), Event: behavior.KindContentViewed, UserID: bob, SignedIn: true, ItemID: "item_1"})

	// 5. Charlie: checkout_not_opened (checkout_created, never opened).
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(30 * time.Minute), Event: behavior.KindPageViewed, UserID: charlie, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(31 * time.Minute), Event: behavior.KindCTAClicked, UserID: charlie, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(32 * time.Minute), Event: behavior.KindAuthCompleted, UserID: charlie, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(33 * time.Minute), Event: behavior.KindCheckoutCreated, UserID: charlie, IdempotencyKey: "evt_c_charlie", SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})

	// 6. Dana: checkout_opened_not_submitted (checkout_created + checkout_abandoned).
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(70 * time.Minute), Event: behavior.KindPageViewed, UserID: dana, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(71 * time.Minute), Event: behavior.KindCTAClicked, UserID: dana, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(72 * time.Minute), Event: behavior.KindAuthCompleted, UserID: dana, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(73 * time.Minute), Event: behavior.KindCheckoutCreated, UserID: dana, IdempotencyKey: "evt_c_dana", SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(74 * time.Minute), Event: behavior.KindCheckoutAbandoned, UserID: dana, IdempotencyKey: "evt_a_dana", SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})

	// 7. Erin: payment_declined:customer:insufficient_funds.
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(80 * time.Minute), Event: behavior.KindPageViewed, UserID: erin, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(81 * time.Minute), Event: behavior.KindCTAClicked, UserID: erin, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(82 * time.Minute), Event: behavior.KindAuthCompleted, UserID: erin, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(83 * time.Minute), Event: behavior.KindCheckoutCreated, UserID: erin, IdempotencyKey: "evt_c_erin", SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{
		Scope:          "site-a",
		OccurredAt:     t0.Add(84 * time.Minute),
		Event:          behavior.KindPaymentFailed,
		UserID:         erin,
		IdempotencyKey: "evt_f_erin",
		SignedIn:       true,
		Country:        "US",
		ProductKey:     "pro",
		UTMSource:      "google",
		UTMCampaign:    "launch",
		Properties: map[string]any{
			"decline_cause":  "customer",
			"decline_reason": "insufficient_funds",
		},
	})

	// Noise in another scope ("site-b") must never leak into "site-a".
	record(behavior.EventInput{Scope: "site-b", OccurredAt: t0.Add(10 * time.Minute), Event: behavior.KindPageViewed, UserID: frank, SignedIn: true, Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "launch"})
	record(behavior.EventInput{Scope: "site-b", OccurredAt: t0.Add(11 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: frank, IdempotencyKey: "evt_p_frank", SignedIn: true, Country: "US", ProductKey: "pro"})

	// Verify Funnel with hourly grain.
	funnel, err := s.Funnel(t.Context(), journey.FunnelParams{
		Scope:      "site-a",
		From:       t0,
		To:         t0.Add(3 * time.Hour),
		Grain:      "hour",
		Source:     "google",
		Campaign:   "launch",
		ProductKey: "pro",
	})
	check(t, err)
	// Unique actors per step in site-a:
	// page_viewed: 7 (alice, v-bounce, v-loginwall, bob, charlie, dana, erin)
	// cta_clicked: 6 (all except v-bounce)
	// auth_completed: 5 (alice, bob, charlie, dana, erin)
	// checkout_created: 4 (alice, charlie, dana, erin)
	// checkout_paid: 1 (alice)
	wantCounts := []int64{7, 6, 5, 4, 1}
	if len(funnel.Steps) != len(wantCounts) {
		t.Fatalf("steps len = %d, want %d", len(funnel.Steps), len(wantCounts))
	}
	for i, want := range wantCounts {
		if funnel.Steps[i].Actors != want {
			t.Errorf("step %s: actors = %d, want %d", funnel.Steps[i].Kind, funnel.Steps[i].Actors, want)
		}
	}
	if math.Abs(funnel.Steps[4].StepConversion-0.25) > 1e-9 {
		t.Errorf("checkout_paid step_conversion = %v, want 0.25", funnel.Steps[4].StepConversion)
	}
	if len(funnel.Buckets) != 2 {
		t.Fatalf("expected 2 hourly buckets (10:00 and 11:00), got %d", len(funnel.Buckets))
	}

	// Verify Funnel SignedIn filter.
	signedInFalse := false
	anonFunnel, err := s.Funnel(t.Context(), journey.FunnelParams{
		Scope:    "site-a",
		From:     t0,
		To:       t0.Add(3 * time.Hour),
		SignedIn: &signedInFalse,
	})
	check(t, err)
	// Anonymous/signed_in=false page_viewed actors: alice (stitched), v-bounce, v-loginwall = 3.
	if anonFunnel.Steps[0].Actors != 3 {
		t.Errorf("signed_in=false page_viewed actors = %d, want 3", anonFunnel.Steps[0].Actors)
	}

	// Verify DropoffReasons classifies all 6 non-paying actors accurately.
	dropoffs, err := s.DropoffReasons(t.Context(), journey.DropoffParams{
		Scope:      "site-a",
		From:       t0,
		To:         t0.Add(3 * time.Hour),
		Source:     "google",
		ProductKey: "pro",
	})
	check(t, err)
	gotReasons := map[string]journey.DropoffSummary{}
	var shareSum float64
	for _, d := range dropoffs {
		gotReasons[d.Reason] = d
		shareSum += d.Share
	}
	wantReasons := []string{
		journey.DropoffPreCheckoutBounce,
		journey.DropoffLoginWallDrop,
		journey.DropoffAuthToCheckoutDrop,
		journey.DropoffCheckoutNotOpened,
		journey.DropoffCheckoutOpenedNotSubmitted,
		"payment_declined:customer:insufficient_funds",
	}
	if len(dropoffs) != len(wantReasons) {
		t.Fatalf("dropoffs = %+v, want %d distinct reasons", dropoffs, len(wantReasons))
	}
	for _, r := range wantReasons {
		d, ok := gotReasons[r]
		if !ok || d.Actors != 1 {
			t.Errorf("reason %q: got %+v, want actors=1", r, d)
		}
	}
	if math.Abs(shareSum-1.0) > 1e-9 {
		t.Errorf("dropoff shares sum to %v, want 1.0", shareSum)
	}

	// Verify HighIntentNonBuyers excludes Alice (paid) and anonymous visitors, returns bob/charlie/dana/erin.
	nonBuyers, err := s.HighIntentNonBuyers(t.Context(), journey.NonBuyerParams{
		Scope:           "site-a",
		Since:           t0,
		Until:           t0.Add(3 * time.Hour),
		MinIntentEvents: 3,
		Limit:           10,
	})
	check(t, err)
	if len(nonBuyers) != 4 {
		t.Fatalf("nonBuyers len = %d (%+v), want 4", len(nonBuyers), nonBuyers)
	}
	byUser := map[string]journey.NonBuyer{}
	for _, nb := range nonBuyers {
		byUser[nb.UserID] = nb
	}
	if _, hasAlice := byUser[alice]; hasAlice {
		t.Fatal("paying user alice appeared in HighIntentNonBuyers")
	}
	if byUser[erin].HighestStep != journey.KindPaymentFailed || byUser[erin].DropoffReason != "payment_declined:customer:insufficient_funds" || byUser[erin].IntentCount != 5 || byUser[erin].LastProductKey != "pro" || byUser[erin].LastCountry != "US" || byUser[erin].LastSource != "google" {
		t.Errorf("unexpected erin NonBuyer: %+v", byUser[erin])
	}
	if byUser[dana].HighestStep != journey.KindCheckoutAbandoned || byUser[dana].DropoffReason != journey.DropoffCheckoutOpenedNotSubmitted {
		t.Errorf("unexpected dana NonBuyer: %+v", byUser[dana])
	}
	if byUser[charlie].HighestStep != journey.KindCheckoutCreated || byUser[charlie].DropoffReason != journey.DropoffCheckoutNotOpened {
		t.Errorf("unexpected charlie NonBuyer: %+v", byUser[charlie])
	}
	if byUser[bob].HighestStep != journey.KindAuthCompleted || byUser[bob].DropoffReason != journey.DropoffAuthToCheckoutDrop || byUser[bob].LastCountry != "GB" {
		t.Errorf("unexpected bob NonBuyer: %+v", byUser[bob])
	}

	// Site-b must only see frank (who paid), so 0 non-buyers and 0 drop-offs.
	siteBNBs, err := s.HighIntentNonBuyers(t.Context(), journey.NonBuyerParams{Scope: "site-b"})
	check(t, err)
	if len(siteBNBs) != 0 {
		t.Fatalf("site-b non-buyers = %+v, want 0", siteBNBs)
	}
	siteBDrop, err := s.DropoffReasons(t.Context(), journey.DropoffParams{Scope: "site-b"})
	check(t, err)
	if len(siteBDrop) != 0 {
		t.Fatalf("site-b dropoffs = %+v, want 0", siteBDrop)
	}
}

func TestHighIntentNonBuyersDropoffAndFunnelParity(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return t0.Add(3 * time.Hour) }
	s := newStore(t, pool, schema, journeypg.Config{Now: nowFn})
	bs := newBehaviorStore(t, pool, schema, nowFn)

	rec := func(in behavior.EventInput) {
		t.Helper()
		_, err := bs.Record(t.Context(), in)
		check(t, err)
	}

	// Alice: earlier event has product_key/country/source, newer event has empty fields;
	// two payment_failed events -> must pick LATEST payment_failed reason AND latest non-empty metadata.
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: alice,
		Country: "CA", ProductKey: "starter", UTMSource: "reddit",
	})
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(2 * time.Minute), Event: behavior.KindPaymentFailed, UserID: alice,
		IdempotencyKey: "evt_af1", ProductKey: "pro", Country: "US",
		Properties: map[string]any{"decline_cause": "issuer", "decline_reason": "do_not_honor", "pad": strings.Repeat("x", 1024)},
	})
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(4 * time.Minute), Event: behavior.KindPaymentFailed, UserID: alice,
		IdempotencyKey: "evt_af2",
		Properties:     map[string]any{"decline_cause": "customer", "decline_reason": "insufficient_funds", "pad": strings.Repeat("y", 1024)},
	})

	// Bob: checkout_created with opened=true, then checkout_abandoned with opened=false
	// -> matches dropoffReasonSQL's OR branch (checkout_opened_not_submitted).
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(10 * time.Minute), Event: behavior.KindCheckoutCreated, UserID: bob,
		IdempotencyKey: "evt_bc1", Country: "DE", ProductKey: "pro", UTMSource: "google",
		Properties: map[string]any{"opened": true},
	})
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(11 * time.Minute), Event: behavior.KindCheckoutAbandoned, UserID: bob,
		IdempotencyKey: "evt_ba1", Country: "DE", ProductKey: "pro", UTMSource: "google",
		Properties: map[string]any{"opened": false},
	})

	// Charlie: browser events with country=US/source=google, then server billing checkout_paid
	// WITHOUT country/source -> DropoffReasons(Country=US, Source=google) MUST still exclude Charlie!
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(20 * time.Minute), Event: behavior.KindPageViewed, UserID: charlie,
		Country: "US", ProductKey: "pro", UTMSource: "google",
	})
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(21 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: charlie,
		IdempotencyKey: "evt_cp1", ProductKey: "pro",
	})

	// Dana: checkout_abandoned with stage=not_opened (no checkout_created opened=true) -> checkout_not_opened.
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(70 * time.Minute), Event: behavior.KindCheckoutCreated, UserID: dana,
		IdempotencyKey: "evt_dc1", Country: "US", ProductKey: "pro", UTMSource: "google",
	})
	rec(behavior.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(71 * time.Minute), Event: behavior.KindCheckoutAbandoned, UserID: dana,
		IdempotencyKey: "evt_da1", Country: "US", ProductKey: "pro", UTMSource: "google",
		Properties: map[string]any{"stage": "not_opened"},
	})

	// Verify HighIntentNonBuyers parity.
	nbs, err := s.HighIntentNonBuyers(t.Context(), journey.NonBuyerParams{
		Scope: "site-a", Since: t0, Until: t0.Add(2 * time.Hour), MinIntentEvents: 2, Limit: 10,
	})
	check(t, err)
	if len(nbs) != 3 {
		t.Fatalf("non-buyers = %+v, want 3 (alice, bob, dana)", nbs)
	}
	// Ordered by intent_count DESC (alice=3, bob=2, dana=2), last_seen_at DESC (dana > bob).
	if nbs[0].UserID != alice || nbs[0].DropoffReason != "payment_declined:customer:insufficient_funds" ||
		nbs[0].LastProductKey != "pro" || nbs[0].LastCountry != "US" || nbs[0].LastSource != "reddit" {
		t.Errorf("unexpected alice non-buyer: %+v", nbs[0])
	}
	if nbs[1].UserID != dana || nbs[1].DropoffReason != journey.DropoffCheckoutNotOpened {
		t.Errorf("unexpected dana non-buyer: %+v", nbs[1])
	}
	if nbs[2].UserID != bob || nbs[2].DropoffReason != journey.DropoffCheckoutOpenedNotSubmitted {
		t.Errorf("unexpected bob non-buyer: %+v", nbs[2])
	}

	// Verify DropoffReasons with Country/Source filters (separate paid scan excludes Charlie).
	filteredDrop, err := s.DropoffReasons(t.Context(), journey.DropoffParams{
		Scope: "site-a", From: t0, To: t0.Add(2 * time.Hour), Country: "US", Source: "google", ProductKey: "pro",
	})
	check(t, err)
	if len(filteredDrop) != 1 || filteredDrop[0].Reason != journey.DropoffCheckoutNotOpened || filteredDrop[0].Actors != 1 {
		t.Fatalf("filtered dropoffs = %+v, want only dana (checkout_not_opened:1)", filteredDrop)
	}

	// Verify DropoffReasons without Country/Source filters (single scan path).
	unfilteredDrop, err := s.DropoffReasons(t.Context(), journey.DropoffParams{
		Scope: "site-a", From: t0, To: t0.Add(2 * time.Hour),
	})
	check(t, err)
	gotUnfiltered := map[string]int64{}
	for _, d := range unfilteredDrop {
		gotUnfiltered[d.Reason] = d.Actors
	}
	wantUnfiltered := map[string]int64{
		"payment_declined:customer:insufficient_funds": 1,
		journey.DropoffCheckoutOpenedNotSubmitted:      1,
		journey.DropoffCheckoutNotOpened:               1,
	}
	if fmt.Sprint(gotUnfiltered) != fmt.Sprint(wantUnfiltered) {
		t.Fatalf("unfiltered dropoffs = %v, want %v", gotUnfiltered, wantUnfiltered)
	}

	// Verify Funnel parity between grain="" and grain="hour" (overall steps identical, buckets accurate).
	noGrain, err := s.Funnel(t.Context(), journey.FunnelParams{Scope: "site-a", From: t0, To: t0.Add(2 * time.Hour)})
	check(t, err)
	withGrain, err := s.Funnel(t.Context(), journey.FunnelParams{Scope: "site-a", From: t0, To: t0.Add(2 * time.Hour), Grain: "hour"})
	check(t, err)
	if !slices.Equal(noGrain.Steps, withGrain.Steps) {
		t.Fatalf("Funnel overall steps differ between grain='' (%+v) and grain='hour' (%+v)", noGrain.Steps, withGrain.Steps)
	}
	if len(withGrain.Buckets) != 2 {
		t.Fatalf("Funnel hour buckets = %+v, want 2", withGrain.Buckets)
	}

	// Verify empty Funnel with grain returns zeroed steps and non-nil empty buckets.
	emptyGrain, err := s.Funnel(t.Context(), journey.FunnelParams{Scope: "site-empty", Grain: "day"})
	check(t, err)
	if len(emptyGrain.Steps) != len(journey.FunnelSteps) || emptyGrain.Buckets == nil || len(emptyGrain.Buckets) != 0 {
		t.Fatalf("empty Funnel with grain = %+v", emptyGrain)
	}

	// Verify Timeline reads from unified behavior_events newest first.
	tl, err := s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-a", UserID: alice})
	check(t, err)
	if len(tl) != 3 || tl[0].Kind != journey.KindPaymentFailed || tl[2].Kind != journey.KindPageViewed {
		t.Fatalf("alice timeline = %+v, want 3 events newest first", tl)
	}

	// Verify EXPLAIN for HighIntentNonBuyers lateral lookups uses behavior_events_user_idx.
	eventsTable := pgx.Identifier{schema, "behavior_events"}.Sanitize()
	nbPlan := explainPlan(t, pool, `WITH top_users AS (
	SELECT user_id, count(*)::bigint AS intent_count, max(occurred_at) AS last_seen_at,
		bool_or(kind = 'payment_failed') AS has_payment_failed
	FROM `+eventsTable+`
	WHERE scope=$1 AND user_id IS NOT NULL AND occurred_at>=$2 AND occurred_at<$3
	GROUP BY user_id
	HAVING NOT bool_or(kind = 'checkout_paid') AND count(*) >= $4
	ORDER BY intent_count DESC, last_seen_at DESC, user_id ASC
	LIMIT $5
)
SELECT u.user_id::text, lf.last_fail_props, lp.product_key
FROM top_users u
LEFT JOIN LATERAL (
	SELECT properties AS last_fail_props
	FROM `+eventsTable+` e
	WHERE u.has_payment_failed AND e.scope = $1 AND e.user_id = u.user_id AND e.occurred_at>=$2 AND e.occurred_at<$3 AND e.kind = 'payment_failed'
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lf ON true
LEFT JOIN LATERAL (
	SELECT product_key
	FROM `+eventsTable+` e
	WHERE e.scope = $1 AND e.user_id = u.user_id AND e.occurred_at>=$2 AND e.occurred_at<$3 AND e.product_key <> ''
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lp ON true`,
		"site-a", t0, t0.Add(2*time.Hour), 2, 10,
	)
	if !strings.Contains(nbPlan, "behavior_events_user_idx") {
		t.Errorf("HighIntentNonBuyers lateral plan missing behavior_events_user_idx:\n%s", nbPlan)
	}
}
