package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/migratekit"
	"github.com/open-rails/user-intelligence/journey"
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
	check(t, Migrate(t.Context(), pool, schema))
	db, err := sql.Open("pgx", url)
	check(t, err)
	defer db.Close()
	check(t, MigrateDB(t.Context(), db, schema))
	check(t, Validate(t.Context(), pool, schema))
	return pool, schema
}

func newStore(t *testing.T, pool *pgxpool.Pool, schema string, cfg Config) *Store {
	t.Helper()
	cfg.Schema = schema
	s, err := New(pool, cfg)
	check(t, err)
	return s
}

type captureSink struct {
	mu     sync.Mutex
	events []journey.Event
	erased []struct{ scope, userID string }
}

func (c *captureSink) Write(_ context.Context, events []journey.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.events = append(c.events, events...)
	return nil
}

func (c *captureSink) EraseUser(_ context.Context, scope, userID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.erased = append(c.erased, struct{ scope, userID string }{scope, userID})
	return nil
}

func (c *captureSink) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
}

func TestIdentifyStitchingAndSharedDeviceSafety(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, Config{Now: func() time.Time { return now }})

	// Event older than 30 days should NOT be backfilled.
	_, err := s.Record(t.Context(), journey.EventInput{
		Scope:        "site-a",
		OccurredAt:   now.Add(-31 * 24 * time.Hour),
		Kind:         journey.KindPageViewed,
		VisitorToken: "visitor-shared-0001",
		Path:         "/old-landing",
	})
	check(t, err)

	// Two anonymous events within the trailing 30d window.
	_, err = s.Record(t.Context(), journey.EventInput{
		Scope:        "site-a",
		OccurredAt:   now.Add(-2 * time.Hour),
		Kind:         journey.KindPageViewed,
		VisitorToken: "visitor-shared-0001",
		Path:         "/pricing",
		Country:      "US",
		DeviceClass:  journey.DeviceDesktop,
		Attribution:  journey.Attribution{Source: "google"},
	})
	check(t, err)
	_, err = s.Record(t.Context(), journey.EventInput{
		Scope:        "site-a",
		OccurredAt:   now.Add(-1 * time.Hour),
		Kind:         journey.KindCTAClicked,
		VisitorToken: "visitor-shared-0001",
		ProductKey:   "pro",
	})
	check(t, err)

	// Same visitor token in another scope must remain untouched.
	_, err = s.Record(t.Context(), journey.EventInput{
		Scope:        "site-b",
		OccurredAt:   now.Add(-1 * time.Hour),
		Kind:         journey.KindPageViewed,
		VisitorToken: "visitor-shared-0001",
	})
	check(t, err)

	// Alice identifies -> backfills only the 2 recent events in site-a.
	backfilled, err := s.Identify(t.Context(), "site-a", "visitor-shared-0001", strings.ToUpper(alice))
	check(t, err)
	if backfilled != 2 {
		t.Fatalf("backfilled = %d, want 2", backfilled)
	}

	// Bob attempts to identify with the same visitor token on a shared device:
	// first-link-wins prevents hijacking Alice's link or events.
	bobBackfilled, err := s.Identify(t.Context(), "site-a", "visitor-shared-0001", bob)
	check(t, err)
	if bobBackfilled != 0 {
		t.Fatalf("bob backfilled = %d, want 0", bobBackfilled)
	}

	// Subsequent anonymous event with vis-shared resolves to Alice via link table, never Bob.
	afterEv, err := s.Record(t.Context(), journey.EventInput{
		Scope:        "site-a",
		OccurredAt:   now.Add(5 * time.Minute),
		Kind:         journey.KindAuthCompleted,
		VisitorToken: "visitor-shared-0001",
		SignedIn:     true,
	})
	check(t, err)
	if afterEv.UserID != alice {
		t.Fatalf("post-identify event user_id = %q, want %q", afterEv.UserID, alice)
	}

	// Alice's timeline has the 3 recent events newest-first (not the 31d old one, not site-b).
	tl, err := s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-a", UserID: alice})
	check(t, err)
	if len(tl) != 3 {
		t.Fatalf("alice timeline len = %d, want 3", len(tl))
	}
	wantKinds := []journey.EventKind{journey.KindAuthCompleted, journey.KindCTAClicked, journey.KindPageViewed}
	for i, want := range wantKinds {
		if tl[i].Kind != want {
			t.Errorf("timeline[%d].Kind = %q, want %q", i, tl[i].Kind, want)
		}
	}

	// Bob has no events in site-a; Alice has no events in site-b.
	bobTL, err := s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-a", UserID: bob})
	check(t, err)
	if len(bobTL) != 0 {
		t.Fatalf("bob timeline len = %d, want 0", len(bobTL))
	}
	siteBTL, err := s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-b", UserID: alice})
	check(t, err)
	if len(siteBTL) != 0 {
		t.Fatalf("site-b alice timeline len = %d, want 0", len(siteBTL))
	}
}

func TestBillingEventIdempotencyAndSink(t *testing.T) {
	pool, schema := database(t)
	sink := &captureSink{}
	s := newStore(t, pool, schema, Config{Sink: sink})

	// Browser kind refused on IngestBillingEvent.
	if _, err := s.IngestBillingEvent(t.Context(), journey.EventInput{
		Scope:  "site-a",
		Kind:   journey.KindPageViewed,
		UserID: alice,
	}); !errors.Is(err, journey.ErrInvalid) {
		t.Fatalf("expected ErrInvalid for browser kind in IngestBillingEvent, got %v", err)
	}

	in := journey.EventInput{
		Scope:             "site-a",
		Kind:              journey.KindCheckoutPaid,
		UserID:            alice,
		ExternalID:        "evt_openrails_123",
		SignedIn:          true,
		ProductKey:        "pro",
		CheckoutSessionID: "cs_123",
		Properties:        map[string]any{"amount_cents": float64(1999)},
	}
	first, err := s.IngestBillingEvent(t.Context(), in)
	check(t, err)
	replay, err := s.IngestBillingEvent(t.Context(), in)
	check(t, err)
	if first.ID != replay.ID {
		t.Fatalf("duplicate external_id created second row: %q vs %q", first.ID, replay.ID)
	}
	if sink.count() != 1 {
		t.Fatalf("sink received %d writes, want 1 (duplicate must be a no-op)", sink.count())
	}

	// Same external_id in another scope is independent.
	inB := in
	inB.Scope = "site-b"
	other, err := s.IngestBillingEvent(t.Context(), inB)
	check(t, err)
	if other.ID == first.ID || other.Scope != "site-b" {
		t.Fatalf("cross-scope event collided: %+v", other)
	}
	if sink.count() != 2 {
		t.Fatalf("sink received %d writes, want 2", sink.count())
	}
}

func TestFunnelNonBuyersDropoffAndMultiScopeIsolation(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, Config{Now: func() time.Time { return t0.Add(2 * time.Hour) }})

	record := func(in journey.EventInput) {
		t.Helper()
		_, err := s.Record(t.Context(), in)
		check(t, err)
	}

	// 1. Alice: full paying funnel (anonymous page_viewed + cta_clicked -> stitched -> auth_completed -> checkout_created -> checkout_paid).
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0, Kind: journey.KindPageViewed, VisitorToken: "visitor-alice-0001", Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(2 * time.Minute), Kind: journey.KindCTAClicked, VisitorToken: "visitor-alice-0001", Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	_, err := s.Identify(t.Context(), "site-a", "visitor-alice-0001", alice)
	check(t, err)
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(3 * time.Minute), Kind: journey.KindAuthCompleted, UserID: alice, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	_, err = s.IngestBillingEvent(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(4 * time.Minute), Kind: journey.KindCheckoutCreated, UserID: alice, ExternalID: "evt_c_alice", SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	check(t, err)
	_, err = s.IngestBillingEvent(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(5 * time.Minute), Kind: journey.KindCheckoutPaid, UserID: alice, ExternalID: "evt_p_alice", SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	check(t, err)

	// 2. Anonymous bounce (pre_checkout_bounce).
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(10 * time.Minute), Kind: journey.KindPageViewed, VisitorToken: "visitor-bounce-0001", Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})

	// 3. Anonymous login wall drop (login_wall_drop).
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(11 * time.Minute), Kind: journey.KindPageViewed, VisitorToken: "visitor-loginwall-0001", Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(12 * time.Minute), Kind: journey.KindCTAClicked, VisitorToken: "visitor-loginwall-0001", Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(13 * time.Minute), Kind: journey.KindAuthStarted, VisitorToken: "visitor-loginwall-0001", Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})

	// 4. Bob: auth_to_checkout_drop (signed in, completed auth, never created checkout).
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(20 * time.Minute), Kind: journey.KindPageViewed, UserID: bob, SignedIn: true, Country: "GB", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(21 * time.Minute), Kind: journey.KindCTAClicked, UserID: bob, SignedIn: true, Country: "GB", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(22 * time.Minute), Kind: journey.KindAuthCompleted, UserID: bob, SignedIn: true, Country: "GB", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})

	// 5. Charlie: checkout_not_opened (checkout_created, never opened).
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(30 * time.Minute), Kind: journey.KindPageViewed, UserID: charlie, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(31 * time.Minute), Kind: journey.KindCTAClicked, UserID: charlie, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(32 * time.Minute), Kind: journey.KindAuthCompleted, UserID: charlie, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	_, err = s.IngestBillingEvent(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(33 * time.Minute), Kind: journey.KindCheckoutCreated, UserID: charlie, ExternalID: "evt_c_charlie", SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	check(t, err)

	// 6. Dana: checkout_opened_not_submitted (checkout_created + checkout_abandoned).
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(70 * time.Minute), Kind: journey.KindPageViewed, UserID: dana, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(71 * time.Minute), Kind: journey.KindCTAClicked, UserID: dana, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(72 * time.Minute), Kind: journey.KindAuthCompleted, UserID: dana, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	_, err = s.IngestBillingEvent(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(73 * time.Minute), Kind: journey.KindCheckoutCreated, UserID: dana, ExternalID: "evt_c_dana", SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	check(t, err)
	_, err = s.IngestBillingEvent(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(74 * time.Minute), Kind: journey.KindCheckoutAbandoned, UserID: dana, ExternalID: "evt_a_dana", SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	check(t, err)

	// 7. Erin: payment_declined:customer:insufficient_funds.
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(80 * time.Minute), Kind: journey.KindPageViewed, UserID: erin, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(81 * time.Minute), Kind: journey.KindCTAClicked, UserID: erin, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	record(journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(82 * time.Minute), Kind: journey.KindAuthCompleted, UserID: erin, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	_, err = s.IngestBillingEvent(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: t0.Add(83 * time.Minute), Kind: journey.KindCheckoutCreated, UserID: erin, ExternalID: "evt_c_erin", SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	check(t, err)
	_, err = s.IngestBillingEvent(t.Context(), journey.EventInput{
		Scope:      "site-a",
		OccurredAt: t0.Add(84 * time.Minute),
		Kind:       journey.KindPaymentFailed,
		UserID:     erin,
		ExternalID: "evt_f_erin",
		SignedIn:   true,
		Country:    "US",
		ProductKey: "pro",
		Attribution: journey.Attribution{
			Source:   "google",
			Campaign: "launch",
		},
		Properties: map[string]any{
			"decline_cause":  "customer",
			"decline_reason": "insufficient_funds",
		},
	})
	check(t, err)

	// Noise in another scope ("site-b") must never leak into "site-a".
	record(journey.EventInput{Scope: "site-b", OccurredAt: t0.Add(10 * time.Minute), Kind: journey.KindPageViewed, UserID: frank, SignedIn: true, Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google", Campaign: "launch"}})
	_, err = s.IngestBillingEvent(t.Context(), journey.EventInput{Scope: "site-b", OccurredAt: t0.Add(11 * time.Minute), Kind: journey.KindCheckoutPaid, UserID: frank, ExternalID: "evt_p_frank", SignedIn: true, Country: "US", ProductKey: "pro"})
	check(t, err)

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

func TestPruneAndRunPruner(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, Config{Now: func() time.Time { return now }})

	// 1. Expired unlinked (35 days old > 30d default) -> deleted.
	_, err := s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now.Add(-35 * 24 * time.Hour), Kind: journey.KindPageViewed, VisitorToken: "visitor-old-000001"})
	check(t, err)
	// 2. Recent unlinked (10 days old < 30d) -> kept.
	_, err = s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now.Add(-10 * 24 * time.Hour), Kind: journey.KindPageViewed, VisitorToken: "visitor-recent-0001"})
	check(t, err)
	// 3. Expired linked (200 days old > 180d default) -> deleted.
	_, err = s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now.Add(-200 * 24 * time.Hour), Kind: journey.KindPageViewed, UserID: alice})
	check(t, err)
	// 4. Recent linked (60 days old < 180d) -> kept.
	_, err = s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now.Add(-60 * 24 * time.Hour), Kind: journey.KindCTAClicked, UserID: alice})
	check(t, err)

	deleted, err := s.Prune(t.Context(), now, 0, 0)
	check(t, err)
	if deleted != 2 {
		t.Fatalf("pruned = %d, want 2", deleted)
	}

	var remaining int
	check(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM `+s.events).Scan(&remaining))
	if remaining != 2 {
		t.Fatalf("remaining events = %d, want 2", remaining)
	}

	// Verify RunPruner runs immediately and terminates cleanly on cancel.
	_, err = s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now.Add(-40 * 24 * time.Hour), Kind: journey.KindPageViewed, VisitorToken: "visitor-old-000002"})
	check(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- s.RunPruner(ctx, 20*time.Millisecond)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		check(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM `+s.events).Scan(&remaining))
		if remaining == 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("RunPruner returned %v, want context.Canceled", err)
	}
	if remaining != 2 {
		t.Fatalf("remaining events after RunPruner = %d, want 2", remaining)
	}
}

func TestEraseUserTxAtomicAndRollbackSafe(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	sink := &captureSink{}
	s := newStore(t, pool, schema, Config{Sink: sink, Now: func() time.Time { return now }})

	// Seed Alice in site-a: an OLD (>30d) unlinked event sharing visitor_hash,
	// a recent linked event, plus Bob in site-a and Alice in site-b.
	_, err := s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now.Add(-45 * 24 * time.Hour), Kind: journey.KindPageViewed, VisitorToken: "visitor-alice-erase1"})
	check(t, err)
	_, err = s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now.Add(-time.Hour), Kind: journey.KindPageViewed, VisitorToken: "visitor-alice-erase1"})
	check(t, err)
	_, err = s.Identify(t.Context(), "site-a", "visitor-alice-erase1", alice)
	check(t, err)
	_, err = s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now, Kind: journey.KindCTAClicked, UserID: alice})
	check(t, err)
	_, err = s.Record(t.Context(), journey.EventInput{Scope: "site-a", OccurredAt: now, Kind: journey.KindPageViewed, UserID: bob})
	check(t, err)
	_, err = s.Record(t.Context(), journey.EventInput{Scope: "site-b", OccurredAt: now, Kind: journey.KindPageViewed, VisitorToken: "visitor-alice-erase1"})
	check(t, err)
	_, err = s.Identify(t.Context(), "site-b", "visitor-alice-erase1", alice)
	check(t, err)

	// Nil tx rejected.
	if err := s.EraseUserTx(t.Context(), nil, "site-a", alice); !errors.Is(err, journey.ErrInvalid) {
		t.Fatalf("nil tx error = %v, want ErrInvalid", err)
	}

	// Aborted transaction must leave Alice's rows intact.
	tx, err := pool.Begin(t.Context())
	check(t, err)
	check(t, s.EraseUserTx(t.Context(), tx, "site-a", alice))
	check(t, tx.Rollback(t.Context()))

	tl, err := s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-a", UserID: alice})
	check(t, err)
	if len(tl) != 2 {
		t.Fatalf("after rollback alice timeline len = %d, want 2", len(tl))
	}

	// Committed transaction deletes Alice's linked AND older unlinked events
	// matching deleted visitor_hash in site-a only, and notifies ErasableSink.
	sink.mu.Lock()
	sink.erased = nil
	sink.mu.Unlock()
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(t.Context(), tx, "site-a", strings.ToUpper(alice))
	}))

	tl, err = s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-a", UserID: alice})
	check(t, err)
	if len(tl) != 0 {
		t.Fatalf("after erase alice site-a timeline len = %d, want 0", len(tl))
	}
	var unlinkedRemaining int
	check(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM `+s.events+` WHERE scope='site-a' AND visitor_hash=$1`,
		journey.HashVisitor("site-a", "visitor-alice-erase1")).Scan(&unlinkedRemaining))
	if unlinkedRemaining != 0 {
		t.Fatalf("older unlinked events sharing deleted visitor_hash survived erasure: %d", unlinkedRemaining)
	}
	var linkCount int
	check(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM `+s.links+` WHERE scope='site-a' AND user_id=$1`, alice).Scan(&linkCount))
	if linkCount != 0 {
		t.Fatalf("after erase alice site-a link count = %d, want 0", linkCount)
	}
	sink.mu.Lock()
	erasedCalls := len(sink.erased)
	sink.mu.Unlock()
	if erasedCalls != 1 {
		t.Fatalf("ErasableSink.EraseUser calls = %d, want 1", erasedCalls)
	}

	// Bob in site-a and Alice in site-b must remain untouched.
	bobTL, err := s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-a", UserID: bob})
	check(t, err)
	if len(bobTL) != 1 {
		t.Fatalf("bob site-a timeline len = %d, want 1", len(bobTL))
	}
	aliceB, err := s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-b", UserID: alice})
	check(t, err)
	if len(aliceB) != 1 {
		t.Fatalf("alice site-b timeline len = %d, want 1", len(aliceB))
	}
	check(t, pool.QueryRow(t.Context(), `SELECT count(*) FROM `+s.links+` WHERE scope='site-b' AND user_id=$1`, alice).Scan(&linkCount))
	if linkCount != 1 {
		t.Fatalf("alice site-b link count = %d, want 1", linkCount)
	}
}

func TestHTTPHandlerEndToEndWithPostgres(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, Config{})

	var user string
	h := journey.Handler(s, func(_ *http.Request) (journey.Viewer, error) {
		return journey.Viewer{
			Scope:       "site-http",
			UserID:      user,
			Country:     "US",
			DeviceClass: journey.DeviceMobile,
		}, nil
	})

	post := func(path string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		_ = json.NewEncoder(&buf).Encode(body)
		req := httptest.NewRequest(http.MethodPost, path, &buf)
		req.Header.Set("Content-Type", "application/json")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}

	// Anonymous page_viewed + cta_clicked.
	rr := post("/events", map[string]any{"kind": "page_viewed", "visitor_id": "visitor-e2e-000001", "signed_in": false, "path": "/pricing"})
	if rr.Code != http.StatusAccepted || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("page_viewed: code=%d cc=%q body=%s", rr.Code, rr.Header().Get("Cache-Control"), rr.Body.String())
	}
	rr = post("/events", map[string]any{"kind": "cta_clicked", "visitor_id": "visitor-e2e-000001", "signed_in": false, "product_key": "pro"})
	if rr.Code != http.StatusAccepted {
		t.Fatalf("cta_clicked: code=%d body=%s", rr.Code, rr.Body.String())
	}

	// Billing kind refused from browser.
	rr = post("/events", map[string]any{"kind": "checkout_paid", "visitor_id": "visitor-e2e-000001"})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("checkout_paid from browser: code=%d, want 400", rr.Code)
	}

	// User signs in and calls /identify -> backfills both anonymous events.
	user = alice
	rr = post("/identify", map[string]any{"visitor_id": "visitor-e2e-000001"})
	if rr.Code != http.StatusNoContent || rr.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("identify: code=%d cc=%q body=%s", rr.Code, rr.Header().Get("Cache-Control"), rr.Body.String())
	}

	tl, err := s.Timeline(t.Context(), journey.TimelineParams{Scope: "site-http", UserID: alice})
	check(t, err)
	if len(tl) != 2 {
		t.Fatalf("stitched timeline len = %d, want 2", len(tl))
	}
	if tl[0].Country != "US" || tl[0].DeviceClass != journey.DeviceMobile {
		t.Fatalf("viewer metadata not stored: %+v", tl[0])
	}
}

func TestTableCheckConstraints(t *testing.T) {
	pool, schema := database(t)
	table := pgx.Identifier{schema, "journey_events"}.Sanitize()
	insert := `INSERT INTO ` + table + ` (scope,kind,user_id,visitor_hash,country,device_class,properties) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb)`
	validHash := journey.HashVisitor("site-a", "vis-1")
	ok := []any{"site-a", "page_viewed", nil, validHash, "US", "desktop", `{}`}
	_, err := pool.Exec(t.Context(), insert, ok...)
	check(t, err)

	for name, mutate := range map[string]func([]any){
		"empty scope":      func(v []any) { v[0] = "" },
		"invalid kind":     func(v []any) { v[1] = "exit_survey" },
		"no identity":      func(v []any) { v[2] = nil; v[3] = nil },
		"bad visitor hash": func(v []any) { v[3] = "not-sha256" },
		"bad country":      func(v []any) { v[4] = "usa" },
		"bad device class": func(v []any) { v[5] = "watch" },
		"array properties": func(v []any) { v[6] = `[1,2,3]` },
	} {
		row := slices.Clone(ok)
		mutate(row)
		if _, err := pool.Exec(t.Context(), insert, row...); err == nil {
			t.Errorf("%s: DB check unexpectedly accepted row", name)
		}
	}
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

func TestMigrationUpgradeFrom0001AndPruneIndexPlans(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL journey tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_journey_upg_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})

	// 1. Apply only 0001_journey.up.sql to simulate an existing deployment.
	allMigs, err := chain.Load(schema)
	check(t, err)
	if len(allMigs) < 3 {
		t.Fatalf("expected at least 3 journey migrations, got %d", len(allMigs))
	}
	m, err := migratekit.NewPostgresFromPGXPool(pool, App)
	check(t, err)
	defer m.Close()
	check(t, m.WithSchema(schema).WithImmutableMigrations().ApplyMigrations(t.Context(), allMigs[:1]))

	// Seed pre-upgrade rows on 0001 schema.
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, Config{Now: func() time.Time { return now }})
	_, err = s.Record(t.Context(), journey.EventInput{
		Scope: "site-a", OccurredAt: now.Add(-200 * 24 * time.Hour),
		Kind: journey.KindPageViewed, VisitorToken: "visitor-stale-orphan-1",
	})
	check(t, err)
	_, err = s.Record(t.Context(), journey.EventInput{
		Scope: "site-a", OccurredAt: now.Add(-20 * 24 * time.Hour),
		Kind: journey.KindPageViewed, VisitorToken: "visitor-stale-active-1",
	})
	check(t, err)
	// Insert links directly with old linked_at (>180d) and recent linked_at.
	staleOrphanHash := journey.HashVisitor("site-a", "visitor-stale-orphan-1")
	staleActiveHash := journey.HashVisitor("site-a", "visitor-stale-active-1")
	recentOrphanHash := journey.HashVisitor("site-a", "visitor-recent-orphan1")
	_, err = pool.Exec(t.Context(),
		`INSERT INTO `+s.links+` (scope, visitor_hash, user_id, linked_at) VALUES
		('site-a', $1, $4, $5),
		('site-a', $2, $4, $5),
		('site-a', $3, $4, $6)`,
		staleOrphanHash, staleActiveHash, recentOrphanHash, alice,
		now.Add(-200*24*time.Hour), now.Add(-10*24*time.Hour),
	)
	check(t, err)
	// Link the active event to alice so only journey_events_visitor_idx (not unlinked_idx) covers it.
	_, err = pool.Exec(t.Context(),
		`UPDATE `+s.events+` SET user_id=$1 WHERE scope='site-a' AND visitor_hash=$2`,
		alice, staleActiveHash,
	)
	check(t, err)

	// 2. Upgrade to latest migrations (0002 + 0003) and validate.
	check(t, Migrate(t.Context(), pool, schema))
	check(t, Validate(t.Context(), pool, schema))

	// 3. Verify Prune deletes expired event + orphaned stale link, while keeping
	//    stale link that still has a linked event and recent orphaned link.
	deleted, err := s.Prune(t.Context(), now, 0, 0)
	check(t, err)
	if deleted != 1 {
		t.Fatalf("pruned events = %d, want 1", deleted)
	}
	var keptHashes []string
	rows, err := pool.Query(t.Context(), `SELECT visitor_hash FROM `+s.links+` WHERE scope='site-a' ORDER BY visitor_hash`)
	check(t, err)
	keptHashes, err = pgx.CollectRows(rows, pgx.RowTo[string])
	check(t, err)
	wantKept := []string{staleActiveHash, recentOrphanHash}
	slices.Sort(wantKept)
	if !slices.Equal(keptHashes, wantKept) {
		t.Fatalf("kept visitor links = %v, want %v", keptHashes, wantKept)
	}

	// 4. Verify EXPLAIN for the Prune visitor-links query uses BOTH new indexes.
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
		now.Add(-180*24*time.Hour), pruneBatch,
	)
	if !strings.Contains(plan, "journey_visitor_links_linked_at_idx") {
		t.Errorf("Prune plan missing journey_visitor_links_linked_at_idx:\n%s", plan)
	}
	if !strings.Contains(plan, "journey_events_visitor_idx") {
		t.Errorf("Prune plan missing journey_events_visitor_idx:\n%s", plan)
	}
}

func TestHighIntentNonBuyersDropoffAndFunnelParity(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, Config{Now: func() time.Time { return t0.Add(3 * time.Hour) }})

	rec := func(in journey.EventInput) {
		t.Helper()
		_, err := s.Record(t.Context(), in)
		check(t, err)
	}

	// Alice: earlier event has product_key/country/source, newer event has empty fields;
	// two payment_failed events -> must pick LATEST payment_failed reason AND latest non-empty metadata.
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0, Kind: journey.KindPageViewed, UserID: alice,
		Country: "CA", ProductKey: "starter", Attribution: journey.Attribution{Source: "reddit"},
	})
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(2 * time.Minute), Kind: journey.KindPaymentFailed, UserID: alice,
		ExternalID: "evt_af1", ProductKey: "pro", Country: "US",
		Properties: map[string]any{"decline_cause": "issuer", "decline_reason": "do_not_honor", "pad": strings.Repeat("x", 1024)},
	})
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(4 * time.Minute), Kind: journey.KindPaymentFailed, UserID: alice,
		ExternalID: "evt_af2",
		Properties: map[string]any{"decline_cause": "customer", "decline_reason": "insufficient_funds", "pad": strings.Repeat("y", 1024)},
	})

	// Bob: checkout_created with opened=true, then checkout_abandoned with opened=false
	// -> matches dropoffReasonSQL's OR branch (checkout_opened_not_submitted).
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(10 * time.Minute), Kind: journey.KindCheckoutCreated, UserID: bob,
		ExternalID: "evt_bc1", Country: "DE", ProductKey: "pro", Attribution: journey.Attribution{Source: "google"},
		Properties: map[string]any{"opened": true},
	})
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(11 * time.Minute), Kind: journey.KindCheckoutAbandoned, UserID: bob,
		ExternalID: "evt_ba1", Country: "DE", ProductKey: "pro", Attribution: journey.Attribution{Source: "google"},
		Properties: map[string]any{"opened": false},
	})

	// Charlie: browser events with country=US/source=google, then server billing checkout_paid
	// WITHOUT country/source -> DropoffReasons(Country=US, Source=google) MUST still exclude Charlie!
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(20 * time.Minute), Kind: journey.KindPageViewed, UserID: charlie,
		Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google"},
	})
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(21 * time.Minute), Kind: journey.KindCheckoutPaid, UserID: charlie,
		ExternalID: "evt_cp1", ProductKey: "pro",
	})

	// Dana: checkout_abandoned with stage=not_opened (no checkout_created opened=true) -> checkout_not_opened.
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(70 * time.Minute), Kind: journey.KindCheckoutCreated, UserID: dana,
		ExternalID: "evt_dc1", Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google"},
	})
	rec(journey.EventInput{
		Scope: "site-a", OccurredAt: t0.Add(71 * time.Minute), Kind: journey.KindCheckoutAbandoned, UserID: dana,
		ExternalID: "evt_da1", Country: "US", ProductKey: "pro", Attribution: journey.Attribution{Source: "google"},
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

	// Verify EXPLAIN for HighIntentNonBuyers lateral lookups uses journey_events_user_idx.
	nbPlan := explainPlan(t, pool, `WITH top_users AS (
	SELECT user_id, count(*)::bigint AS intent_count, max(occurred_at) AS last_seen_at,
		bool_or(kind = 'payment_failed') AS has_payment_failed
	FROM `+s.events+`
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
	FROM `+s.events+` e
	WHERE u.has_payment_failed AND e.scope = $1 AND e.user_id = u.user_id AND e.occurred_at>=$2 AND e.occurred_at<$3 AND e.kind = 'payment_failed'
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lf ON true
LEFT JOIN LATERAL (
	SELECT product_key
	FROM `+s.events+` e
	WHERE e.scope = $1 AND e.user_id = u.user_id AND e.occurred_at>=$2 AND e.occurred_at<$3 AND e.product_key <> ''
	ORDER BY e.occurred_at DESC, e.id DESC
	LIMIT 1
) lp ON true`,
		"site-a", t0, t0.Add(2*time.Hour), 2, 10,
	)
	if !strings.Contains(nbPlan, "journey_events_user_idx") {
		t.Errorf("HighIntentNonBuyers lateral plan missing journey_events_user_idx:\n%s", nbPlan)
	}
}

func TestUnauthenticatedEventDoesNotPoisonLinkedUserAndIdentifyCap(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, Config{})

	const tok = "visitor-linked-cap-001"
	_, err := s.Identify(t.Context(), "site-a", tok, alice)
	check(t, err)

	// Unauthenticated event (UserID == "", SignedIn == false) sharing tok must
	// NOT auto-attach to alice's timeline.
	ev, err := s.Record(t.Context(), journey.EventInput{
		Scope:        "site-a",
		Kind:         journey.KindPageViewed,
		VisitorToken: tok,
		SignedIn:     false,
		Path:         "/spoofed",
	})
	check(t, err)
	if ev.UserID != "" {
		t.Fatalf("unauthenticated event attached to user_id %q, want empty", ev.UserID)
	}

	// Identify caps new orphan visitor links per (scope, user_id).
	for i := 1; i < journey.MaxVisitorLinksPerUser; i++ {
		_, err := s.Identify(t.Context(), "site-a", fmt.Sprintf("visitor-link-slot-%04d", i), alice)
		check(t, err)
	}
	// Re-identifying an already-linked token remains idempotent even at the cap.
	if _, err := s.Identify(t.Context(), "site-a", tok, alice); err != nil {
		t.Fatalf("re-identifying existing token failed at cap: %v", err)
	}
	// A brand-new token past the cap is refused with ErrInvalid.
	if _, err := s.Identify(t.Context(), "site-a", "visitor-link-overflow-99", alice); !errors.Is(err, journey.ErrInvalid) {
		t.Fatalf("overflow Identify error = %v, want ErrInvalid", err)
	}
}
