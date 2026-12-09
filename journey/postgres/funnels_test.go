package postgres_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/journey"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
)

func boolPtr(v bool) *bool { return &v }

func TestNamedFunnelsCRUDAndScopeIsolation(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, journeypg.Config{Now: func() time.Time { return now }})

	// Empty list returns non-nil empty slice.
	empty, err := s.ListFunnels(t.Context(), "site-a")
	check(t, err)
	if empty == nil || len(empty) != 0 {
		t.Fatalf("empty list = %#v, want empty non-nil slice", empty)
	}

	// Get/Delete on missing slug return ErrNotFound.
	if _, err := s.GetFunnel(t.Context(), "site-a", "subscribe-flow"); !errors.Is(err, journey.ErrNotFound) {
		t.Fatalf("GetFunnel missing = %v, want ErrNotFound", err)
	}
	if err := s.DeleteFunnel(t.Context(), "site-a", "subscribe-flow"); !errors.Is(err, journey.ErrNotFound) {
		t.Fatalf("DeleteFunnel missing = %v, want ErrNotFound", err)
	}

	// Save two funnels in site-a and one with the same slug in site-b.
	subDef := journey.FunnelDefinition{
		Scope:         "site-a",
		Slug:          "subscribe-flow",
		Name:          "Subscribe Flow",
		Description:   "Landing to checkout paid",
		WindowSeconds: 86400,
		Steps: []journey.FunnelStepDef{
			{Name: "Visited /subscribe", Event: journey.KindPageViewed, Path: "/subscribe"},
			{Name: "Clicked Buy", Event: journey.KindCTAClicked, CTA: "buy_clicked"},
			{Name: "Paid", Event: journey.KindCheckoutPaid},
		},
	}
	savedA1, err := s.SaveFunnel(t.Context(), subDef)
	check(t, err)
	if savedA1.ID == "" || !savedA1.CreatedAt.Equal(now) || !savedA1.UpdatedAt.Equal(now) {
		t.Fatalf("unexpected saved funnel: %+v", savedA1)
	}

	now = now.Add(5 * time.Minute)
	savedA2, err := s.SaveFunnel(t.Context(), journey.FunnelDefinition{
		Scope: "site-a",
		Slug:  "signup-flow",
		Name:  "Sign-up Flow",
		Steps: []journey.FunnelStepDef{
			{Name: "Anon Buy CTA", Event: journey.KindCTAClicked, CTA: "buy_clicked", SignedIn: boolPtr(false)},
			{Name: "Auth Started", Event: journey.KindAuthStarted},
			{Name: "Auth Completed", Event: journey.KindAuthCompleted},
		},
	})
	check(t, err)

	savedB1, err := s.SaveFunnel(t.Context(), journey.FunnelDefinition{
		Scope: "site-b",
		Slug:  "subscribe-flow",
		Name:  "Site B Subscribe",
		Steps: []journey.FunnelStepDef{
			{Name: "Landing", Event: journey.KindPageViewed},
			{Name: "Paid", Event: journey.KindCheckoutPaid},
		},
	})
	check(t, err)
	if savedB1.ID == savedA1.ID {
		t.Fatalf("site-b funnel shared ID with site-a: %s", savedB1.ID)
	}

	// Upsert updates existing slug in place (preserving ID & CreatedAt, bumping UpdatedAt).
	now = now.Add(10 * time.Minute)
	subDef.Name = "Subscribe Flow v2"
	subDef.WindowSeconds = 3600
	updatedA1, err := s.SaveFunnel(t.Context(), subDef)
	check(t, err)
	if updatedA1.ID != savedA1.ID {
		t.Fatalf("upsert changed ID: %q vs %q", updatedA1.ID, savedA1.ID)
	}
	if !updatedA1.CreatedAt.Equal(savedA1.CreatedAt) {
		t.Fatalf("upsert changed CreatedAt: %v vs %v", updatedA1.CreatedAt, savedA1.CreatedAt)
	}
	if !updatedA1.UpdatedAt.Equal(now) || updatedA1.Name != "Subscribe Flow v2" || updatedA1.WindowSeconds != 3600 {
		t.Fatalf("upsert did not apply updates: %+v", updatedA1)
	}

	// GetFunnel returns exact updated record and isolates scopes.
	gotA1, err := s.GetFunnel(t.Context(), "site-a", "subscribe-flow")
	check(t, err)
	if gotA1.Name != "Subscribe Flow v2" || len(gotA1.Steps) != 3 || gotA1.Steps[1].CTA != "buy_clicked" {
		t.Fatalf("GetFunnel site-a unexpected: %+v", gotA1)
	}
	gotB1, err := s.GetFunnel(t.Context(), "site-b", "subscribe-flow")
	check(t, err)
	if gotB1.Name != "Site B Subscribe" || len(gotB1.Steps) != 2 {
		t.Fatalf("GetFunnel site-b unexpected: %+v", gotB1)
	}

	// ListFunnels isolates scopes and orders by created_at ASC, slug ASC.
	listA, err := s.ListFunnels(t.Context(), "site-a")
	check(t, err)
	if len(listA) != 2 || listA[0].Slug != "subscribe-flow" || listA[1].Slug != "signup-flow" {
		t.Fatalf("ListFunnels site-a = %+v, want [subscribe-flow, signup-flow]", listA)
	}
	if listA[1].ID != savedA2.ID || listA[1].Steps[0].SignedIn == nil || *listA[1].Steps[0].SignedIn {
		t.Fatalf("ListFunnels site-a signup-flow step matcher not preserved: %+v", listA[1])
	}
	listB, err := s.ListFunnels(t.Context(), "site-b")
	check(t, err)
	if len(listB) != 1 || listB[0].Slug != "subscribe-flow" {
		t.Fatalf("ListFunnels site-b = %+v, want [subscribe-flow]", listB)
	}

	// DeleteFunnel deletes only in target scope.
	check(t, s.DeleteFunnel(t.Context(), "site-a", "subscribe-flow"))
	if _, err := s.GetFunnel(t.Context(), "site-a", "subscribe-flow"); !errors.Is(err, journey.ErrNotFound) {
		t.Fatalf("deleted funnel still found: %v", err)
	}
	if _, err := s.GetFunnel(t.Context(), "site-b", "subscribe-flow"); err != nil {
		t.Fatalf("deleting site-a funnel affected site-b: %v", err)
	}

	// DB check constraints reject invalid rows directly.
	table := pgx.Identifier{schema, "journey_funnels"}.Sanitize()
	insert := `INSERT INTO ` + table + ` (scope,slug,name,window_seconds,steps) VALUES ($1,$2,$3,$4,$5::jsonb)`
	validSteps := `[{"name":"A","event":"page_viewed"},{"name":"B","event":"checkout_paid"}]`
	badRows := map[string][]any{
		"bad slug":        {"site-a", "Bad Slug", "Name", 0, validSteps},
		"negative window": {"site-a", "valid-slug", "Name", -5, validSteps},
		"one step":        {"site-a", "valid-slug", "Name", 0, `[{"name":"A","event":"page_viewed"}]`},
		"object steps":    {"site-a", "valid-slug", "Name", 0, `{}`},
	}
	for name, row := range badRows {
		if _, err := pool.Exec(t.Context(), insert, row...); err == nil {
			t.Errorf("DB check constraint accepted %s", name)
		}
	}
}

func TestEvaluateTwoDistinctSavedFunnels(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return t0.Add(time.Hour) }
	s := newStore(t, pool, schema, journeypg.Config{Now: nowFn})
	bs := newBehaviorStore(t, pool, schema, nowFn)

	_, err := s.SaveFunnel(t.Context(), journey.FunnelDefinition{
		Scope: "site-a",
		Slug:  "subscribe-flow",
		Name:  "Subscribe Funnel",
		Steps: []journey.FunnelStepDef{
			{Name: "Visited /subscribe", Event: journey.KindPageViewed, Path: "/subscribe"},
			{Name: "Clicked Buy CTA", Event: journey.KindCTAClicked, CTA: "buy_clicked"},
			{Name: "Completed Checkout", Event: journey.KindCheckoutPaid},
		},
	})
	check(t, err)

	_, err = s.SaveFunnel(t.Context(), journey.FunnelDefinition{
		Scope: "site-a",
		Slug:  "signup-flow",
		Name:  "Sign-up Funnel",
		Steps: []journey.FunnelStepDef{
			{Name: "Anon Buy Click", Event: journey.KindCTAClicked, CTA: "buy_clicked", SignedIn: boolPtr(false)},
			{Name: "Started Auth", Event: journey.KindAuthStarted},
			{Name: "Completed Auth", Event: journey.KindAuthCompleted},
		},
	})
	check(t, err)

	rec := func(in behavior.EventInput) {
		t.Helper()
		_, err := bs.Record(t.Context(), in)
		check(t, err)
	}

	// 1. Alice (anonymous -> identified): completes BOTH subscribe-flow AND signup-flow!
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, AnonymousID: "visitor-alice-funnel-1", Path: "/subscribe", SignedIn: false})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(1 * time.Minute), Event: behavior.KindCTAClicked, AnonymousID: "visitor-alice-funnel-1", Path: "/subscribe", SignedIn: false, Properties: map[string]any{"cta": "buy_clicked"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(2 * time.Minute), Event: behavior.KindAuthStarted, AnonymousID: "visitor-alice-funnel-1", SignedIn: false})
	_, err = bs.Identify(t.Context(), "site-a", alice, "visitor-alice-funnel-1")
	check(t, err)
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(3 * time.Minute), Event: behavior.KindAuthCompleted, UserID: alice, SignedIn: true})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(4 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: alice, IdempotencyKey: "evt_paid_alice", SignedIn: true})

	// 2. Bob (already signed-in): completes subscribe-flow (steps 0, 1, 2), does NOT enter signup-flow (signed_in=true).
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(10 * time.Minute), Event: behavior.KindPageViewed, UserID: bob, Path: "/subscribe", SignedIn: true})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(11 * time.Minute), Event: behavior.KindCTAClicked, UserID: bob, Path: "/subscribe", SignedIn: true, Properties: map[string]any{"cta": "buy_clicked"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(12 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: bob, IdempotencyKey: "evt_paid_bob", SignedIn: true})

	// 3. Anonymous visitor v-anon-auth: visits /subscribe, clicks buy_clicked (anon), starts auth, drops before auth_completed.
	// subscribe-flow: steps 0, 1; signup-flow: steps 0, 1.
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(20 * time.Minute), Event: behavior.KindPageViewed, AnonymousID: "visitor-anon-auth-001", Path: "/subscribe", SignedIn: false})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(21 * time.Minute), Event: behavior.KindCTAClicked, AnonymousID: "visitor-anon-auth-001", Path: "/subscribe", SignedIn: false, Properties: map[string]any{"cta": "buy_clicked"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(22 * time.Minute), Event: behavior.KindAuthStarted, AnonymousID: "visitor-anon-auth-001", SignedIn: false})

	// 4. Anonymous visitor v-bounce: visits /subscribe and clicks a different CTA ("learn_more").
	// subscribe-flow: step 0 only; signup-flow: 0.
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(30 * time.Minute), Event: behavior.KindPageViewed, AnonymousID: "visitor-bounce-funnel1", Path: "/subscribe", SignedIn: false})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(31 * time.Minute), Event: behavior.KindCTAClicked, AnonymousID: "visitor-bounce-funnel1", SignedIn: false, Properties: map[string]any{"cta": "learn_more"}})

	// 5. Charlie (anon -> auth): clicked buy_clicked from /pricing (NOT /subscribe), started & completed auth.
	// subscribe-flow: 0 (never visited /subscribe); signup-flow: steps 0, 1, 2.
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(40 * time.Minute), Event: behavior.KindPageViewed, AnonymousID: "visitor-charlie-funnel", Path: "/pricing", SignedIn: false})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(41 * time.Minute), Event: behavior.KindCTAClicked, AnonymousID: "visitor-charlie-funnel", Path: "/pricing", SignedIn: false, Properties: map[string]any{"cta": "buy_clicked"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(42 * time.Minute), Event: behavior.KindAuthStarted, AnonymousID: "visitor-charlie-funnel", SignedIn: false})
	_, err = bs.Identify(t.Context(), "site-a", charlie, "visitor-charlie-funnel")
	check(t, err)
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(43 * time.Minute), Event: behavior.KindAuthCompleted, UserID: charlie, SignedIn: true})

	// 6. Noise in another scope must never affect site-a.
	rec(behavior.EventInput{Scope: "site-b", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: frank, Path: "/subscribe"})
	rec(behavior.EventInput{Scope: "site-b", OccurredAt: t0.Add(time.Minute), Event: behavior.KindCTAClicked, UserID: frank, Properties: map[string]any{"cta": "buy_clicked"}})
	rec(behavior.EventInput{Scope: "site-b", OccurredAt: t0.Add(2 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: frank, IdempotencyKey: "evt_paid_frank"})

	// Evaluate subscribe-flow:
	// Step 0 (/subscribe): 4 (alice, bob, v-anon-auth, v-bounce)
	// Step 1 (buy_clicked): 3 (alice, bob, v-anon-auth)
	// Step 2 (checkout_paid): 2 (alice, bob)
	subRes, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope: "site-a",
		Slug:  "subscribe-flow",
		From:  t0,
		To:    t0.Add(2 * time.Hour),
	})
	check(t, err)
	if subRes.Slug != "subscribe-flow" || subRes.Name != "Subscribe Funnel" {
		t.Fatalf("unexpected subscribe metadata: %+v", subRes)
	}
	wantSub := []int64{4, 3, 2}
	for i, want := range wantSub {
		if subRes.Steps[i].Actors != want {
			t.Errorf("subscribe-flow step %d (%s): actors=%d, want %d", i, subRes.Steps[i].Name, subRes.Steps[i].Actors, want)
		}
	}
	if subRes.Steps[1].DropoffCount != 1 || math.Abs(subRes.Steps[1].FromPrevRate-0.75) > 1e-9 || math.Abs(subRes.Steps[1].DropoffRate-0.25) > 1e-9 {
		t.Errorf("subscribe-flow step 1 rates wrong: %+v", subRes.Steps[1])
	}
	if subRes.Steps[2].DropoffCount != 1 || math.Abs(subRes.Steps[2].OverallRate-0.5) > 1e-9 {
		t.Errorf("subscribe-flow step 2 rates wrong: %+v", subRes.Steps[2])
	}

	// Evaluate signup-flow:
	// Step 0 (buy_clicked, signed_in=false): 3 (alice, v-anon-auth, charlie)
	// Step 1 (auth_started): 3 (alice, v-anon-auth, charlie)
	// Step 2 (auth_completed): 2 (alice, charlie)
	signRes, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope: "site-a",
		Slug:  "signup-flow",
		From:  t0,
		To:    t0.Add(2 * time.Hour),
	})
	check(t, err)
	wantSign := []int64{3, 3, 2}
	for i, want := range wantSign {
		if signRes.Steps[i].Actors != want {
			t.Errorf("signup-flow step %d (%s): actors=%d, want %d", i, signRes.Steps[i].Name, signRes.Steps[i].Actors, want)
		}
	}
	if signRes.Steps[2].DropoffCount != 1 || math.Abs(signRes.Steps[2].FromPrevRate-2.0/3.0) > 1e-9 {
		t.Errorf("signup-flow step 2 rates wrong: %+v", signRes.Steps[2])
	}
}

func TestEvaluateFunnelStrictOrdering(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, journeypg.Config{})
	bs := newBehaviorStore(t, pool, schema, nil)

	rec := func(in behavior.EventInput) {
		t.Helper()
		_, err := bs.Record(t.Context(), in)
		check(t, err)
	}

	// Alice: out-of-order! Hits step 2 (cta_clicked) BEFORE step 1 (page_viewed). Must NOT convert to step 2!
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindCTAClicked, UserID: alice, Properties: map[string]any{"cta": "buy"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(5 * time.Minute), Event: behavior.KindPageViewed, UserID: alice, Path: "/subscribe"})

	// Bob: skips middle step (page_viewed -> checkout_paid without cta_clicked). Must stop at step 0!
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: bob, Path: "/subscribe"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(2 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: bob, IdempotencyKey: "evt_bob"})

	// Charlie: exact timestamp tie (step 0 and step 1 at t0, step 2 at t0+1m) -> converts all 3!
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: charlie, Path: "/subscribe"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindCTAClicked, UserID: charlie, Properties: map[string]any{"cta": "buy"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(time.Minute), Event: behavior.KindCheckoutPaid, UserID: charlie, IdempotencyKey: "evt_charlie"})

	res, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope: "site-a",
		Steps: []journey.FunnelStepDef{
			{Name: "View", Event: journey.KindPageViewed, Path: "/subscribe"},
			{Name: "Click", Event: journey.KindCTAClicked, CTA: "buy"},
			{Name: "Pay", Event: journey.KindCheckoutPaid},
		},
	})
	check(t, err)
	// Step 0: alice, bob, charlie = 3
	// Step 1: charlie = 1 (alice clicked before viewing; bob never clicked)
	// Step 2: charlie = 1 (bob skipped step 1)
	want := []int64{3, 1, 1}
	for i, w := range want {
		if res.Steps[i].Actors != w {
			t.Errorf("step %d: actors=%d, want %d", i, res.Steps[i].Actors, w)
		}
	}

	// Single event matching two overlapping step definitions must NOT advance both steps at once.
	rec(behavior.EventInput{Scope: "site-overlap", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: dana, Path: "/subscribe"})
	overlapRes, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope: "site-overlap",
		Steps: []journey.FunnelStepDef{
			{Name: "Any Page View", Event: journey.KindPageViewed},
			{Name: "Subscribe View", Event: journey.KindPageViewed, Path: "/subscribe"},
		},
	})
	check(t, err)
	if overlapRes.Steps[0].Actors != 1 || overlapRes.Steps[1].Actors != 0 {
		t.Fatalf("single overlapping event advanced two steps: %+v", overlapRes.Steps)
	}
}

func TestEvaluateFunnelWindowSeconds(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, journeypg.Config{})
	bs := newBehaviorStore(t, pool, schema, nil)

	_, err := s.SaveFunnel(t.Context(), journey.FunnelDefinition{
		Scope:         "site-a",
		Slug:          "fast-checkout",
		Name:          "10-Min Checkout",
		WindowSeconds: 600, // 10 minutes
		Steps: []journey.FunnelStepDef{
			{Name: "Visit", Event: journey.KindPageViewed, Path: "/subscribe"},
			{Name: "Click", Event: journey.KindCTAClicked, CTA: "buy"},
			{Name: "Pay", Event: journey.KindCheckoutPaid},
		},
	})
	check(t, err)

	rec := func(in behavior.EventInput) {
		t.Helper()
		_, err := bs.Record(t.Context(), in)
		check(t, err)
	}

	// Alice: exact 10m boundary -> converts all 3 steps.
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: alice, Path: "/subscribe"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(5 * time.Minute), Event: behavior.KindCTAClicked, UserID: alice, Properties: map[string]any{"cta": "buy"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(10 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: alice, IdempotencyKey: "evt_w_alice"})

	// Bob: step 1 arrives at 11m (outside 10m window) -> stops at step 0.
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: bob, Path: "/subscribe"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(11 * time.Minute), Event: behavior.KindCTAClicked, UserID: bob, Properties: map[string]any{"cta": "buy"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(12 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: bob, IdempotencyKey: "evt_w_bob"})

	// Charlie: step 1 at 5m (in window), step 2 at 12m (outside 10m window from step 0) -> stops at step 1.
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: charlie, Path: "/subscribe"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(5 * time.Minute), Event: behavior.KindCTAClicked, UserID: charlie, Properties: map[string]any{"cta": "buy"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(12 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: charlie, IdempotencyKey: "evt_w_charlie"})

	// Dana: first attempt at t0 bounces, re-enters step 0 at t0+2h and completes within 8m -> converts all 3 steps!
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0, Event: behavior.KindPageViewed, UserID: dana, Path: "/subscribe"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(2 * time.Hour), Event: behavior.KindPageViewed, UserID: dana, Path: "/subscribe"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(2*time.Hour + 3*time.Minute), Event: behavior.KindCTAClicked, UserID: dana, Properties: map[string]any{"cta": "buy"}})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: t0.Add(2*time.Hour + 8*time.Minute), Event: behavior.KindCheckoutPaid, UserID: dana, IdempotencyKey: "evt_w_dana"})

	res, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope: "site-a",
		Slug:  "fast-checkout",
	})
	check(t, err)
	if res.WindowSeconds != 600 {
		t.Fatalf("WindowSeconds = %d, want 600", res.WindowSeconds)
	}
	// Step 0: alice, bob, charlie, dana = 4
	// Step 1: alice, charlie, dana = 3 (bob missed 10m window)
	// Step 2: alice, dana = 2 (charlie missed 10m window from step 0)
	want := []int64{4, 3, 2}
	for i, w := range want {
		if res.Steps[i].Actors != w {
			t.Errorf("windowed step %d: actors=%d, want %d", i, res.Steps[i].Actors, w)
		}
	}

	// Same funnel with ad-hoc WindowSeconds=0 (unlimited within query range) converts all 4!
	unbounded, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope:         "site-a",
		WindowSeconds: 0,
		Steps: []journey.FunnelStepDef{
			{Name: "Visit", Event: journey.KindPageViewed, Path: "/subscribe"},
			{Name: "Click", Event: journey.KindCTAClicked, CTA: "buy"},
			{Name: "Pay", Event: journey.KindCheckoutPaid},
		},
	})
	check(t, err)
	for i, w := range []int64{4, 4, 4} {
		if unbounded.Steps[i].Actors != w {
			t.Errorf("unbounded step %d: actors=%d, want %d", i, unbounded.Steps[i].Actors, w)
		}
	}
}

func TestEvaluateFunnelBucketsFiltersAndAdHoc(t *testing.T) {
	pool, schema := database(t)
	day1 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 12, 7, 14, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, journeypg.Config{})
	bs := newBehaviorStore(t, pool, schema, nil)

	rec := func(in behavior.EventInput) {
		t.Helper()
		_, err := bs.Record(t.Context(), in)
		check(t, err)
	}

	// Alice (day 1, 10:55 -> 11:05 cross-hour conversion, US, google, /pricing/annual):
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: day1.Add(55 * time.Minute), Event: behavior.KindPageViewed, UserID: alice, Path: "/pricing/annual", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "q4"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: day1.Add(65 * time.Minute), Event: behavior.KindCTAClicked, UserID: alice, Path: "/pricing/annual", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "q4", Properties: map[string]any{"cta": "annual_buy"}})

	// Bob (day 1, 11:10 -> drops after /pricing, US, google):
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: day1.Add(70 * time.Minute), Event: behavior.KindPageViewed, UserID: bob, Path: "/pricing", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "q4"})

	// Charlie (day 1, 11:20 -> /about does NOT match /pricing*, US, google):
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: day1.Add(80 * time.Minute), Event: behavior.KindPageViewed, UserID: charlie, Path: "/about", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "q4"})

	// Dana (day 2, 14:15 -> converts, US, google, /pricing):
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: day2.Add(15 * time.Minute), Event: behavior.KindPageViewed, UserID: dana, Path: "/pricing", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "q4"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: day2.Add(20 * time.Minute), Event: behavior.KindCTAClicked, UserID: dana, Path: "/pricing", Country: "US", ProductKey: "pro", UTMSource: "google", UTMCampaign: "q4", Properties: map[string]any{"cta": "annual_buy"}})

	// Erin (day 2, 14:30 -> converts, GB, newsletter, /pricing -> excluded by US/google filter):
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: day2.Add(30 * time.Minute), Event: behavior.KindPageViewed, UserID: erin, Path: "/pricing", Country: "GB", ProductKey: "pro", UTMSource: "newsletter", UTMCampaign: "q4"})
	rec(behavior.EventInput{Scope: "site-a", OccurredAt: day2.Add(35 * time.Minute), Event: behavior.KindCTAClicked, UserID: erin, Path: "/pricing", Country: "GB", ProductKey: "pro", UTMSource: "newsletter", UTMCampaign: "q4", Properties: map[string]any{"cta": "annual_buy"}})

	pricingSteps := []journey.FunnelStepDef{
		{Name: "Pricing Prefix View", Event: journey.KindPageViewed, Path: "/pricing*"},
		{Name: "Annual Buy Click", Event: journey.KindCTAClicked, CTA: "annual_buy"},
	}

	// Ad-hoc inline evaluation with hour grain + Country=US + Source=google.
	hourRes, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope:         "site-a",
		Steps:         pricingSteps,
		WindowSeconds: 1800, // 30m
		From:          day1,
		To:            day2.Add(2 * time.Hour),
		Grain:         "hour",
		Country:       "US",
		Source:        "google",
	})
	check(t, err)
	if hourRes.Slug != "" || hourRes.Grain != "hour" {
		t.Fatalf("unexpected ad-hoc header: %+v", hourRes)
	}
	// Overall (US + google, /pricing*): alice (converted), bob (step 0), dana (converted) => [3, 2].
	if hourRes.Steps[0].Actors != 3 || hourRes.Steps[1].Actors != 2 {
		t.Fatalf("overall US/google steps = [%d, %d], want [3, 2]", hourRes.Steps[0].Actors, hourRes.Steps[1].Actors)
	}
	// Hourly buckets:
	// - day1 10:00: alice entered at 10:55 and converted at 11:05 (within 30m) => [1, 1]
	// - day1 11:00: bob entered at 11:10 and dropped => [1, 0]
	// - day2 14:00: dana entered at 14:15 and converted at 14:20 => [1, 1]
	if len(hourRes.Buckets) != 3 {
		t.Fatalf("hour buckets len = %d (%+v), want 3", len(hourRes.Buckets), hourRes.Buckets)
	}
	wantBuckets := []struct {
		at time.Time
		s0 int64
		s1 int64
	}{
		{day1, 1, 1},
		{day1.Add(time.Hour), 1, 0},
		{day2, 1, 1},
	}
	for i, wb := range wantBuckets {
		b := hourRes.Buckets[i]
		if !b.Bucket.Equal(wb.at) || b.Steps[0].Actors != wb.s0 || b.Steps[1].Actors != wb.s1 {
			t.Errorf("hour bucket[%d] = (%v, [%d, %d]), want (%v, [%d, %d])",
				i, b.Bucket, b.Steps[0].Actors, b.Steps[1].Actors, wb.at, wb.s0, wb.s1)
		}
	}

	// Daily grain without Country/Source filters includes Erin on day 2.
	dayRes, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope:         "site-a",
		Steps:         pricingSteps,
		WindowSeconds: 1800,
		From:          day1,
		To:            day2.Add(2 * time.Hour),
		Grain:         "day",
	})
	check(t, err)
	if dayRes.Steps[0].Actors != 4 || dayRes.Steps[1].Actors != 3 {
		t.Fatalf("overall unfiltered steps = [%d, %d], want [4, 3]", dayRes.Steps[0].Actors, dayRes.Steps[1].Actors)
	}
	if len(dayRes.Buckets) != 2 {
		t.Fatalf("day buckets len = %d, want 2", len(dayRes.Buckets))
	}
	wantDay1 := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	wantDay2 := time.Date(2026, 12, 7, 0, 0, 0, 0, time.UTC)
	if !dayRes.Buckets[0].Bucket.Equal(wantDay1) || dayRes.Buckets[0].Steps[0].Actors != 2 || dayRes.Buckets[0].Steps[1].Actors != 1 {
		t.Errorf("day 1 bucket unexpected: %+v", dayRes.Buckets[0])
	}
	if !dayRes.Buckets[1].Bucket.Equal(wantDay2) || dayRes.Buckets[1].Steps[0].Actors != 2 || dayRes.Buckets[1].Steps[1].Actors != 2 {
		t.Errorf("day 2 bucket unexpected: %+v", dayRes.Buckets[1])
	}

	// Verify ad-hoc evaluation did not persist anything to journey_funnels.
	saved, err := s.ListFunnels(t.Context(), "site-a")
	check(t, err)
	if len(saved) != 0 {
		t.Fatalf("ad-hoc evaluation persisted funnels: %+v", saved)
	}

	// Verify GB-only filter sees only Erin.
	gbRes, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope:   "site-a",
		Steps:   pricingSteps,
		Country: "gb",
		Source:  "newsletter",
	})
	check(t, err)
	if gbRes.Steps[0].Actors != 1 || gbRes.Steps[1].Actors != 1 {
		t.Fatalf("GB/newsletter steps = [%d, %d], want [1, 1]", gbRes.Steps[0].Actors, gbRes.Steps[1].Actors)
	}
}

func TestEvaluateFunnelSQLParityWithReference(t *testing.T) {
	pool, schema := database(t)
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, journeypg.Config{})
	bs := newBehaviorStore(t, pool, schema, nil)

	rec := func(in behavior.EventInput) {
		t.Helper()
		_, err := bs.Record(t.Context(), in)
		check(t, err)
	}

	// Alice enters step 0 in 10:00 AND re-enters step 0 in 11:00, then completes
	// step 1 at 11:05 and step 2 at 11:08.
	// - With window=0 (unlimited): BOTH 10:00 and 11:00 buckets convert all 3 steps.
	// - With window=1800 (30m): 10:00 bucket stops at step 0 (10:10 -> 11:05 > 30m),
	//   while 11:00 bucket converts all 3 steps (11:00 -> 11:08 <= 30m).
	rec(behavior.EventInput{Scope: "site-p", OccurredAt: t0.Add(10 * time.Minute), Event: behavior.KindPageViewed, UserID: alice, Path: "/sub"})
	rec(behavior.EventInput{Scope: "site-p", OccurredAt: t0.Add(60 * time.Minute), Event: behavior.KindPageViewed, UserID: alice, Path: "/sub"})
	rec(behavior.EventInput{Scope: "site-p", OccurredAt: t0.Add(65 * time.Minute), Event: behavior.KindCTAClicked, UserID: alice, Properties: map[string]any{"cta": "go"}})
	rec(behavior.EventInput{Scope: "site-p", OccurredAt: t0.Add(68 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: alice, IdempotencyKey: "evt_p_a"})

	// Bob enters at 10:50, hits step 1 at 11:05 (within 30m), drops before step 2.
	rec(behavior.EventInput{Scope: "site-p", OccurredAt: t0.Add(50 * time.Minute), Event: behavior.KindPageViewed, UserID: bob, Path: "/sub"})
	rec(behavior.EventInput{Scope: "site-p", OccurredAt: t0.Add(65 * time.Minute), Event: behavior.KindCTAClicked, UserID: bob, Properties: map[string]any{"cta": "go"}})

	// Charlie hits step 1 and step 2 WITHOUT ever hitting step 0 -> contributes 0 everywhere.
	rec(behavior.EventInput{Scope: "site-p", OccurredAt: t0.Add(15 * time.Minute), Event: behavior.KindCTAClicked, UserID: charlie, Properties: map[string]any{"cta": "go"}})
	rec(behavior.EventInput{Scope: "site-p", OccurredAt: t0.Add(16 * time.Minute), Event: behavior.KindCheckoutPaid, UserID: charlie, IdempotencyKey: "evt_p_c"})

	steps := []journey.FunnelStepDef{
		{Name: "View", Event: journey.KindPageViewed, Path: "/sub"},
		{Name: "Click", Event: journey.KindCTAClicked, CTA: "go"},
		{Name: "Pay", Event: journey.KindCheckoutPaid},
	}

	// Unbounded + hourly grain.
	unbounded, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope: "site-p", Steps: steps, Grain: "hour",
	})
	check(t, err)
	if unbounded.Steps[0].Actors != 2 || unbounded.Steps[1].Actors != 2 || unbounded.Steps[2].Actors != 1 {
		t.Fatalf("unbounded overall = %+v, want [2, 2, 1]", unbounded.Steps)
	}
	if len(unbounded.Buckets) != 2 {
		t.Fatalf("unbounded buckets len = %d, want 2", len(unbounded.Buckets))
	}
	// 10:00 bucket: alice ([1,1,1]) + bob ([1,1,0]) => [2, 2, 1].
	if !unbounded.Buckets[0].Bucket.Equal(t0) ||
		unbounded.Buckets[0].Steps[0].Actors != 2 || unbounded.Buckets[0].Steps[1].Actors != 2 || unbounded.Buckets[0].Steps[2].Actors != 1 {
		t.Errorf("unbounded 10:00 bucket = %+v, want [2, 2, 1]", unbounded.Buckets[0])
	}
	// 11:00 bucket: alice ([1,1,1]) => [1, 1, 1].
	if !unbounded.Buckets[1].Bucket.Equal(t0.Add(time.Hour)) ||
		unbounded.Buckets[1].Steps[0].Actors != 1 || unbounded.Buckets[1].Steps[1].Actors != 1 || unbounded.Buckets[1].Steps[2].Actors != 1 {
		t.Errorf("unbounded 11:00 bucket = %+v, want [1, 1, 1]", unbounded.Buckets[1])
	}

	// 30-minute window + hourly grain.
	windowed, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope: "site-p", Steps: steps, WindowSeconds: 1800, Grain: "hour",
	})
	check(t, err)
	if windowed.Steps[0].Actors != 2 || windowed.Steps[1].Actors != 2 || windowed.Steps[2].Actors != 1 {
		t.Fatalf("windowed overall = %+v, want [2, 2, 1]", windowed.Steps)
	}
	// 10:00 bucket: alice (10:10 -> 11:05 > 30m => [1,0,0]) + bob (10:50 -> 11:05 <= 30m => [1,1,0]) => [2, 1, 0].
	if windowed.Buckets[0].Steps[0].Actors != 2 || windowed.Buckets[0].Steps[1].Actors != 1 || windowed.Buckets[0].Steps[2].Actors != 0 {
		t.Errorf("windowed 10:00 bucket = %+v, want [2, 1, 0]", windowed.Buckets[0])
	}
	// 11:00 bucket: alice (11:00 -> 11:08 <= 30m => [1,1,1]) => [1, 1, 1].
	if windowed.Buckets[1].Steps[0].Actors != 1 || windowed.Buckets[1].Steps[1].Actors != 1 || windowed.Buckets[1].Steps[2].Actors != 1 {
		t.Errorf("windowed 11:00 bucket = %+v, want [1, 1, 1]", windowed.Buckets[1])
	}

	// Empty scope (no events) with and without grain must return 0 actors cleanly;
	// with grain set, Buckets must be a non-nil empty slice.
	for _, g := range []string{"", "hour"} {
		empty, err := s.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
			Scope: "site-empty", Steps: steps, Grain: g,
		})
		check(t, err)
		if len(empty.Steps) != 3 || empty.Steps[0].Actors != 0 || empty.Steps[1].Actors != 0 || empty.Steps[2].Actors != 0 || len(empty.Buckets) != 0 {
			t.Fatalf("empty funnel (grain=%q) = %+v", g, empty)
		}
		if g != "" && empty.Buckets == nil {
			t.Fatalf("empty funnel (grain=%q) returned nil Buckets, want non-nil empty slice", g)
		}
	}

	// Regression: DST spring-forward under a non-UTC session TimeZone (America/New_York)
	// must NOT shrink a UTC day bucket's window upper bound to 23 hours.
	// On 2026-03-08 (US spring-forward), 2026-03-08 00:00Z + interval '1 day' evaluates
	// to 23:00Z in America/New_York, which with WindowSeconds=1800 would wrongly drop
	// events at 23:45Z -> 23:55Z. Fixed 24-hour span preserves full UTC day conversion.
	nyCfg := pool.Config().Copy()
	nyCfg.ConnConfig.RuntimeParams["TimeZone"] = "America/New_York"
	nyPool, err := pgxpool.NewWithConfig(t.Context(), nyCfg)
	check(t, err)
	defer nyPool.Close()
	nyStore := newStore(t, nyPool, schema, journeypg.Config{})
	nyBeh := newBehaviorStore(t, nyPool, schema, nil)

	dstDay := time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC)
	_, err = nyBeh.Record(t.Context(), behavior.EventInput{
		Scope: "site-dst", OccurredAt: dstDay.Add(23*time.Hour + 45*time.Minute),
		Event: behavior.KindPageViewed, UserID: dana, Path: "/sub",
	})
	check(t, err)
	_, err = nyBeh.Record(t.Context(), behavior.EventInput{
		Scope: "site-dst", OccurredAt: dstDay.Add(23*time.Hour + 55*time.Minute),
		Event: behavior.KindCTAClicked, UserID: dana, Properties: map[string]any{"cta": "go"},
	})
	check(t, err)
	dstRes, err := nyStore.EvaluateFunnel(t.Context(), journey.EvaluateFunnelParams{
		Scope: "site-dst", Steps: steps[:2], WindowSeconds: 1800, Grain: "day",
	})
	check(t, err)
	if len(dstRes.Buckets) != 1 || !dstRes.Buckets[0].Bucket.Equal(dstDay) ||
		dstRes.Buckets[0].Steps[0].Actors != 1 || dstRes.Buckets[0].Steps[1].Actors != 1 {
		t.Fatalf("DST spring-forward day bucket = %+v, want [1, 1] at %v", dstRes.Buckets, dstDay)
	}
}
