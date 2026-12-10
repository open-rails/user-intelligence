package postgres

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
)

func TestPostgresQuerySegmentsAndKeysetPagination(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	check(t, behaviorpg.Migrate(ctx, pool, schema))
	check(t, outbox.Migrate(ctx, pool, schema))

	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)
	beh, err := behaviorpg.New(pool, behaviorpg.Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)
	ob, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "seg-site", Now: func() time.Time { return now }})
	check(t, err)

	u1 := "11111111-1111-4111-8111-111111111111" // active pro, opted-in, viewed, NOT paid
	u2 := "22222222-2222-4222-8222-222222222222" // active pro, opted-in, viewed, NOT paid, suppressed email
	u3 := "33333333-3333-4333-8333-333333333333" // active pro, opted-in, viewed AND paid
	u4 := "44444444-4444-4444-8444-444444444444" // active pro, opted-in, viewed, NOT paid
	u5 := "55555555-5555-4555-8555-555555555555" // erased!

	for _, uid := range []string{u1, u2, u3, u4, u5} {
		_, err := s.UpsertTraits(ctx, "seg-site", uid, map[string]any{"tier": "gold", "lang": "en"})
		check(t, err)
		_, err = s.UpdateBilling(ctx, "seg-site", uid, profiles.Billing{
			Status:  "active",
			PlanKey: "pro_monthly",
			Active:  true,
		})
		check(t, err)
		_, err = s.SetConsent(ctx, "seg-site", uid, profiles.Consent{
			EmailMarketing:    true,
			ProactiveOutreach: true,
			Topics:            map[string]bool{"updates": true},
		})
		check(t, err)
		_, err = beh.Record(ctx, behavior.EventInput{
			Scope:      "seg-site",
			Event:      behavior.KindContentViewed,
			UserID:     uid,
			OccurredAt: now.Add(-1 * time.Hour),
		})
		check(t, err)
	}

	// Suppress u2 on email, mark u3 as paid, erase u5.
	check(t, ob.Suppress(ctx, "seg-site", outbox.ChannelEmail, u2, "u2@example.com", outbox.ReasonHardBounce, "test"))
	_, err = beh.Record(ctx, behavior.EventInput{
		Scope:      "seg-site",
		Event:      behavior.KindCheckoutPaid,
		UserID:     u3,
		OccurredAt: now.Add(-30 * time.Minute),
	})
	check(t, err)
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(ctx, tx, "seg-site", u5)
	}))

	activeTrue := true
	maxPro := 0
	q := profiles.SegmentQuery{
		BillingActive:     &activeTrue,
		BillingPlanKeys:   []string{"pro_monthly"},
		TraitsEquals:      map[string]any{"tier": "gold"},
		ConsentChannel:    "email",
		ConsentTopic:      "updates",
		ExcludeSuppressed: true,
		MaxProactive30d:   &maxPro,
		HasEvent:          &profiles.SegmentEventFilter{Event: "content_viewed", WithinSeconds: 7200, MinCount: 1},
		NotEvent:          &profiles.SegmentEventFilter{Event: "checkout_paid", WithinSeconds: 7200},
		Limit:             1,
	}

	// Paginate 1 by 1: should match ONLY u1 and u4 in strict ascending user_id order.
	page1, err := s.QuerySegments(ctx, "seg-site", q)
	check(t, err)
	if len(page1.Items) != 1 || page1.Items[0].UserID != u1 || !page1.HasMore || page1.NextCursor == "" {
		t.Fatalf("unexpected page1: %+v", page1)
	}
	q.Cursor = page1.NextCursor
	page2, err := s.QuerySegments(ctx, "seg-site", q)
	check(t, err)
	if len(page2.Items) != 1 || page2.Items[0].UserID != u4 || page2.HasMore || page2.NextCursor != "" {
		t.Fatalf("unexpected page2: %+v", page2)
	}

	// Cross-scope cursor reuse must fail with ErrInvalid.
	if _, err := s.QuerySegments(ctx, "other-site", q); !errors.Is(err, profiles.ErrInvalid) {
		t.Fatalf("cross-scope cursor: got %v, want ErrInvalid", err)
	}
}

func TestPostgresMergeProfilesSemanticsAndConcurrency(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)

	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }})
	check(t, err)

	src := "11111111-1111-4111-8111-111111111111"
	tgt := "22222222-2222-4222-8222-222222222222"

	// Source: older billing, opted OUT of email, opted IN to sms & topic_a, TZ America/New_York, trait conflict + unique.
	tOld := now.Add(-2 * time.Hour)
	tNew := now.Add(-1 * time.Hour)
	_, err = s.UpsertTraits(ctx, "m-site", src, map[string]any{"src_only": "yes", "shared": "from_src"})
	check(t, err)
	_, err = s.UpdateBilling(ctx, "m-site", src, profiles.Billing{Status: "past_due", PlanKey: "starter", Active: false, UpdatedAt: &tOld})
	check(t, err)
	_, err = s.SetConsent(ctx, "m-site", src, profiles.Consent{
		EmailMarketing:    false, // stricter opt-out must WIN!
		SMSMarketing:      true,
		DiscordDM:         true,
		ProactiveOutreach: true,
		Topics:            map[string]bool{"news": true, "promo": false},
	})
	check(t, err)
	_, err = s.SetTimezone(ctx, "m-site", src, "America/New_York")
	check(t, err)
	_, err = s.RecordProactiveSend(ctx, "m-site", src, now.Add(-24*time.Hour))
	check(t, err)

	// Target: newer billing, opted IN to email/sms/proactive, NO timezone, trait conflict.
	_, err = s.UpsertTraits(ctx, "m-site", tgt, map[string]any{"tgt_only": "yes", "shared": "from_tgt"})
	check(t, err)
	_, err = s.UpdateBilling(ctx, "m-site", tgt, profiles.Billing{Status: "active", PlanKey: "pro", Active: true, UpdatedAt: &tNew})
	check(t, err)
	_, err = s.SetConsent(ctx, "m-site", tgt, profiles.Consent{
		EmailMarketing:    true,
		SMSMarketing:      true,
		DiscordDM:         false, // stricter opt-out must WIN!
		ProactiveOutreach: true,
		Topics:            map[string]bool{"news": true, "promo": true},
	})
	check(t, err)
	_, err = s.RecordProactiveSend(ctx, "m-site", tgt, now.Add(-48*time.Hour))
	check(t, err)

	var merged profiles.Profile
	var already bool
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var merr error
		merged, already, merr = s.MergeTx(ctx, tx, "m-site", src, tgt)
		return merr
	}))
	if already {
		t.Fatal("first merge unexpectedly returned alreadyMerged=true")
	}
	if merged.Traits["shared"] != "from_tgt" || merged.Traits["src_only"] != "yes" || merged.Traits["tgt_only"] != "yes" {
		t.Fatalf("unexpected merged traits: %+v", merged.Traits)
	}
	if merged.Billing.PlanKey != "pro" || !merged.Billing.Active {
		t.Fatalf("unexpected merged billing: %+v", merged.Billing)
	}
	if merged.Consent.EmailMarketing || !merged.Consent.SMSMarketing || merged.Consent.DiscordDM || !merged.Consent.ProactiveOutreach {
		t.Fatalf("stricter opt-out violated in merged consent: %+v", merged.Consent)
	}
	if !merged.Consent.Topics["news"] || merged.Consent.Topics["promo"] {
		t.Fatalf("stricter topic opt-out violated: %+v", merged.Consent.Topics)
	}
	if merged.Timezone != "America/New_York" {
		t.Fatalf("expected source timezone fallback, got %q", merged.Timezone)
	}
	if merged.ProactiveCount30d != 2 {
		t.Fatalf("expected unioned proactive_count_30d=2, got %d", merged.ProactiveCount30d)
	}

	// Source must be fenced with merged_into_user_id = tgt and erased_at != nil.
	srcAfter, err := s.Get(ctx, "m-site", src)
	check(t, err)
	if srcAfter.MergedIntoUserID != tgt || srcAfter.ErasedAt == nil || len(srcAfter.Traits) != 0 {
		t.Fatalf("source not properly fenced: %+v", srcAfter)
	}

	// Idempotent retry returns target cleanly with alreadyMerged=true.
	var retryMerged profiles.Profile
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var merr error
		retryMerged, already, merr = s.MergeTx(ctx, tx, "m-site", src, tgt)
		return merr
	}))
	if !already || retryMerged.UserID != tgt {
		t.Fatalf("expected idempotent retry: already=%v profile=%+v", already, retryMerged)
	}

	// Merging into an erased target returns ErrErased.
	erasedTgt := "33333333-3333-4333-8333-333333333333"
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(ctx, tx, "m-site", erasedTgt)
	}))
	err = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		_, _, merr := s.MergeTx(ctx, tx, "m-site", tgt, erasedTgt)
		return merr
	})
	if !errors.Is(err, profiles.ErrErased) {
		t.Fatalf("merge into erased target: got %v, want ErrErased", err)
	}

	// Deadlock-free concurrent opposing merges (A->B vs B->A): exactly one wins
	// and neither deadlocks (SQLSTATE 40P01).
	uA := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	uB := "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	_, err = s.UpsertTraits(ctx, "m-site", uA, map[string]any{"k": "a"})
	check(t, err)
	_, err = s.UpsertTraits(ctx, "m-site", uB, map[string]any{"k": "b"})
	check(t, err)

	var wg sync.WaitGroup
	errs := make([]error, 2)
	wg.Add(2)
	go func() {
		defer wg.Done()
		errs[0] = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			_, _, merr := s.MergeTx(ctx, tx, "m-site", uA, uB)
			return merr
		})
	}()
	go func() {
		defer wg.Done()
		errs[1] = pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			_, _, merr := s.MergeTx(ctx, tx, "m-site", uB, uA)
			return merr
		})
	}()
	wg.Wait()

	// Exactly one succeeds and the other sees ErrErased (no deadlock!).
	var okCount, erasedCount int
	for _, e := range errs {
		switch {
		case e == nil:
			okCount++
		case errors.Is(e, profiles.ErrErased):
			erasedCount++
		default:
			t.Fatalf("unexpected concurrent merge error (possible deadlock): %v", e)
		}
	}
	if okCount != 1 || erasedCount != 1 {
		t.Fatalf("expected 1 success + 1 ErrErased from opposing concurrent merges, got ok=%d erased=%d errs=%v", okCount, erasedCount, errs)
	}
}

func TestQuerySegmentsExternalEventResolver(t *testing.T) {
	pool, schema := database(t)
	ctx := t.Context()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	u1 := "11111111-1111-4111-8111-111111111111"
	u2 := "22222222-2222-4222-8222-222222222222"
	u3 := "33333333-3333-4333-8333-333333333333"

	var resolvedEvents []string
	resolver := SegmentEventResolverFunc(func(_ context.Context, scope string, filter profiles.SegmentEventFilter, _ time.Time) ([]string, error) {
		resolvedEvents = append(resolvedEvents, scope+":"+filter.Event)
		switch filter.Event {
		case "content_viewed":
			return []string{u1, u2}, nil
		case "checkout_paid":
			return []string{u2}, nil
		default:
			return nil, nil
		}
	})

	s, err := New(pool, Config{Schema: schema, Now: func() time.Time { return now }, EventResolver: resolver})
	check(t, err)
	for _, u := range []string{u1, u2, u3} {
		_, err = s.UpsertTraits(ctx, "seg-ext", u, map[string]any{"active": true})
		check(t, err)
	}

	// Zero rows in Postgres behavior_events — cohort comes strictly from EventResolver!
	page, err := s.QuerySegments(ctx, "seg-ext", profiles.SegmentQuery{
		HasEvent: &profiles.SegmentEventFilter{Event: "content_viewed", WithinSeconds: 3600},
		NotEvent: &profiles.SegmentEventFilter{Event: "checkout_paid", WithinSeconds: 3600},
	})
	check(t, err)
	if len(page.Items) != 1 || page.Items[0].UserID != u1 {
		t.Fatalf("external EventResolver QuerySegments = %+v, want only u1", page.Items)
	}
	if len(resolvedEvents) != 2 {
		t.Fatalf("expected 2 EventResolver calls, got %v", resolvedEvents)
	}

	// Empty HasEvent match short-circuits cleanly to 0 profiles.
	emptyPage, err := s.QuerySegments(ctx, "seg-ext", profiles.SegmentQuery{
		HasEvent: &profiles.SegmentEventFilter{Event: "unmatched_event", WithinSeconds: 3600},
	})
	check(t, err)
	if len(emptyPage.Items) != 0 {
		t.Fatalf("expected empty page when HasEvent resolver returns none, got %+v", emptyPage.Items)
	}
}
