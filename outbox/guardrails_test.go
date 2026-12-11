package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
)

func TestEvaluateQuietHoursDSTAndWindows(t *testing.T) {
	nyLoc, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("load America/New_York: %v", err)
	}
	tokyoLoc, err := time.LoadLocation("Asia/Tokyo")
	if err != nil {
		t.Fatalf("load Asia/Tokyo: %v", err)
	}

	qhWrap := outbox.QuietHours{StartHour: 22, EndHour: 8, Action: outbox.QuietHoursActionHold, DefaultTimezone: "UTC"}

	t.Run("spring-forward DST transition America/New_York", func(t *testing.T) {
		// 2026-03-08 02:00 springs forward to 03:00 EDT in America/New_York.
		// Evening before transition: 2026-03-07 23:00 EST (UTC-5) = 2026-03-08 04:00 UTC.
		now := time.Date(2026, 3, 7, 23, 0, 0, 0, nyLoc).UTC()
		inQuiet, next := outbox.EvaluateQuietHours(now, "America/New_York", qhWrap)
		if !inQuiet {
			t.Fatal("expected 23:00 EST to be in quiet hours 22..08")
		}
		// Next morning wall clock 08:00 EDT (UTC-4) = 2026-03-08 12:00 UTC (8 hours later, NOT 9!).
		want := time.Date(2026, 3, 8, 8, 0, 0, 0, nyLoc).UTC()
		if !next.Equal(want) {
			t.Fatalf("spring-forward nextAllowed = %v (%v NY), want %v (%v NY)", next, next.In(nyLoc), want, want.In(nyLoc))
		}
		if next.Sub(now) != 8*time.Hour {
			t.Fatalf("expected 8h elapsed across spring-forward night, got %v", next.Sub(now))
		}
	})

	t.Run("fall-back DST transition America/New_York", func(t *testing.T) {
		// 2026-11-01 02:00 falls back to 01:00 EST in America/New_York.
		// Evening before transition: 2026-10-31 23:00 EDT (UTC-4) = 2026-11-01 03:00 UTC.
		now := time.Date(2026, 10, 31, 23, 0, 0, 0, nyLoc).UTC()
		inQuiet, next := outbox.EvaluateQuietHours(now, "America/New_York", qhWrap)
		if !inQuiet {
			t.Fatal("expected 23:00 EDT to be in quiet hours 22..08")
		}
		// Next morning wall clock 08:00 EST (UTC-5) = 2026-11-01 13:00 UTC (10 hours later!).
		want := time.Date(2026, 11, 1, 8, 0, 0, 0, nyLoc).UTC()
		if !next.Equal(want) {
			t.Fatalf("fall-back nextAllowed = %v (%v NY), want %v (%v NY)", next, next.In(nyLoc), want, want.In(nyLoc))
		}
		if next.Sub(now) != 10*time.Hour {
			t.Fatalf("expected 10h elapsed across fall-back night, got %v", next.Sub(now))
		}
	})

	t.Run("Asia/Tokyo wrap-around early morning and daytime", func(t *testing.T) {
		// 03:30 JST -> in quiet, nextAllowed = 08:00 JST same day.
		early := time.Date(2026, 6, 15, 3, 30, 0, 0, tokyoLoc).UTC()
		inQuiet, next := outbox.EvaluateQuietHours(early, "Asia/Tokyo", qhWrap)
		if !inQuiet {
			t.Fatal("expected 03:30 JST to be in quiet hours")
		}
		want := time.Date(2026, 6, 15, 8, 0, 0, 0, tokyoLoc).UTC()
		if !next.Equal(want) {
			t.Fatalf("early morning JST nextAllowed = %v, want %v", next, want)
		}

		// Boundary: 08:00 JST is NOT in quiet (EndHour is exclusive).
		atEnd := time.Date(2026, 6, 15, 8, 0, 0, 0, tokyoLoc).UTC()
		if iq, _ := outbox.EvaluateQuietHours(atEnd, "Asia/Tokyo", qhWrap); iq {
			t.Fatal("expected 08:00 JST to be outside quiet hours 22..08")
		}

		// Boundary: 22:00 JST IS in quiet (StartHour is inclusive).
		atStart := time.Date(2026, 6, 15, 22, 0, 0, 0, tokyoLoc).UTC()
		iq, next2 := outbox.EvaluateQuietHours(atStart, "Asia/Tokyo", qhWrap)
		if !iq {
			t.Fatal("expected 22:00 JST to be inside quiet hours 22..08")
		}
		want2 := time.Date(2026, 6, 16, 8, 0, 0, 0, tokyoLoc).UTC()
		if !next2.Equal(want2) {
			t.Fatalf("22:00 JST nextAllowed = %v, want %v", next2, want2)
		}
	})

	t.Run("same-day window 01..05 and default timezone fallback", func(t *testing.T) {
		qhSame := outbox.QuietHours{StartHour: 1, EndHour: 5, Action: outbox.QuietHoursActionAbort, DefaultTimezone: "UTC"}
		inUTC := time.Date(2026, 6, 15, 2, 15, 0, 0, time.UTC)
		inQuiet, next := outbox.EvaluateQuietHours(inUTC, "", qhSame)
		if !inQuiet {
			t.Fatal("expected 02:15 UTC to be in quiet hours 01..05")
		}
		want := time.Date(2026, 6, 15, 5, 0, 0, 0, time.UTC)
		if !next.Equal(want) {
			t.Fatalf("same-day nextAllowed = %v, want %v", next, want)
		}

		outside := time.Date(2026, 6, 15, 0, 59, 0, 0, time.UTC)
		if iq, _ := outbox.EvaluateQuietHours(outside, "Invalid/Zone", qhSame); iq {
			t.Fatal("expected 00:59 UTC to be outside 01..05")
		}
	})
}

func TestInHoldoutDeterminismAndDistribution(t *testing.T) {
	uid := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"

	// 0% never holds out.
	if outbox.InHoldout("site-a", "exp-1", uid, 0) {
		t.Fatal("0% holdout returned true")
	}

	// Deterministic across calls and UUID casing.
	gotLower := outbox.InHoldout("site-a", "exp-1", uid, 50)
	gotUpper := outbox.InHoldout("site-a", "exp-1", strings.ToUpper(uid), 50)
	if gotLower != gotUpper {
		t.Fatal("InHoldout differed for uppercase vs lowercase UUID")
	}

	// Statistical uniformity across 10,000 deterministic UUIDs at 10% and 50%.
	const n = 10000
	var count10, count50, diffExp, diffScope int
	for i := 0; i < n; i++ {
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("user-%d", i))).String()
		h10 := outbox.InHoldout("site-a", "spring-promo", id, 10)
		h50 := outbox.InHoldout("site-a", "spring-promo", id, 50)
		if h10 {
			count10++
			if !h50 {
				t.Fatalf("monotonicity violated: user %s in 10%% holdout but not 50%%", id)
			}
		}
		if h50 {
			count50++
		}
		if outbox.InHoldout("site-a", "other-exp", id, 50) != h50 {
			diffExp++
		}
		if outbox.InHoldout("site-b", "spring-promo", id, 50) != h50 {
			diffScope++
		}
	}
	rate10 := float64(count10) / n
	rate50 := float64(count50) / n
	if math.Abs(rate10-0.10) > 0.015 {
		t.Fatalf("10%% holdout rate = %.4f (count=%d), outside tolerance", rate10, count10)
	}
	if math.Abs(rate50-0.50) > 0.02 {
		t.Fatalf("50%% holdout rate = %.4f (count=%d), outside tolerance", rate50, count50)
	}
	if diffExp < 4000 || diffScope < 4000 {
		t.Fatalf("expected independent holdout hashing across experiment/scope: diffExp=%d diffScope=%d", diffExp, diffScope)
	}
}

func TestValidateGuardrailPolicyAndChannels(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

	// Web Push must be explicitly rejected.
	if outbox.ValidDispatchChannel("web_push") || outbox.ValidDispatchChannel("push") {
		t.Fatal("web_push must not be a supported dispatch channel")
	}
	for _, ch := range []string{outbox.ChannelInbox, outbox.ChannelEmail, outbox.ChannelSMS, outbox.ChannelDiscordDM} {
		if !outbox.ValidDispatchChannel(ch) {
			t.Fatalf("expected %q to be a valid dispatch channel", ch)
		}
	}

	// Reject holdout > 50%.
	if _, _, err := outbox.ValidateGuardrailPolicy(&outbox.GuardrailPolicy{
		Holdout: &outbox.HoldoutConfig{ExperimentKey: "exp", Percent: 50.1},
	}, now); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("percent > 50: got %v, want ErrInvalid", err)
	}

	// Reject equal start/end quiet hours.
	if _, _, err := outbox.ValidateGuardrailPolicy(&outbox.GuardrailPolicy{
		QuietHours: &outbox.QuietHours{StartHour: 22, EndHour: 22},
	}, now); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("equal start/end quiet hours: got %v, want ErrInvalid", err)
	}

	// Reject invalid quiet hours timezone ("Local").
	if _, _, err := outbox.ValidateGuardrailPolicy(&outbox.GuardrailPolicy{
		QuietHours: &outbox.QuietHours{StartHour: 22, EndHour: 8, DefaultTimezone: "Local"},
	}, now); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("Local timezone: got %v, want ErrInvalid", err)
	}

	// Reject web_push in channel caps.
	if _, _, err := outbox.ValidateGuardrailPolicy(&outbox.GuardrailPolicy{
		ChannelCaps: map[string]outbox.FrequencyCap{
			"web_push": {MaxSends: 1, Window: time.Hour},
		},
	}, now); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("web_push channel cap: got %v, want ErrInvalid", err)
	}

	// Valid policy stamps default Since on AbortIfEvent and default Action/TZ on QuietHours.
	pol, raw, err := outbox.ValidateGuardrailPolicy(&outbox.GuardrailPolicy{
		QuietHours:   &outbox.QuietHours{StartHour: 22, EndHour: 8},
		AbortIfEvent: &outbox.AbortIfEvent{Events: []behavior.Kind{behavior.KindCheckoutPaid}},
		Holdout:      &outbox.HoldoutConfig{ExperimentKey: "q4_winback", Percent: 10},
	}, now)
	if err != nil {
		t.Fatalf("valid guardrail policy failed: %v", err)
	}
	if pol.QuietHours.Action != outbox.QuietHoursActionHold || pol.QuietHours.DefaultTimezone != "UTC" {
		t.Fatalf("unexpected normalized quiet hours: %+v", pol.QuietHours)
	}
	if !pol.AbortIfEvent.Since.Equal(now) {
		t.Fatalf("AbortIfEvent.Since = %v, want %v", pol.AbortIfEvent.Since, now)
	}
	if len(raw) == 0 || len(raw) > outbox.MaxGuardrailsJSONBytes {
		t.Fatalf("unexpected guardrails JSON size: %d", len(raw))
	}
}

type recordingSender struct {
	mu   sync.Mutex
	sent []message.Message
	err  error
}

func (s *recordingSender) Send(_ context.Context, m message.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.sent = append(s.sent, m)
	return nil
}

func (s *recordingSender) CheckHealth(context.Context) error { return nil }

func (s *recordingSender) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sent)
}

// Postgres integration test: rolling frequency caps + transactional bypass,
// send-time abort_if_event after overnight quiet-hours hold, and RecordProactiveSend.
func TestPostgresDispatchGuardrailsAndSendTimeReEnforcement(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, profilespg.Migrate(ctx, pool, schema))
	must(t, behaviorpg.Migrate(ctx, pool, schema))
	must(t, notifypg.Migrate(ctx, pool, schema))

	nyLoc, err := time.LoadLocation("America/New_York")
	must(t, err)
	// Start at 2026-03-07 23:00 EST (quiet hours in America/New_York, spring-forward night!).
	clk := &clock{now: time.Date(2026, 3, 7, 23, 0, 0, 0, nyLoc).UTC()}

	profStore, err := profilespg.New(pool, profilespg.Config{Schema: schema, Now: clk.Now})
	must(t, err)
	behStore, err := behaviorpg.New(pool, behaviorpg.Config{Schema: schema, Now: clk.Now})
	must(t, err)

	emailSender := &recordingSender{}
	o, err := outbox.New(outbox.Config{
		Pool:          pool,
		Schema:        schema,
		Scope:         "site-a",
		JourneySchema: schema,
		Email:         emailSender,
		Profiles:      profStore,
		Now:           clk.Now,
	})
	must(t, err)

	userA := uuid.NewString()
	_, err = profStore.SetConsent(ctx, "site-a", userA, profiles.Consent{
		EmailMarketing:    true,
		ProactiveOutreach: true,
		Topics:            map[string]bool{"winback": true},
	})
	must(t, err)
	_, err = profStore.SetTimezone(ctx, "site-a", userA, "America/New_York")
	must(t, err)

	// 1. Dispatch outreach during quiet hours with hold + abort_if_event.
	// Should schedule for 2026-03-08 08:00 EDT (12:00 UTC), NOT send immediately.
	res1, err := o.Dispatch(ctx, "site-a", outbox.DispatchRequest{
		ID:             "winback-1",
		UserID:         userA,
		Channel:        outbox.ChannelEmail,
		Category:       "outreach.winback",
		Classification: outbox.ClassificationOutreach,
		Destination:    "alice@example.com",
		Title:          "Come back!",
		Body:           "We miss you.",
		Guardrails: &outbox.GuardrailPolicy{
			Topic:      "winback",
			QuietHours: &outbox.QuietHours{StartHour: 22, EndHour: 8, Action: outbox.QuietHoursActionHold},
			AbortIfEvent: &outbox.AbortIfEvent{
				Events: []behavior.Kind{behavior.KindCheckoutPaid},
				Since:  clk.Now(),
			},
			ChannelCaps: map[string]outbox.FrequencyCap{
				outbox.ChannelEmail: {MaxSends: 1, Window: 24 * time.Hour},
			},
		},
	})
	must(t, err)
	if res1.Decision != outbox.DecisionScheduled || res1.ScheduledFor == nil {
		t.Fatalf("expected scheduled decision during quiet hours, got %+v", res1)
	}
	wantMorning := time.Date(2026, 3, 8, 8, 0, 0, 0, nyLoc).UTC()
	if !res1.ScheduledFor.Equal(wantMorning) {
		t.Fatalf("scheduled_for = %v, want %v", res1.ScheduledFor, wantMorning)
	}

	// 2. Second outreach email hits the per-channel frequency cap (counting queued row!).
	resCap, err := o.Dispatch(ctx, "site-a", outbox.DispatchRequest{
		ID:             "winback-2",
		UserID:         userA,
		Channel:        outbox.ChannelEmail,
		Category:       "outreach.winback",
		Classification: outbox.ClassificationOutreach,
		Destination:    "alice@example.com",
		Title:          "Second try",
		Body:           "Should hit cap.",
		Guardrails: &outbox.GuardrailPolicy{
			Topic: "winback",
			ChannelCaps: map[string]outbox.FrequencyCap{
				outbox.ChannelEmail: {MaxSends: 1, Window: 24 * time.Hour},
			},
		},
	})
	must(t, err)
	if resCap.Decision != outbox.DecisionSuppressed || resCap.Reason != "frequency_cap:email" {
		t.Fatalf("expected frequency_cap:email suppression, got %+v", resCap)
	}

	// 3. Transactional email bypasses frequency cap, quiet hours, and holdout!
	resTx, err := o.Dispatch(ctx, "site-a", outbox.DispatchRequest{
		ID:             "receipt-1",
		UserID:         userA,
		Channel:        outbox.ChannelEmail,
		Category:       "billing.receipt",
		Classification: outbox.ClassificationTransactional,
		Destination:    "alice@example.com",
		Title:          "Receipt",
		Body:           "Thanks for your purchase.",
		Guardrails: &outbox.GuardrailPolicy{
			QuietHours: &outbox.QuietHours{StartHour: 22, EndHour: 8, Action: outbox.QuietHoursActionAbort},
			ChannelCaps: map[string]outbox.FrequencyCap{
				outbox.ChannelEmail: {MaxSends: 1, Window: 24 * time.Hour},
			},
			Holdout: &outbox.HoldoutConfig{ExperimentKey: "never_tx", Percent: 50},
		},
	})
	must(t, err)
	if resTx.Decision != outbox.DecisionQueued {
		t.Fatalf("transactional message must bypass guardrails, got %+v", resTx)
	}
	n, err := o.Process(ctx)
	must(t, err)
	if n != 1 || emailSender.count() != 1 {
		t.Fatalf("expected only transactional receipt sent now: processed=%d sent=%d", n, emailSender.count())
	}

	// 4. Overnight, the user converts (checkout_paid). Advance clock to morning 08:05 EDT.
	clk.Add(2 * time.Hour) // 01:00 EST
	_, err = behStore.Record(ctx, behavior.EventInput{
		Scope:      "site-a",
		Event:      behavior.KindCheckoutPaid,
		UserID:     userA,
		OccurredAt: clk.Now(),
	})
	must(t, err)

	clk.Add(wantMorning.Add(5 * time.Minute).Sub(clk.Now()))
	n, err = o.Process(ctx)
	must(t, err)
	if n != 1 {
		t.Fatalf("expected 1 due scheduled row claimed in morning, got %d", n)
	}
	if emailSender.count() != 1 {
		t.Fatalf("abort_if_event failed to stop send-time delivery: sent=%d, want 1", emailSender.count())
	}
	var status, errCol string
	must(t, pool.QueryRow(ctx, `SELECT status, coalesce(error,'') FROM `+schema+`.outbox WHERE scope='site-a' AND id=$1`, res1.DeliveryID).Scan(&status, &errCol))
	if status != outbox.StatusAborted || errCol != "aborted: abort_if_event" {
		t.Fatalf("scheduled row status=%q error=%q, want aborted / aborted: abort_if_event", status, errCol)
	}

	// 5. Daytime outreach delivery succeeds and increments profiles.proactive_count_30d.
	resDay, err := o.Dispatch(ctx, "site-a", outbox.DispatchRequest{
		ID:             "outreach-day-1",
		UserID:         userA,
		Channel:        outbox.ChannelEmail,
		Category:       "outreach.checkin",
		Classification: outbox.ClassificationOutreach,
		Destination:    "alice@example.com",
		Title:          "New items",
		Body:           "Check these out.",
		Guardrails: &outbox.GuardrailPolicy{
			Topic:      "winback",
			QuietHours: &outbox.QuietHours{StartHour: 22, EndHour: 8, Action: outbox.QuietHoursActionHold},
		},
	})
	must(t, err)
	if resDay.Decision != outbox.DecisionQueued {
		t.Fatalf("expected daytime outreach queued, got %+v", resDay)
	}
	n, err = o.Process(ctx)
	must(t, err)
	if n != 1 || emailSender.count() != 2 {
		t.Fatalf("expected daytime outreach sent: n=%d sent=%d", n, emailSender.count())
	}
	prof, err := profStore.Get(ctx, "site-a", userA)
	must(t, err)
	if prof.ProactiveCount30d != 1 || prof.LastProactiveAt == nil {
		t.Fatalf("expected proactive_count_30d=1 after outreach send, got count=%d last=%v", prof.ProactiveCount30d, prof.LastProactiveAt)
	}

	// 6. Inbox dispatch delivers directly without external transport.
	resInbox, err := o.Dispatch(ctx, "site-a", outbox.DispatchRequest{
		ID:             "inbox-1",
		UserID:         userA,
		Channel:        outbox.ChannelInbox,
		Category:       "outreach.tip",
		Classification: outbox.ClassificationOutreach,
		Title:          "Pro tip",
		Body:           "Try playlists.",
	})
	must(t, err)
	if resInbox.Decision != outbox.DecisionSentInbox {
		t.Fatalf("expected sent_inbox decision, got %+v", resInbox)
	}
}

// Postgres integration test: Global Holdout incremental lift in Outbox.Summary().
func TestPostgresHoldoutIncrementalLiftSummary(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, profilespg.Migrate(ctx, pool, schema))
	must(t, behaviorpg.Migrate(ctx, pool, schema))

	clk := &clock{now: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)}
	profStore, err := profilespg.New(pool, profilespg.Config{Schema: schema, Now: clk.Now})
	must(t, err)
	behStore, err := behaviorpg.New(pool, behaviorpg.Config{Schema: schema, Now: clk.Now})
	must(t, err)

	emailSender := &recordingSender{}
	o, err := outbox.New(outbox.Config{
		Pool:          pool,
		Schema:        schema,
		Scope:         "site-lift",
		JourneySchema: schema,
		Email:         emailSender,
		Profiles:      profStore,
		Now:           clk.Now,
	})
	must(t, err)

	// Pick 4 deterministic treatment users and 4 deterministic holdout users under 50% holdout.
	const expKey = "q4_holdout_exp"
	var treatmentUsers, holdoutUsers []string
	for i := 0; len(treatmentUsers) < 4 || len(holdoutUsers) < 4; i++ {
		uid := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("lift-user-%d", i))).String()
		if outbox.InHoldout("site-lift", expKey, uid, 50) {
			if len(holdoutUsers) < 4 {
				holdoutUsers = append(holdoutUsers, uid)
			}
		} else {
			if len(treatmentUsers) < 4 {
				treatmentUsers = append(treatmentUsers, uid)
			}
		}
	}

	allUsers := append(append([]string{}, treatmentUsers...), holdoutUsers...)
	for i, uid := range allUsers {
		_, err := profStore.SetConsent(ctx, "site-lift", uid, profiles.Consent{
			EmailMarketing:    true,
			ProactiveOutreach: true,
		})
		must(t, err)
		res, err := o.Dispatch(ctx, "site-lift", outbox.DispatchRequest{
			ID:             fmt.Sprintf("camp-%d", i),
			UserID:         uid,
			Channel:        outbox.ChannelEmail,
			Category:       "outreach.winback",
			Classification: outbox.ClassificationOutreach,
			Destination:    fmt.Sprintf("u%d@example.com", i),
			Title:          "Winback",
			Body:           "Special offer.",
			Guardrails: &outbox.GuardrailPolicy{
				Holdout: &outbox.HoldoutConfig{
					ExperimentKey: expKey,
					Percent:       50,
				},
			},
		})
		must(t, err)
		if i < 4 && res.Decision != outbox.DecisionQueued {
			t.Fatalf("treatment user %d got decision %q, want queued", i, res.Decision)
		}
		if i >= 4 && res.Decision != outbox.DecisionSuppressedHoldout {
			t.Fatalf("holdout user %d got decision %q, want suppressed_holdout", i, res.Decision)
		}
	}

	// Deliver all 4 treatment emails.
	n, err := o.Process(ctx)
	must(t, err)
	if n != 4 {
		t.Fatalf("expected 4 treatment emails delivered, got %d", n)
	}

	// Conversions 1 hour later:
	// Treatment: 3 of 4 convert ($50 USD each = $150 total -> $37.50/user, 75% conv rate).
	// Holdout:   1 of 4 converts ($40 USD = $40 total -> $10.00/user, 25% conv rate).
	// Expected lift: +0.50 conversion rate, +$27.50 USD incremental revenue per user.
	clk.Add(time.Hour)
	for _, uid := range treatmentUsers[:3] {
		_, err := behStore.Record(ctx, behavior.EventInput{
			Scope:         "site-lift",
			Event:         behavior.KindCheckoutPaid,
			UserID:        uid,
			Value:         behavior.Float64(50),
			ValueCurrency: "USD",
			OccurredAt:    clk.Now(),
		})
		must(t, err)
	}
	_, err = behStore.Record(ctx, behavior.EventInput{
		Scope:         "site-lift",
		Event:         behavior.KindCheckoutPaid,
		UserID:        holdoutUsers[0],
		Value:         behavior.Float64(40),
		ValueCurrency: "USD",
		OccurredAt:    clk.Now(),
	})
	must(t, err)

	summary, err := o.Summary(ctx, outbox.SummaryOptions{
		ExperimentKey: expKey,
		EventsSchema:  schema,
	})
	must(t, err)
	tot := summary.Totals
	if tot.Sent != 4 || tot.Converted != 3 || math.Abs(tot.ConversionRate-0.75) > 1e-9 {
		t.Fatalf("unexpected treatment totals: %+v", tot)
	}
	if tot.HoldoutUsers != 4 || tot.HoldoutConverted != 1 || math.Abs(tot.HoldoutConversionRate-0.25) > 1e-9 {
		t.Fatalf("unexpected holdout totals: %+v", tot)
	}
	if math.Abs(tot.IncrementalConversionLift-0.50) > 1e-9 {
		t.Fatalf("IncrementalConversionLift = %v, want 0.50", tot.IncrementalConversionLift)
	}
	if math.Abs(tot.HoldoutRevenue["USD"]-40) > 1e-9 {
		t.Fatalf("HoldoutRevenue[USD] = %v, want 40", tot.HoldoutRevenue["USD"])
	}
	if math.Abs(tot.IncrementalRevenuePerUser["USD"]-27.50) > 1e-9 {
		t.Fatalf("IncrementalRevenuePerUser[USD] = %v, want 27.50", tot.IncrementalRevenuePerUser["USD"])
	}
}

func TestPostgresExternalAbortEventsAndDefaultAttribution(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, profilespg.Migrate(ctx, pool, schema))

	clk := &clock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	profStore, err := profilespg.New(pool, profilespg.Config{Schema: schema, Now: clk.Now})
	must(t, err)

	userAbort := "11111111-1111-4111-8111-111111111111"
	userSend := "22222222-2222-4222-8222-222222222222"
	for _, u := range []string{userAbort, userSend} {
		_, err = profStore.SetConsent(ctx, "site-ch", u, profiles.Consent{
			EmailMarketing:    true,
			ProactiveOutreach: true,
		})
		must(t, err)
	}

	abortCalls := 0
	attrCalls := 0
	emailSender := &recordingSender{}
	o, err := outbox.New(outbox.Config{
		Pool:     pool,
		Schema:   schema,
		Scope:    "site-ch",
		Email:    emailSender,
		Profiles: profStore,
		Now:      clk.Now,
		AbortEvents: outbox.AbortEventCheckerFunc(func(_ context.Context, scope, uid string, rule outbox.AbortIfEvent) (bool, error) {
			abortCalls++
			return scope == "site-ch" && uid == userAbort && len(rule.Events) > 0 && rule.Events[0] == behavior.KindCheckoutPaid, nil
		}),
		Attribution: outbox.AttributionQueryFunc(func(_ context.Context, req outbox.AttributionRequest) ([]outbox.ConversionEvent, error) {
			attrCalls++
			val := 29.0
			return []outbox.ConversionEvent{{
				UserID:        userSend,
				OccurredAt:    clk.Now().Add(time.Hour),
				Value:         &val,
				ValueCurrency: "USD",
			}}, nil
		}),
	})
	must(t, err)

	// 1. userAbort is aborted via external AbortEvents without touching PG behavior_events.
	res1, err := o.Dispatch(ctx, "site-ch", outbox.DispatchRequest{
		ID:             "msg-abort",
		UserID:         userAbort,
		Channel:        outbox.ChannelEmail,
		Category:       "recovery.cart",
		Classification: outbox.ClassificationOutreach,
		Destination:    "abort@example.com",
		Title:          "Come back",
		Guardrails: &outbox.GuardrailPolicy{
			AbortIfEvent: &outbox.AbortIfEvent{
				Events: []behavior.Kind{behavior.KindCheckoutPaid},
				Since:  clk.Now().Add(-time.Hour),
			},
		},
	})
	must(t, err)
	if res1.Decision != outbox.DecisionAborted || abortCalls != 1 {
		t.Fatalf("expected aborted via external AbortEvents, got res=%+v calls=%d", res1, abortCalls)
	}

	// 2. userSend is sent and attributed via Config.Attribution (default when SummaryOptions.Attribution == nil).
	res2, err := o.Dispatch(ctx, "site-ch", outbox.DispatchRequest{
		ID:             "msg-send",
		UserID:         userSend,
		Channel:        outbox.ChannelEmail,
		Category:       "recovery.cart",
		Classification: outbox.ClassificationOutreach,
		Destination:    "send@example.com",
		Title:          "Come back",
	})
	must(t, err)
	if res2.Decision != outbox.DecisionQueued {
		t.Fatalf("expected queued, got %+v", res2)
	}
	n, err := o.Process(ctx)
	must(t, err)
	if n != 1 {
		t.Fatalf("Process = %d, want 1", n)
	}

	summary, err := o.Summary(ctx, outbox.SummaryOptions{})
	must(t, err)
	if !summary.AttributionEnabled || attrCalls != 1 || summary.Totals.Converted != 1 || math.Abs(summary.Totals.AttributedRevenue["USD"]-29.0) > 1e-9 {
		t.Fatalf("unexpected external Attribution summary: %+v calls=%d", summary, attrCalls)
	}
}

type countingProfileReader struct {
	inner outbox.ProfileReader
	gets  atomic.Int64
}

func (c *countingProfileReader) Get(ctx context.Context, scope, userID string) (profiles.Profile, error) {
	c.gets.Add(1)
	return c.inner.Get(ctx, scope, userID)
}

func TestDeliverCallsProfilesGetOncePerMessage(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, profilespg.Migrate(ctx, pool, schema))

	// Daytime in America/New_York (10:00 EST = 15:00 UTC) outside quiet hours 22:00-08:00.
	clk := &clock{now: time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)}
	profStore, err := profilespg.New(pool, profilespg.Config{Schema: schema, Now: clk.Now})
	must(t, err)

	uid := "33333333-3333-4333-8333-333333333333"
	tz := "America/New_York"
	_, err = profStore.Upsert(ctx, "site-once", uid, profiles.UpsertInput{
		Consent: &profiles.Consent{
			EmailMarketing:    true,
			ProactiveOutreach: true,
			Topics:            map[string]bool{"recommendations": true},
		},
		Timezone: &tz,
	})
	must(t, err)

	spy := &countingProfileReader{inner: profStore}
	emailSender := &recordingSender{}
	o, err := outbox.New(outbox.Config{
		Pool:     pool,
		Schema:   schema,
		Scope:    "site-once",
		Email:    emailSender,
		Profiles: spy,
		Now:      clk.Now,
	})
	must(t, err)

	res, err := o.Dispatch(ctx, "site-once", outbox.DispatchRequest{
		ID:             "msg-single-get",
		UserID:         uid,
		Channel:        outbox.ChannelEmail,
		Category:       "outreach.digest",
		Classification: outbox.ClassificationOutreach,
		Destination:    "once@example.com",
		Title:          "Weekly picks",
		Guardrails: &outbox.GuardrailPolicy{
			Topic: "recommendations",
			QuietHours: &outbox.QuietHours{
				StartHour: 22,
				EndHour:   8,
				Action:    outbox.QuietHoursActionHold,
			},
		},
	})
	must(t, err)
	if res.Decision != outbox.DecisionQueued {
		t.Fatalf("expected queued, got %+v", res)
	}

	// Reset counter after Dispatch so we measure deliver() strictly.
	spy.gets.Store(0)
	n, err := o.Process(ctx)
	must(t, err)
	if n != 1 {
		t.Fatalf("Process = %d, want 1", n)
	}
	if got := spy.gets.Load(); got != 1 {
		t.Fatalf("deliver() called Profiles.Get %d times, want exactly 1", got)
	}
}
