package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/recovery"
)

const (
	alice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob   = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
	carol = "b3c4d5e6-1234-4a5b-8c9d-0e1f2a3b4c5d"
	dana  = "c4d5e6f7-2345-4b6c-9d0e-1f2a3b4c5d6e"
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
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL recovery tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_recovery_" + strings.ToLower(rand.Text())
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

type stubSender struct {
	mu   sync.Mutex
	sent []message.Message
}

func (s *stubSender) Send(_ context.Context, m message.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, m)
	return nil
}

func (s *stubSender) CheckHealth(context.Context) error { return nil }

func (s *stubSender) messages() []message.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := make([]message.Message, len(s.sent))
	copy(cp, s.sent)
	return cp
}

type captureDispatcher struct {
	mu   sync.Mutex
	jobs []recovery.Job
	fn   func(ctx context.Context, job recovery.Job) error
}

func (d *captureDispatcher) Dispatch(ctx context.Context, job recovery.Job) error {
	d.mu.Lock()
	d.jobs = append(d.jobs, job)
	fn := d.fn
	d.mu.Unlock()
	if fn != nil {
		return fn(ctx, job)
	}
	return nil
}

func (d *captureDispatcher) list() []recovery.Job {
	d.mu.Lock()
	defer d.mu.Unlock()
	cp := make([]recovery.Job, len(d.jobs))
	copy(cp, d.jobs)
	return cp
}

func TestAbandonedCheckoutScheduleDedupeProcessAndAttribution(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	check(t, outbox.Migrate(ctx, pool, schema))

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	emailSender := &stubSender{}
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Email: emailSender, Now: clock})
	check(t, err)

	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, ids []string) (map[string]message.Recipient, error) {
		res := map[string]message.Recipient{}
		for _, id := range ids {
			if id == alice {
				res[id] = message.Recipient{UserID: alice, Email: "alice@example.com", Name: "Alice"}
			}
			if id == bob {
				res[id] = message.Recipient{UserID: bob, Email: "bob@example.com", Name: "Bob"}
			}
		}
		return res, nil
	})
	disp := &recovery.MultiDispatcher{
		EmailOutbox: out,
		Contacts:    contacts,
		UnsubscribeURL: func(scope, userID string) string {
			return fmt.Sprintf("https://shop.example/unsubscribe/%s/%s", scope, userID)
		},
		Now: clock,
	}

	s := newStore(t, pool, schema, Config{
		Policy: recovery.Policy{
			AbandonedCheckoutDelay:      time.Hour,
			AbandonedCheckoutStep2Delay: 24 * time.Hour,
		},
		Dispatcher: disp,
		Outbox:     out,
		Now:        clock,
	})

	// Opt alice and bob into email recovery.
	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true, Source: "signup"})
	check(t, err)
	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: bob, Channel: recovery.ConsentEmail, OptedIn: true, Source: "signup"})
	check(t, err)

	// Test-mode guard: Livemode == false NEVER schedules anything.
	_, scheduled, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:     "site-a",
		UserID:    alice,
		RuleKind:  recovery.RuleAbandonedCheckout,
		DedupeKey: "test-mode-job",
		Livemode:  false,
	})
	check(t, err)
	if scheduled {
		t.Fatal("livemode=false must never schedule a job")
	}
	check(t, s.HandleBillingEvent(ctx, recovery.BillingEvent{
		Scope:             "site-a",
		Kind:              recovery.EventCheckoutCreated,
		UserID:            alice,
		CheckoutSessionID: "cs_test_mode",
		Livemode:          false,
		OccurredAt:        now,
	}))
	jobs, err := s.ListUserJobs(ctx, "site-a", alice, 20)
	check(t, err)
	if len(jobs) != 0 {
		t.Fatalf("livemode=false created jobs: %+v", jobs)
	}

	// Live checkout_created schedules step 1 (1h) + step 2 (24h).
	ev := recovery.BillingEvent{
		Scope:             "site-a",
		Kind:              recovery.EventCheckoutCreated,
		UserID:            alice,
		CheckoutSessionID: "cs_alice_1",
		ProductKeys:       []string{"pro_monthly"},
		Livemode:          true,
		OccurredAt:        now,
		Payload:           map[string]any{"resume_url": "https://shop.example/checkout/cs_alice_1"},
	}
	check(t, s.HandleBillingEvent(ctx, ev))
	// Idempotent duplicate delivery must NOT create extra jobs.
	check(t, s.HandleBillingEvent(ctx, ev))

	jobs, err = s.ListUserJobs(ctx, "site-a", alice, 20)
	check(t, err)
	if len(jobs) != 2 {
		t.Fatalf("expected 2 scheduled jobs (step 1 + step 2), got %d: %+v", len(jobs), jobs)
	}

	// Also queue a non-recovery transactional email in outbox to verify
	// RecordPurchase cancels ONLY "recovery:" queued outbox messages.
	outA, err := out.ForScope("site-a")
	check(t, err)
	check(t, outA.Email().Send(ctx, message.Message{
		ID:       "receipt:tx1",
		To:       message.Recipient{UserID: alice, Email: "alice@example.com"},
		Category: "billing.receipt",
		Title:    "Receipt",
	}))

	// Advance +1h: step 1 becomes due and is dispatched via outbox (queued, not yet sent by SMTP worker).
	now = now.Add(time.Hour)
	n, err := s.ProcessDue(ctx, now, 10)
	check(t, err)
	if n != 1 {
		t.Fatalf("claimed %d due jobs, want 1", n)
	}

	// Verify outbox contains both transactional message and deterministic "recovery:<jobID>" message with RFC 8058 unsubscribe.
	recs, err := outA.List(ctx, outbox.ListOptions{UserID: alice})
	check(t, err)
	if len(recs) != 2 {
		t.Fatalf("expected 2 outbox records (receipt + recovery), got %+v", recs)
	}

	// Find step 1 (sent) and step 2 (still scheduled).
	jobs, err = s.ListUserJobs(ctx, "site-a", alice, 20)
	check(t, err)
	var step1, step2 recovery.Job
	for _, j := range jobs {
		if j.Status == recovery.StatusSent {
			step1 = j
		} else if j.Status == recovery.StatusScheduled {
			step2 = j
		}
	}
	if step1.ID == "" || step2.ID == "" {
		t.Fatalf("expected 1 sent and 1 scheduled job, got %+v", jobs)
	}

	// Verify outbox row has deterministic recovery:<step1.ID> message ID.
	var foundRecoveryMsg bool
	for _, r := range recs {
		if r.MessageID == recovery.MessageIDPrefix+step1.ID {
			foundRecoveryMsg = true
		}
	}
	if !foundRecoveryMsg {
		t.Fatalf("missing outbox message_id %q in %+v", recovery.MessageIDPrefix+step1.ID, recs)
	}

	// Alice completes purchase via direct link 2h later:
	// 1. Step 2 (scheduled) transitions to suppressed_purchased.
	// 2. Queued "recovery:" outbox message is cancelled atomically, while "receipt:tx1" stays!
	// 3. Step 1 (sent) is attributed as direct_link with amount/currency.
	now = now.Add(2 * time.Hour)
	pr, err := s.RecordPurchase(ctx, recovery.PurchaseInput{
		Scope:             "site-a",
		UserID:            alice,
		CheckoutSessionID: "cs_alice_paid",
		Amount:            4900,
		Currency:          "usd",
		DirectJobID:       step1.ID,
		PurchasedAt:       now,
	})
	check(t, err)
	if pr.SuppressedJobs != 1 {
		t.Fatalf("SuppressedJobs = %d, want 1", pr.SuppressedJobs)
	}
	if pr.AttributedJobID != step1.ID || pr.AttributionKind != recovery.AttributionDirectLink {
		t.Fatalf("attribution = (%q, %q), want (%q, direct_link)", pr.AttributedJobID, pr.AttributionKind, step1.ID)
	}

	// Queued "recovery:" outbox row must be cancelled, while "receipt:tx1" remains.
	recs, err = outA.List(ctx, outbox.ListOptions{UserID: alice})
	check(t, err)
	if len(recs) != 1 || recs[0].MessageID != "receipt:tx1" {
		t.Fatalf("after RecordPurchase, outbox records = %+v, want only receipt:tx1", recs)
	}

	// Verify persisted attribution fields on step 1 and suppression on step 2.
	got1, ok, err := s.GetJob(ctx, "site-a", step1.ID)
	check(t, err)
	if !ok || got1.RecoveredAt == nil || got1.RecoveredAmount == nil || *got1.RecoveredAmount != 4900 || got1.RecoveredCurrency != "USD" || got1.AttributionKind != recovery.AttributionDirectLink || got1.RecoveredCheckoutSessionID != "cs_alice_paid" {
		t.Fatalf("unexpected attributed step1: %+v", got1)
	}
	got2, ok, err := s.GetJob(ctx, "site-a", step2.ID)
	check(t, err)
	if !ok || got2.Status != recovery.StatusSuppressedPurchased {
		t.Fatalf("step2 status = %q, want suppressed_purchased", got2.Status)
	}

	// Bob: test 7-day window attribution (without DirectJobID) and expiry after 7 days.
	bobJob, ok, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:             "site-a",
		UserID:            bob,
		RuleKind:          recovery.RuleAbandonedCheckout,
		DedupeKey:         "cs_bob_1",
		DueAt:             now,
		CheckoutSessionID: "cs_bob_1",
		Livemode:          true,
	})
	check(t, err)
	if !ok {
		t.Fatal("expected bob job scheduled")
	}
	n, err = s.ProcessDue(ctx, now, 10)
	check(t, err)
	if n != 1 {
		t.Fatalf("claimed %d, want 1", n)
	}
	// Process outbox so emailSender receives it and verify RFC 8058 Unsubscribe header field!
	_, err = out.Process(ctx)
	check(t, err)
	var bobMail *message.Message
	for _, m := range emailSender.messages() {
		if m.ID == recovery.MessageIDPrefix+bobJob.ID {
			cp := m
			bobMail = &cp
		}
	}
	if bobMail == nil || !strings.HasPrefix(bobMail.Unsubscribe, "https://shop.example/unsubscribe/site-a/") {
		t.Fatalf("expected recovery email with RFC 8058 unsubscribe, got %+v", bobMail)
	}

	// Purchase within 7 days attributes as window_7d.
	prBob, err := s.RecordPurchase(ctx, recovery.PurchaseInput{
		Scope:             "site-a",
		UserID:            bob,
		CheckoutSessionID: "cs_bob_paid",
		Amount:            9900,
		Currency:          "EUR",
		PurchasedAt:       now.Add(6 * 24 * time.Hour),
	})
	check(t, err)
	if prBob.AttributedJobID != bobJob.ID || prBob.AttributionKind != recovery.AttributionWindow7d {
		t.Fatalf("bob attribution = (%q, %q), want (%q, window_7d)", prBob.AttributedJobID, prBob.AttributionKind, bobJob.ID)
	}

	// Another sent job older than 7 days must NOT be attributed.
	now = now.Add(15 * 24 * time.Hour)
	bobOld, ok, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:         "site-a",
		UserID:        bob,
		RuleKind:      recovery.RuleFailedFirstPayment,
		DedupeKey:     "pay_bob_old",
		DueAt:         now,
		DeclineCause:  "customer",
		DeclineReason: "insufficient_funds",
		Livemode:      true,
	})
	check(t, err)
	if !ok {
		t.Fatal("expected bobOld scheduled")
	}
	_, err = s.ProcessDue(ctx, now, 10)
	check(t, err)
	prLate, err := s.RecordPurchase(ctx, recovery.PurchaseInput{
		Scope:       "site-a",
		UserID:      bob,
		Amount:      1000,
		Currency:    "USD",
		PurchasedAt: now.Add(8 * 24 * time.Hour),
	})
	check(t, err)
	if prLate.AttributedJobID != "" {
		t.Fatalf("purchase past 7d window must not be attributed, got %+v (job %s)", prLate, bobOld.ID)
	}
}

func TestFailedFirstPaymentAllowlistAndVelocityGuard(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	disp := &captureDispatcher{}
	s := newStore(t, pool, schema, Config{
		Dispatcher: disp,
		Now:        func() time.Time { return now },
	})

	_, err := s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)
	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: bob, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)
	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: carol, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)

	// 1. Fraud and merchant declines NEVER schedule jobs.
	for _, tc := range [][2]string{{"fraud", "stolen_card"}, {"merchant", "invalid_account"}} {
		_, scheduled, err := s.Schedule(ctx, recovery.ScheduleInput{
			Scope:         "site-a",
			UserID:        alice,
			RuleKind:      recovery.RuleFailedFirstPayment,
			DedupeKey:     "nonrec_" + tc[0],
			DeclineCause:  tc[0],
			DeclineReason: tc[1],
			Livemode:      true,
		})
		check(t, err)
		if scheduled {
			t.Fatalf("%s/%s must never schedule recovery", tc[0], tc[1])
		}
	}
	aliceJobs, err := s.ListUserJobs(ctx, "site-a", alice, 10)
	check(t, err)
	if len(aliceJobs) != 0 {
		t.Fatalf("fraud/merchant declines created jobs: %+v", aliceJobs)
	}

	// 2. SuspectedAbuse == true suppresses immediately as suppressed_abuse.
	abuseJob, scheduled, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:          "site-a",
		UserID:         carol,
		RuleKind:       recovery.RuleFailedFirstPayment,
		DedupeKey:      "abuse_1",
		DeclineCause:   "customer",
		DeclineReason:  "insufficient_funds",
		SuspectedAbuse: true,
		Livemode:       true,
	})
	check(t, err)
	if scheduled || abuseJob.Status != recovery.StatusSuppressedAbuse {
		t.Fatalf("expected suppressed_abuse, got scheduled=%v job=%+v", scheduled, abuseJob)
	}

	// 3. Card-tester velocity guard: >= 3 failed payment attempts in 15m suppresses
	// BOTH the 3rd attempt AND previously scheduled failed_first_payment jobs!
	j1, ok1, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:         "site-a",
		UserID:        bob,
		RuleKind:      recovery.RuleFailedFirstPayment,
		DedupeKey:     "bob_fail_1",
		DeclineCause:  "customer",
		DeclineReason: "insufficient_funds",
		Livemode:      true,
	})
	check(t, err)
	if !ok1 || j1.Status != recovery.StatusScheduled {
		t.Fatalf("attempt 1 should schedule, got ok=%v job=%+v", ok1, j1)
	}
	// Duplicate replay of attempt 1 must NOT inflate velocity count.
	_, dup, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:         "site-a",
		UserID:        bob,
		RuleKind:      recovery.RuleFailedFirstPayment,
		DedupeKey:     "bob_fail_1",
		DeclineCause:  "customer",
		DeclineReason: "insufficient_funds",
		Livemode:      true,
	})
	check(t, err)
	if dup {
		t.Fatal("duplicate dedupe_key should not reschedule")
	}

	now = now.Add(3 * time.Minute)
	j2, ok2, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:         "site-a",
		UserID:        bob,
		RuleKind:      recovery.RuleFailedFirstPayment,
		DedupeKey:     "bob_fail_2",
		DeclineCause:  "issuer",
		DeclineReason: "do_not_honor",
		Livemode:      true,
	})
	check(t, err)
	if !ok2 || j2.Status != recovery.StatusScheduled {
		t.Fatalf("attempt 2 should schedule (count=2 < 3), got ok=%v job=%+v", ok2, j2)
	}

	// Attempt 3 within 15m trips >= 3 velocity guard!
	now = now.Add(3 * time.Minute)
	j3, ok3, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:         "site-a",
		UserID:        bob,
		RuleKind:      recovery.RuleFailedFirstPayment,
		DedupeKey:     "bob_fail_3",
		DeclineCause:  "processing",
		DeclineReason: "processing_error",
		Livemode:      true,
	})
	check(t, err)
	if ok3 || j3.Status != recovery.StatusSuppressedAbuse {
		t.Fatalf("attempt 3 within 15m must be suppressed_abuse, got ok=%v job=%+v", ok3, j3)
	}

	// Earlier still-scheduled failed_first_payment jobs (j1, j2) must also have been suppressed to suppressed_abuse!
	for _, id := range []string{j1.ID, j2.ID, j3.ID} {
		got, found, err := s.GetJob(ctx, "site-a", id)
		check(t, err)
		if !found || got.Status != recovery.StatusSuppressedAbuse {
			t.Fatalf("job %s status = %q, want suppressed_abuse", id, got.Status)
		}
	}

	// Advance past due_at: ProcessDue must claim 0 jobs and dispatch 0 messages.
	n, err := s.ProcessDue(ctx, now.Add(2*time.Hour), 10)
	check(t, err)
	if n != 0 || len(disp.list()) != 0 {
		t.Fatalf("card tester jobs should never dispatch: claimed=%d dispatched=%d", n, len(disp.list()))
	}

	// 4. Verify >= 5 failed payment attempts in 24h (spaced > 15m apart) also triggers suppressed_abuse.
	now = now.Add(48 * time.Hour)
	for i := 1; i <= 5; i++ {
		now = now.Add(30 * time.Minute)
		job, ok, err := s.Schedule(ctx, recovery.ScheduleInput{
			Scope:         "site-a",
			UserID:        dana,
			RuleKind:      recovery.RuleFailedFirstPayment,
			DedupeKey:     fmt.Sprintf("dana_24h_%d", i),
			DeclineCause:  "customer",
			DeclineReason: "expired_card",
			Livemode:      true,
		})
		check(t, err)
		if i < 5 && !ok {
			t.Fatalf("dana attempt %d should schedule, got job=%+v", i, job)
		}
		if i == 5 && (ok || job.Status != recovery.StatusSuppressedAbuse) {
			t.Fatalf("dana attempt 5 in 24h must be suppressed_abuse, got ok=%v job=%+v", ok, job)
		}
	}
}

func TestEntitlementCheckerOutsideLocksAndSuppression(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)

	// Dedicated pool with MaxConns = 1: if ProcessDue held ANY transaction or
	// connection open across EntitlementChecker or Dispatcher, probing pg_locks
	// on the same pool would deadlock/timeout immediately!
	cfg := pool.Config()
	cfg.MaxConns = 1
	single, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(single.Close)

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	var entitlementCalls atomic.Int32
	var dispatchCalls atomic.Int32

	assertNoLocks := func(ctx context.Context, where string) {
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		var locks int
		err := single.QueryRow(probeCtx, `SELECT count(*) FROM pg_locks l
JOIN pg_class c ON c.oid = l.relation
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1
  AND c.relname IN ('recovery_jobs', 'marketing_consents', 'recovery_payment_failures')
  AND l.mode LIKE '%Row%'`, schema).Scan(&locks)
		if err != nil {
			t.Errorf("%s ran while the pool's sole connection was held by a tx: %v", where, err)
			return
		}
		if locks != 0 {
			t.Errorf("%s observed %d row locks held on recovery tables", where, locks)
		}
	}

	checker := recovery.EntitlementCheckerFunc(func(ctx context.Context, scope, userID string, productKeys []string) (bool, error) {
		entitlementCalls.Add(1)
		assertNoLocks(ctx, "EntitlementChecker.HasActiveAccess")
		// Alice already has active access; Bob does not.
		return userID == alice, nil
	})
	disp := recovery.DispatcherFunc(func(ctx context.Context, job recovery.Job) error {
		dispatchCalls.Add(1)
		assertNoLocks(ctx, "Dispatcher.Dispatch")
		if job.UserID == alice {
			t.Errorf("entitled user alice must never be dispatched")
		}
		return nil
	})

	s := newStore(t, single, schema, Config{
		Entitlements: checker,
		Dispatcher:   disp,
		Now:          func() time.Time { return now },
	})

	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)
	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: bob, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)

	jAlice, ok, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:       "site-a",
		UserID:      alice,
		RuleKind:    recovery.RuleAbandonedCheckout,
		DedupeKey:   "ent_alice",
		DueAt:       now,
		ProductKeys: []string{"pro_plan"},
		Livemode:    true,
	})
	check(t, err)
	if !ok {
		t.Fatal("expected alice scheduled")
	}
	jBob, ok, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:       "site-a",
		UserID:      bob,
		RuleKind:    recovery.RuleAbandonedCheckout,
		DedupeKey:   "ent_bob",
		DueAt:       now,
		ProductKeys: []string{"pro_plan"},
		Livemode:    true,
	})
	check(t, err)
	if !ok {
		t.Fatal("expected bob scheduled")
	}

	n, err := s.ProcessDue(ctx, now, 10)
	check(t, err)
	if n != 2 {
		t.Fatalf("claimed %d, want 2", n)
	}
	if entitlementCalls.Load() != 2 {
		t.Fatalf("entitlementCalls = %d, want 2", entitlementCalls.Load())
	}
	if dispatchCalls.Load() != 1 {
		t.Fatalf("dispatchCalls = %d, want 1 (bob only)", dispatchCalls.Load())
	}

	gotAlice, _, err := s.GetJob(ctx, "site-a", jAlice.ID)
	check(t, err)
	if gotAlice.Status != recovery.StatusSuppressedEntitled {
		t.Fatalf("alice status = %q, want suppressed_entitled", gotAlice.Status)
	}
	gotBob, _, err := s.GetJob(ctx, "site-a", jBob.ID)
	check(t, err)
	if gotBob.Status != recovery.StatusSent {
		t.Fatalf("bob status = %q, want sent", gotBob.Status)
	}
}

func TestCooldownAndGlobalFrequencyCap(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	disp := &captureDispatcher{}
	s := newStore(t, pool, schema, Config{
		Policy: recovery.Policy{
			BrowseAbandonmentEnabled: true,
			GlobalCapCount:           2,
			GlobalCapWindow:          30 * 24 * time.Hour,
		},
		Dispatcher: disp,
		Now:        func() time.Time { return now },
	})

	_, err := s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)

	// 1. Send first abandoned_checkout -> sent (global count = 1).
	j1, _, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout,
		DedupeKey: "ac_1", DueAt: now, CheckoutSessionID: "cs_1", Livemode: true,
	})
	check(t, err)
	_, err = s.ProcessDue(ctx, now, 10)
	check(t, err)

	// 2. Two days later (within 7d rule cooldown), another abandoned_checkout -> suppressed_cap (rule_cooldown).
	now = now.Add(2 * 24 * time.Hour)
	j2, _, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout,
		DedupeKey: "ac_2", DueAt: now, CheckoutSessionID: "cs_2", Livemode: true,
	})
	check(t, err)
	_, err = s.ProcessDue(ctx, now, 10)
	check(t, err)
	got2, _, err := s.GetJob(ctx, "site-a", j2.ID)
	check(t, err)
	if got2.Status != recovery.StatusSuppressedCap || got2.SuppressedReason != "rule_cooldown" {
		t.Fatalf("j2 = (%q, %q), want (suppressed_cap, rule_cooldown)", got2.Status, got2.SuppressedReason)
	}

	// 3. Different rule (failed_first_payment) is NOT blocked by abandoned_checkout cooldown -> sent (global count = 2).
	j3, _, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleFailedFirstPayment,
		DedupeKey: "fp_1", DueAt: now, DeclineCause: "customer", DeclineReason: "insufficient_funds", Livemode: true,
	})
	check(t, err)
	_, err = s.ProcessDue(ctx, now, 10)
	check(t, err)
	got3, _, err := s.GetJob(ctx, "site-a", j3.ID)
	check(t, err)
	if got3.Status != recovery.StatusSent {
		t.Fatalf("j3 status = %q, want sent", got3.Status)
	}

	// 4. Ten days later (past 7d rule cooldown, but within 30d global cap of 2!),
	// browse_abandonment -> suppressed_cap (global_cap).
	now = now.Add(10 * 24 * time.Hour)
	j4, _, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleBrowseAbandonment,
		DedupeKey: "ba_1", DueAt: now, Livemode: true,
	})
	check(t, err)
	_, err = s.ProcessDue(ctx, now, 10)
	check(t, err)
	got4, _, err := s.GetJob(ctx, "site-a", j4.ID)
	check(t, err)
	if got4.Status != recovery.StatusSuppressedCap || got4.SuppressedReason != "global_cap" {
		t.Fatalf("j4 = (%q, %q), want (suppressed_cap, global_cap)", got4.Status, got4.SuppressedReason)
	}

	got1, _, err := s.GetJob(ctx, "site-a", j1.ID)
	check(t, err)
	if got1.Status != recovery.StatusSent {
		t.Fatalf("j1 status = %q, want sent", got1.Status)
	}
	if len(disp.list()) != 2 {
		t.Fatalf("dispatched %d jobs, want 2", len(disp.list()))
	}
}

func TestPerChannelConsentSMSDisclosureAndDiscordFallback(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	check(t, outbox.Migrate(ctx, pool, schema))

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	// Separate email outbox vs dedicated marketing SMS outbox (isolated from AuthKit 2FA!).
	emailSender := &stubSender{}
	smsSender := &stubSender{}
	emailOut, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Email: emailSender, Now: clock})
	check(t, err)
	marketingSMSOut, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, SMS: smsSender, Now: clock})
	check(t, err)

	var discordAttempts atomic.Int32
	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, ids []string) (map[string]message.Recipient, error) {
		out := map[string]message.Recipient{}
		for _, id := range ids {
			out[id] = message.Recipient{UserID: id, Email: id[:8] + "@example.com", Phone: "+15555550101"}
		}
		return out, nil
	})
	disp := &recovery.MultiDispatcher{
		EmailOutbox:        emailOut,
		MarketingSMSOutbox: marketingSMSOut,
		Contacts:           contacts,
		UnsubscribeURL: func(scope, userID string) string {
			return fmt.Sprintf("https://shop.example/unsubscribe/%s/%s", scope, userID)
		},
		Discord: recovery.DiscordSenderFunc(func(_ context.Context, msg recovery.DiscordMessage) error {
			discordAttempts.Add(1)
			return fmt.Errorf("discord api 50007: %w", recovery.ErrDiscordDMsClosed)
		}),
		Now: clock,
	}

	// Default policy: SMSEnabled == false, BrowseAbandonmentEnabled == false.
	sDefault := newStore(t, pool, schema, Config{
		Dispatcher: disp,
		Now:        clock,
	})

	// 1. SMS opt-in without DisclosureVersion is rejected.
	if _, err := sDefault.SetConsent(ctx, recovery.ConsentInput{
		Scope: "site-a", UserID: alice, Channel: recovery.ConsentSMS, OptedIn: true,
	}); !errors.Is(err, recovery.ErrSMSDisclosureRequired) {
		t.Fatalf("sms opt-in without disclosure error = %v, want ErrSMSDisclosureRequired", err)
	}

	// 2. Email consent does NOT authorize discord or sms!
	_, err = sDefault.SetConsent(ctx, recovery.ConsentInput{
		Scope: "site-a", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true, Source: "checkout",
	})
	check(t, err)
	hasEmail, err := sDefault.HasConsent(ctx, "site-a", alice, recovery.ConsentEmail)
	check(t, err)
	hasDiscord, err := sDefault.HasConsent(ctx, "site-a", alice, recovery.ConsentDiscord)
	check(t, err)
	hasSMS, err := sDefault.HasConsent(ctx, "site-a", alice, recovery.ConsentSMS)
	check(t, err)
	if !hasEmail || hasDiscord || hasSMS {
		t.Fatalf("consents = (email=%v, discord=%v, sms=%v), want (true, false, false)", hasEmail, hasDiscord, hasSMS)
	}

	// Discord job for alice without discord consent -> suppressed_consent (discord sender NOT even called).
	jNoDiscord, _, err := sDefault.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout,
		Channel: recovery.ChannelDiscord, DedupeKey: "no_discord_consent", DueAt: now, Livemode: true,
	})
	check(t, err)
	// SMS job with SMSEnabled=false -> suppressed_consent even after opting in with disclosure!
	_, err = sDefault.SetConsent(ctx, recovery.ConsentInput{
		Scope: "site-a", UserID: alice, Channel: recovery.ConsentSMS, OptedIn: true,
		Source: "checkout", DisclosureVersion: "tcpa-2026-v1",
	})
	check(t, err)
	jSMSDisabled, _, err := sDefault.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout,
		Channel: recovery.ChannelSMS, DedupeKey: "sms_disabled_default", DueAt: now, Livemode: true,
	})
	check(t, err)

	// Browse abandonment is OFF by default.
	_, browseScheduled, err := sDefault.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleBrowseAbandonment,
		DedupeKey: "browse_off", DueAt: now, Livemode: true,
	})
	check(t, err)
	if browseScheduled {
		t.Fatal("browse_abandonment must be off by default")
	}

	_, err = sDefault.ProcessDue(ctx, now, 10)
	check(t, err)
	gotNoDiscord, _, err := sDefault.GetJob(ctx, "site-a", jNoDiscord.ID)
	check(t, err)
	if gotNoDiscord.Status != recovery.StatusSuppressedConsent {
		t.Fatalf("discord without consent status = %q, want suppressed_consent", gotNoDiscord.Status)
	}
	gotSMSDisabled, _, err := sDefault.GetJob(ctx, "site-a", jSMSDisabled.ID)
	check(t, err)
	if gotSMSDisabled.Status != recovery.StatusSuppressedConsent || gotSMSDisabled.SuppressedReason != "sms_disabled" {
		t.Fatalf("sms when disabled = (%q, %q), want (suppressed_consent, sms_disabled)", gotSMSDisabled.Status, gotSMSDisabled.SuppressedReason)
	}
	if discordAttempts.Load() != 0 {
		t.Fatalf("discord sender should not be called without discord consent, got %d calls", discordAttempts.Load())
	}

	// 3. Discord 50007 (ErrDiscordDMsClosed) clean fallback to Email ONCE (no retry loop!).
	_, err = sDefault.SetConsent(ctx, recovery.ConsentInput{
		Scope: "site-a", UserID: alice, Channel: recovery.ConsentDiscord, OptedIn: true, Source: "discord_link",
	})
	check(t, err)
	jDiscordFB, _, err := sDefault.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout,
		Channel: recovery.ChannelDiscord, DedupeKey: "discord_50007_fb", DueAt: now, Livemode: true,
	})
	check(t, err)
	_, err = sDefault.ProcessDue(ctx, now, 10)
	check(t, err)
	// Running ProcessDue again must NOT re-claim or retry-loop!
	again, err := sDefault.ProcessDue(ctx, now.Add(time.Hour), 10)
	check(t, err)
	if again != 0 {
		t.Fatalf("discord fallback job must not be retried, claimed %d", again)
	}
	if discordAttempts.Load() != 1 {
		t.Fatalf("discord attempts = %d, want 1 (no retry loop)", discordAttempts.Load())
	}
	gotFB, _, err := sDefault.GetJob(ctx, "site-a", jDiscordFB.ID)
	check(t, err)
	if gotFB.Status != recovery.StatusSent || gotFB.Channel != recovery.ChannelEmail || gotFB.Payload["fallback_from"] != "discord" {
		t.Fatalf("discord 50007 fallback job = %+v, want sent via email with fallback_from=discord", gotFB)
	}
	_, err = emailOut.Process(ctx)
	check(t, err)
	if len(emailSender.messages()) != 1 {
		t.Fatalf("expected 1 fallback email sent, got %d", len(emailSender.messages()))
	}

	// 4. Discord 50007 for Bob who consented ONLY to Discord (NOT Email):
	// MUST NOT email Bob without email consent; cleanly settles to suppressed_consent!
	_, err = sDefault.SetConsent(ctx, recovery.ConsentInput{
		Scope: "site-a", UserID: bob, Channel: recovery.ConsentDiscord, OptedIn: true,
	})
	check(t, err)
	jBobDiscord, _, err := sDefault.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: bob, RuleKind: recovery.RuleAbandonedCheckout,
		Channel: recovery.ChannelDiscord, DedupeKey: "bob_discord_no_email", DueAt: now, Livemode: true,
	})
	check(t, err)
	_, err = sDefault.ProcessDue(ctx, now, 10)
	check(t, err)
	gotBobDiscord, _, err := sDefault.GetJob(ctx, "site-a", jBobDiscord.ID)
	check(t, err)
	if gotBobDiscord.Status != recovery.StatusSuppressedConsent {
		t.Fatalf("bob discord fallback without email consent status = %q, want suppressed_consent", gotBobDiscord.Status)
	}

	// 5. SMS explicitly enabled + valid TCPA DisclosureVersion sends via dedicated MarketingSMSOutbox.
	sSMS := newStore(t, pool, schema, Config{
		Policy: recovery.Policy{
			SMSEnabled:     true,
			GlobalCapCount: 5,
		},
		Dispatcher: disp,
		Now:        clock,
	})
	_, err = sSMS.SetConsent(ctx, recovery.ConsentInput{
		Scope: "site-a", UserID: carol, Channel: recovery.ConsentSMS, OptedIn: true,
		Source: "checkout", DisclosureVersion: "tcpa-2026-v1",
	})
	check(t, err)
	jSMS, _, err := sSMS.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: carol, RuleKind: recovery.RuleAbandonedCheckout,
		Channel: recovery.ChannelSMS, DedupeKey: "carol_sms_ok", DueAt: now, Livemode: true,
	})
	check(t, err)
	_, err = sSMS.ProcessDue(ctx, now, 10)
	check(t, err)
	gotSMS, _, err := sSMS.GetJob(ctx, "site-a", jSMS.ID)
	check(t, err)
	if gotSMS.Status != recovery.StatusSent {
		t.Fatalf("carol sms status = %q, want sent (reason=%q)", gotSMS.Status, gotSMS.SuppressedReason)
	}
	_, err = marketingSMSOut.Process(ctx)
	check(t, err)
	if got := smsSender.messages(); len(got) != 1 || got[0].ID != recovery.MessageIDPrefix+jSMS.ID {
		t.Fatalf("dedicated marketing SMS sender messages = %+v, want 1 message with recovery ID", got)
	}
}

func TestMultiScopeIsolationStatsAndAtomicEraseUserTx(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	disp := &captureDispatcher{
		fn: func(_ context.Context, job recovery.Job) error {
			if job.DedupeKey == "fail_dispatch" {
				return errors.New("provider timeout")
			}
			return nil
		},
	}
	ent := recovery.EntitlementCheckerFunc(func(_ context.Context, scope, userID string, _ []string) (bool, error) {
		return userID == dana, nil
	})
	s := newStore(t, pool, schema, Config{
		Policy: recovery.Policy{
			GlobalCapCount: 2,
		},
		Entitlements: ent,
		Dispatcher:   disp,
		Now:          func() time.Time { return now },
	})

	// Consents in site-a do NOT authorize site-b!
	_, err := s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)
	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: bob, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)
	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-a", UserID: dana, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)
	_, err = s.SetConsent(ctx, recovery.ConsentInput{Scope: "site-b", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true})
	check(t, err)

	// site-a jobs covering all statuses:
	// 1. alice: sent + recovered USD 2500
	jAliceSent, _, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout, DedupeKey: "sa_alice_sent", DueAt: now, Livemode: true,
	})
	check(t, err)
	// 2. bob: sent + recovered EUR 5000
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: bob, RuleKind: recovery.RuleAbandonedCheckout, DedupeKey: "sa_bob_sent", DueAt: now, Livemode: true,
	})
	check(t, err)
	// 3. carol: suppressed_consent (no consent)
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: carol, RuleKind: recovery.RuleAbandonedCheckout, DedupeKey: "sa_carol_consent", DueAt: now, Livemode: true,
	})
	check(t, err)
	// 4. dana: suppressed_entitled
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: dana, RuleKind: recovery.RuleAbandonedCheckout, DedupeKey: "sa_dana_ent", DueAt: now, Livemode: true,
	})
	check(t, err)
	// 5. alice future scheduled (remains scheduled)
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout, DedupeKey: "sa_alice_future", DueAt: now.Add(48 * time.Hour), Livemode: true,
	})
	check(t, err)
	// 6. bob failed dispatch (different rule so not cooldown-blocked)
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: bob, RuleKind: recovery.RuleFailedFirstPayment, DedupeKey: "fail_dispatch", DueAt: now,
		DeclineCause: "customer", DeclineReason: "insufficient_funds", Livemode: true,
	})
	check(t, err)
	// 7. carol suspected abuse
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: carol, RuleKind: recovery.RuleFailedFirstPayment, DedupeKey: "sa_carol_abuse", DueAt: now,
		DeclineCause: "customer", DeclineReason: "insufficient_funds", SuspectedAbuse: true, Livemode: true,
	})
	check(t, err)
	// 8. site-b alice job (must stay isolated from site-a stats and erasure!)
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-b", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout, DedupeKey: "sb_alice", DueAt: now, Livemode: true,
	})
	check(t, err)

	_, err = s.ProcessDue(ctx, now, 20)
	check(t, err)

	// Schedule another abandoned_checkout for alice now -> suppressed_cap (rule_cooldown).
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout, DedupeKey: "sa_alice_cap", DueAt: now, Livemode: true,
	})
	check(t, err)
	_, err = s.ProcessDue(ctx, now, 20)
	check(t, err)

	// Purchase for alice in site-a: suppresses sa_alice_future (suppressed_purchased) and attributes sa_alice_sent!
	_, err = s.RecordPurchase(ctx, recovery.PurchaseInput{
		Scope: "site-a", UserID: alice, Amount: 2500, Currency: "USD", DirectJobID: jAliceSent.ID, PurchasedAt: now.Add(time.Hour),
	})
	check(t, err)
	// Purchase for bob in site-a: attributes sa_bob_sent (EUR 5000).
	_, err = s.RecordPurchase(ctx, recovery.PurchaseInput{
		Scope: "site-a", UserID: bob, Amount: 5000, Currency: "EUR", PurchasedAt: now.Add(time.Hour),
	})
	check(t, err)
	// Schedule one more future job for bob so Scheduled == 1 in stats.
	_, _, err = s.Schedule(ctx, recovery.ScheduleInput{
		Scope: "site-a", UserID: bob, RuleKind: recovery.RuleAbandonedCheckout, DedupeKey: "sa_bob_sched", DueAt: now.Add(48 * time.Hour), Livemode: true,
	})
	check(t, err)

	statsA, err := s.Stats(ctx, recovery.StatsParams{
		Scope: "site-a",
		From:  now.Add(-time.Hour),
		To:    now.Add(24 * time.Hour),
	})
	check(t, err)
	if len(statsA.Rows) != 2 {
		t.Fatalf("site-a stats rows = %+v, want 2 (abandoned_checkout/email + failed_first_payment/email)", statsA.Rows)
	}
	ac := statsA.Rows[0]
	if ac.RuleKind != recovery.RuleAbandonedCheckout || ac.Channel != recovery.ChannelEmail {
		t.Fatalf("row 0 = %+v", ac)
	}
	if ac.Scheduled != 1 || ac.Sent != 2 || ac.SuppressedPurchased != 1 || ac.SuppressedEntitled != 1 || ac.SuppressedConsent != 1 || ac.SuppressedCap != 1 || ac.RecoveredCount != 2 || math.Abs(ac.RecoveryRate-1.0) > 1e-9 {
		t.Fatalf("unexpected abandoned_checkout stats: %+v", ac)
	}
	if ac.RecoveredRevenueByCurrency["USD"] != 2500 || ac.RecoveredRevenueByCurrency["EUR"] != 5000 {
		t.Fatalf("unexpected revenue map: %+v", ac.RecoveredRevenueByCurrency)
	}
	fp := statsA.Rows[1]
	if fp.RuleKind != recovery.RuleFailedFirstPayment || fp.Failed != 1 || fp.SuppressedAbuse != 1 {
		t.Fatalf("unexpected failed_first_payment stats: %+v", fp)
	}

	// site-b stats must see only site-b's 1 sent job!
	statsB, err := s.Stats(ctx, recovery.StatsParams{Scope: "site-b"})
	check(t, err)
	if len(statsB.Rows) != 1 || statsB.Rows[0].Sent != 1 {
		t.Fatalf("site-b stats = %+v, want 1 sent", statsB.Rows)
	}

	// Atomic EraseUserTx: rollback leaves site-a alice rows untouched.
	if err := s.EraseUserTx(ctx, nil, "site-a", alice); !errors.Is(err, recovery.ErrInvalid) {
		t.Fatalf("nil tx error = %v, want ErrInvalid", err)
	}
	tx, err := pool.Begin(ctx)
	check(t, err)
	check(t, s.EraseUserTx(ctx, tx, "site-a", strings.ToUpper(alice)))
	check(t, tx.Rollback(ctx))
	jobsA, err := s.ListUserJobs(ctx, "site-a", alice, 20)
	check(t, err)
	if len(jobsA) == 0 {
		t.Fatal("rolled-back EraseUserTx deleted alice jobs")
	}

	// Commit EraseUserTx for alice in site-a: deletes alice's jobs & consents in site-a ONLY.
	check(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(ctx, tx, "site-a", strings.ToUpper(alice))
	}))
	jobsA, err = s.ListUserJobs(ctx, "site-a", alice, 20)
	check(t, err)
	if len(jobsA) != 0 {
		t.Fatalf("alice jobs in site-a survived erasure: %+v", jobsA)
	}
	hasA, err := s.HasConsent(ctx, "site-a", alice, recovery.ConsentEmail)
	check(t, err)
	if hasA {
		t.Fatal("alice consent in site-a survived erasure")
	}
	// Bob in site-a and Alice in site-b must remain untouched!
	bobJobs, err := s.ListUserJobs(ctx, "site-a", bob, 20)
	check(t, err)
	if len(bobJobs) == 0 {
		t.Fatal("bob jobs in site-a were erased by alice erasure")
	}
	aliceBJobs, err := s.ListUserJobs(ctx, "site-b", alice, 20)
	check(t, err)
	hasB, err := s.HasConsent(ctx, "site-b", alice, recovery.ConsentEmail)
	check(t, err)
	if len(aliceBJobs) != 1 || !hasB {
		t.Fatalf("alice in site-b was touched: jobs=%d consent=%v", len(aliceBJobs), hasB)
	}
}

type stubPublisher struct {
	mu   sync.Mutex
	pubs []hnotify.Publication
}

func (p *stubPublisher) Publish(_ context.Context, batch []hnotify.Publication, _ ...pgx.Tx) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.pubs = append(p.pubs, batch...)
	return nil
}

func (p *stubPublisher) Withdraw(context.Context, []hnotify.Withdrawal, ...pgx.Tx) error { return nil }

func (p *stubPublisher) list() []hnotify.Publication {
	p.mu.Lock()
	defer p.mu.Unlock()
	cp := make([]hnotify.Publication, len(p.pubs))
	copy(cp, p.pubs)
	return cp
}

func TestInboxChannelDispatchAndRunWorker(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	pub := &stubPublisher{}
	disp := &recovery.MultiDispatcher{
		InboxPublisher: func(scope string) (hnotify.Publisher, error) {
			if scope != "site-a" {
				return nil, fmt.Errorf("unexpected scope %q", scope)
			}
			return pub, nil
		},
		Now: func() time.Time { return now },
	}
	s := newStore(t, pool, schema, Config{
		Dispatcher: disp,
		Now:        func() time.Time { return now },
	})

	job, ok, err := s.Schedule(ctx, recovery.ScheduleInput{
		Scope:             "site-a",
		UserID:            alice,
		RuleKind:          recovery.RuleAbandonedCheckout,
		Channel:           recovery.ChannelInbox,
		DedupeKey:         "inbox_job_1",
		DueAt:             now.Add(-time.Minute),
		CheckoutSessionID: "cs_inbox_1",
		Livemode:          true,
		Payload:           map[string]any{"resume_url": "https://shop.example/checkout/cs_inbox_1"},
	})
	check(t, err)
	if !ok {
		t.Fatal("expected inbox job scheduled")
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- s.Run(runCtx, 20*time.Millisecond)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(pub.list()) == 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}

	pubs := pub.list()
	if len(pubs) != 1 || pubs[0].ID != recovery.MessageIDPrefix+job.ID || pubs[0].RecipientID != alice || pubs[0].Kind != "recovery.abandoned_checkout" {
		t.Fatalf("unexpected inbox publications: %+v", pubs)
	}
	got, _, err := s.GetJob(ctx, "site-a", job.ID)
	check(t, err)
	if got.Status != recovery.StatusSent {
		t.Fatalf("inbox job status = %q, want sent", got.Status)
	}
}
