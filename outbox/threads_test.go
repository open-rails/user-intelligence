package outbox_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/outbox"
)

const (
	testReplySecret    = "whsec_MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
	testReplyOldSecret = "test-reply-to-old-secret-0123456789"
)

func TestCategoryValidationAndHyphenatedDelivery(t *testing.T) {
	for _, valid := range []string{
		"openrails.receipt",
		"security-notice-2026-01",
		"billing-migration-2026",
		"billing.notice-2026.v1",
		"a",
		"a-b_c.d-e_f",
	} {
		if !outbox.ValidCategory(valid) {
			t.Errorf("ValidCategory(%q) = false, want true", valid)
		}
	}
	for _, invalid := range []string{
		"",
		"-leading",
		"0numeric",
		"UpperCase",
		"two..dots",
		"dot.-hyphen",
		"has space",
		"a." + strings.Repeat("b", 127),
	} {
		if outbox.ValidCategory(invalid) {
			t.Errorf("ValidCategory(%q) = true, want false", invalid)
		}
	}

	ctx := t.Context()
	pool, schema := database(t)
	srv, mailSender := mail(t, smtptest.Options{})

	var smsSent []outbox.SMSMessage
	smsTransport := smsTransportFunc(func(_ context.Context, m outbox.SMSMessage) error {
		smsSent = append(smsSent, m)
		return nil
	})
	var dmSent []outbox.DiscordDMMessage
	dmTransport := discordTransportFunc(func(_ context.Context, m outbox.DiscordDMMessage) error {
		dmSent = append(dmSent, m)
		return nil
	})

	o, _ := newOutbox(t, outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Email:           mailSender,
		SMSSender:       smsTransport,
		DiscordDMSender: dmTransport,
	})

	// 1. Direct email send + real SMTP delivery with hyphenated category.
	m := message.Message{
		ID:       "inc-email-1",
		To:       message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category: "security-notice-2026-01",
		Title:    "Action required: security notice",
		Body:     "We rotated credentials after a brief incident.",
	}
	must(t, o.Email().Send(ctx, m))

	// 2. Dispatch with hyphenated campaign slug on email, SMS, and Discord DM.
	resSMS, err := o.Dispatch(ctx, "site", outbox.DispatchRequest{
		ID:             "inc-sms-1",
		UserID:         ana,
		Channel:        outbox.ChannelSMS,
		Category:       "billing-migration-2026",
		Classification: outbox.ClassificationTransactional,
		Destination:    "+14155550100",
		Title:          "Billing update",
		Body:           "Please update your payment method.",
	})
	must(t, err)
	if resSMS.Decision != outbox.DecisionQueued || resSMS.ThreadID == "" {
		t.Fatalf("SMS dispatch = %+v", resSMS)
	}
	resDM, err := o.Dispatch(ctx, "site", outbox.DispatchRequest{
		ID:             "inc-dm-1",
		UserID:         ana,
		Channel:        outbox.ChannelDiscordDM,
		Category:       "billing-migration-2026",
		Classification: outbox.ClassificationTransactional,
		Destination:    "123456789012345678",
		Title:          "Billing update",
		Body:           "Please switch your payment method.",
	})
	must(t, err)
	if resDM.Decision != outbox.DecisionQueued {
		t.Fatalf("Discord DM dispatch = %+v", resDM)
	}

	claimed, err := o.Process(ctx)
	must(t, err)
	if claimed != 3 {
		t.Fatalf("claimed = %d, want 3", claimed)
	}
	gotMail := srv.Wait(t, 1, 5*time.Second)[0]
	if gotMail.Subject != "Action required: security notice" {
		t.Fatalf("SMTP subject = %q", gotMail.Subject)
	}
	if len(smsSent) != 1 || smsSent[0].Category != "billing-migration-2026" {
		t.Fatalf("SMS sent = %+v", smsSent)
	}
	if len(dmSent) != 1 || dmSent[0].Category != "billing-migration-2026" {
		t.Fatalf("Discord DM sent = %+v", dmSent)
	}

	recs := list(t, o)
	if len(recs) != 3 {
		t.Fatalf("records = %+v", recs)
	}
	cats := map[string]bool{}
	for _, r := range recs {
		if r.Status != outbox.StatusSent {
			t.Fatalf("record %s status = %q, err=%q", r.ID, r.Status, r.Error)
		}
		cats[r.Category] = true
	}
	if !cats["security-notice-2026-01"] || !cats["billing-migration-2026"] {
		t.Fatalf("categories stored = %v", cats)
	}
}

type smsTransportFunc func(context.Context, outbox.SMSMessage) error

func (f smsTransportFunc) Send(ctx context.Context, m outbox.SMSMessage) error { return f(ctx, m) }
func (f smsTransportFunc) CheckHealth(context.Context) error                   { return nil }

type discordTransportFunc func(context.Context, outbox.DiscordDMMessage) error

func (f discordTransportFunc) Send(ctx context.Context, m outbox.DiscordDMMessage) error {
	return f(ctx, m)
}
func (f discordTransportFunc) CheckHealth(context.Context) error { return nil }

// schemaAt0005 is a disposable schema that ran the outbox migrations released
// before 0006.
func schemaAt0005(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL migration upgrade test")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, dsn)
	must(t, err)
	schema := "crm_upg_" + strings.ToLower(rand.Text())
	quotedSchema := pgx.Identifier{schema}.Sanitize()
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = pool.Exec(cctx, `DROP SCHEMA IF EXISTS `+quotedSchema+` CASCADE`)
		pool.Close()
	})
	_, err = pool.Exec(ctx, `CREATE SCHEMA `+quotedSchema)
	must(t, err)
	for _, f := range []string{
		"0001_outbox.up.sql",
		"0002_outbox_tracking.up.sql",
		"0003_outbox_suppressions_and_discord.up.sql",
		"0004_outbox_scope_channel_due_idx.up.sql",
		"0005_outbox_held_status.up.sql",
	} {
		raw, err := os.ReadFile(filepath.Join("migrations", f))
		must(t, err)
		_, err = pool.Exec(ctx, strings.ReplaceAll(string(raw), "{{schema}}", quotedSchema))
		must(t, err)
	}
	return pool, schema
}

// A host that turned sending off, or is mid-rollout, erases without having run
// 0006.
func TestEraseOnSchemaBefore0006(t *testing.T) {
	ctx := t.Context()
	pool, schema := schemaAt0005(t)
	table := pgx.Identifier{schema, "outbox"}.Sanitize()
	other := uuid.NewString()
	for _, r := range []struct{ user, address string }{{ana, "ana@example.com"}, {other, "other@example.com"}, {"", "guest@example.com"}} {
		_, err := pool.Exec(ctx, `INSERT INTO `+table+` (scope,user_id,channel,category,sensitive,address,content,status,attempts,sent_at,created_at,updated_at)
VALUES ('site',nullif($1,''),'email','openrails.receipt',false,$2,'{"title":"Receipt"}','sent',1,now(),now(),now())`, r.user, r.address)
		must(t, err)
	}
	o, err := outbox.New(outbox.Config{Pool: pool, Schema: schema})
	must(t, err)
	site, err := o.ForScope("site")
	must(t, err)
	must(t, site.EraseUser(ctx, ana))
	must(t, site.EraseAddress(ctx, "Guest <guest@example.com>"))
	target := uuid.NewString()
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return site.MergeUserTx(ctx, tx, "site", other, target) }))
	var left string
	must(t, pool.QueryRow(ctx, `SELECT string_agg(user_id, ',') FROM `+table).Scan(&left))
	if left != target {
		t.Fatalf("rows left for %q, want only %q", left, target)
	}
}

func TestMigration0006UpgradeFrom0005(t *testing.T) {
	ctx := t.Context()
	pool, schema := schemaAt0005(t)
	quotedSchema := pgx.Identifier{schema}.Sanitize()

	// Insert a legacy row before 0006, and verify hyphenated category fails before 0006.
	now := time.Now().UTC().Truncate(time.Microsecond)
	_, err := pool.Exec(ctx,
		`INSERT INTO `+quotedSchema+`.outbox (scope,user_id,channel,category,sensitive,address,content,status,attempts,sent_at,created_at,updated_at)
VALUES ('site',$1,'email','openrails.receipt',false,'ana@example.com','{"title":"Legacy"}'::jsonb,'sent',1,$2,$2,$2)`,
		ana, now,
	)
	must(t, err)
	if _, err = pool.Exec(ctx,
		`INSERT INTO `+quotedSchema+`.outbox (scope,user_id,channel,category,sensitive,address,content,status,attempts,sent_at,created_at,updated_at)
VALUES ('site',$1,'email','security-notice-2026-01',false,'ana@example.com','{"title":"Too early"}'::jsonb,'sent',1,$2,$2,$2)`,
		ana, now,
	); err == nil {
		t.Fatal("expected pre-0006 schema to reject hyphenated category")
	}

	// Apply 0006 onto the upgraded schema.
	raw0006, err := os.ReadFile(filepath.Join("migrations", "0006_outbox_threads_and_category_dedupe.up.sql"))
	must(t, err)
	_, err = pool.Exec(ctx, strings.ReplaceAll(string(raw0006), "{{schema}}", quotedSchema))
	must(t, err)

	// Legacy row now has author_kind='system', and hyphenated categories now succeed.
	var authorKind string
	must(t, pool.QueryRow(ctx, `SELECT author_kind FROM `+quotedSchema+`.outbox WHERE category='openrails.receipt'`).Scan(&authorKind))
	if authorKind != outbox.AuthorKindSystem {
		t.Fatalf("legacy row author_kind = %q, want system", authorKind)
	}
	_, err = pool.Exec(ctx,
		`INSERT INTO `+quotedSchema+`.outbox (scope,user_id,channel,category,sensitive,address,content,status,attempts,sent_at,created_at,updated_at)
VALUES ('site',$1,'email','security-notice-2026-01',false,'ana@example.com','{"title":"After 0006"}'::jsonb,'sent',1,$2,$2,$2)`,
		ana, now,
	)
	must(t, err)
}

func TestRetainForeverInboundExpiryAndEraseUserTx(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	spy := &spySender{}

	// 1. RetainForever: true keeps old sent outbound AND old inbound records untouched.
	o, clk := newOutbox(t, outbox.Config{
		Pool:          pool,
		Schema:        schema,
		Email:         spy,
		Retain:        5 * time.Second,
		RetainForever: true,
	})
	must(t, o.Email().Send(ctx, receipt("forever_1")))
	_, err := o.Process(ctx)
	must(t, err)
	inbForever, err := o.RecordInboundMessage(ctx, "site", outbox.InboundMessageRequest{
		UserID:      ana,
		FromAddress: "ana@example.com",
		ToAddress:   "support@shop.example",
		Subject:     "Re: Receipt",
		BodyText:    "Thanks!",
	})
	must(t, err)

	// Advance clock by 2 years and run o.Run briefly; NEITHER outbound NOR inbound is pruned.
	clk.Add(2 * 365 * 24 * time.Hour)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- o.Run(runCtx) }()
	time.Sleep(150 * time.Millisecond)
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
	if recs := list(t, o); len(recs) != 1 || recs[0].MessageID != "forever_1" {
		t.Fatalf("RetainForever pruned outbound record: %+v", recs)
	}
	if _, err := o.GetThread(ctx, outbox.GetThreadOptions{Scope: "site", ThreadID: inbForever.Message.ThreadID}); err != nil {
		t.Fatalf("RetainForever pruned inbound record: %v", err)
	}

	// 2. RetainForever: false expires old inbound rows past Retain while keeping fresh ones.
	expiringOutbox, expClk := newOutbox(t, outbox.Config{
		Pool:   pool,
		Schema: schema,
		Scope:  "expiring-scope",
		Email:  spy,
		Retain: 10 * time.Second,
	})
	oldInb, err := expiringOutbox.RecordInboundMessage(ctx, "expiring-scope", outbox.InboundMessageRequest{
		UserID:      ana,
		FromAddress: "ana@example.com",
		ToAddress:   "support@shop.example",
		Subject:     "Old inbound",
		BodyText:    "Should expire",
	})
	must(t, err)
	expClk.Add(20 * time.Second)
	freshInb, err := expiringOutbox.RecordInboundMessage(ctx, "expiring-scope", outbox.InboundMessageRequest{
		UserID:      ana,
		FromAddress: "ana@example.com",
		ToAddress:   "support@shop.example",
		Subject:     "Fresh inbound",
		BodyText:    "Should stay",
	})
	must(t, err)
	runExpCtx, stopExp := context.WithCancel(ctx)
	expDone := make(chan error, 1)
	go func() { expDone <- expiringOutbox.Run(runExpCtx) }()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		_, err := expiringOutbox.GetThread(ctx, outbox.GetThreadOptions{Scope: "expiring-scope", ThreadID: oldInb.Message.ThreadID})
		if errors.Is(err, outbox.ErrThreadNotFound) || time.Now().After(deadline) {
			break
		}
	}
	stopExp()
	if err := <-expDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("expiring Run returned %v", err)
	}
	if _, err := expiringOutbox.GetThread(ctx, outbox.GetThreadOptions{Scope: "expiring-scope", ThreadID: oldInb.Message.ThreadID}); !errors.Is(err, outbox.ErrThreadNotFound) {
		t.Fatalf("expected old inbound to be expired, got err=%v", err)
	}
	if _, err := expiringOutbox.GetThread(ctx, outbox.GetThreadOptions{Scope: "expiring-scope", ThreadID: freshInb.Message.ThreadID}); err != nil {
		t.Fatalf("fresh inbound was prematurely expired: %v", err)
	}

	// 3. Seed suppression + other user + other scope + display-name/angle-bracket pre-account inbound rows.
	must(t, o.Suppress(ctx, "site", outbox.ChannelEmail, ana, "ana@example.com", outbox.ReasonManual, "test"))
	otherUser := uuid.NewString()
	_, err = o.RecordInboundMessage(ctx, "site", outbox.InboundMessageRequest{
		UserID:      otherUser,
		FromAddress: "other@example.com",
		ToAddress:   "support@shop.example",
		Subject:     "Other user",
		BodyText:    "Keep me",
	})
	must(t, err)
	_, err = o.RecordInboundMessage(ctx, "other-scope", outbox.InboundMessageRequest{
		UserID:      ana,
		FromAddress: "ana@example.com",
		ToAddress:   "support@other.example",
		Subject:     "Other scope",
		BodyText:    "Keep me too",
	})
	must(t, err)

	// Pre-account inbound messages with display name, angle brackets, and bare mixed-case address.
	for _, fromAddr := range []string{
		"Pre Account <PreAccount@Example.com>",
		"<PreAccount@Example.com>",
		"PreAccount@Example.com",
	} {
		_, err = o.RecordInboundMessage(ctx, "site", outbox.InboundMessageRequest{
			FromAddress: fromAddr,
			ToAddress:   "support@shop.example",
			Subject:     "Before signup",
			BodyText:    "Question from " + fromAddr,
		})
		must(t, err)
	}

	// Atomic EraseUserTx + EraseAddressTx erases outbox, suppressions, and all matching inbound rows.
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := o.EraseUserTx(ctx, tx, "site", ana); err != nil {
			return err
		}
		return o.EraseAddressTx(ctx, tx, "site", "preaccount@example.com")
	}))

	if recs := list(t, o); len(recs) != 0 {
		t.Fatalf("ana outbox rows survived EraseUserTx: %+v", recs)
	}
	sups, err := o.ListSuppressions(ctx, "site", outbox.ListSuppressionsOptions{UserID: ana, IncludeLifted: true})
	must(t, err)
	if len(sups) != 0 {
		t.Fatalf("ana suppressions survived EraseUserTx: %+v", sups)
	}
	if _, err := o.GetThread(ctx, outbox.GetThreadOptions{Scope: "site", ThreadID: inbForever.Message.ThreadID}); !errors.Is(err, outbox.ErrThreadNotFound) {
		t.Fatalf("ana inbound thread survived EraseUserTx: err=%v", err)
	}

	// Other user and other scope inbound rows remain intact.
	otherHist, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{Scope: "site", UserID: otherUser})
	must(t, err)
	if len(otherHist.Items) != 1 {
		t.Fatalf("other user inbound rows affected: %+v", otherHist.Items)
	}
	otherScopeHist, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{Scope: "other-scope", UserID: ana})
	must(t, err)
	if len(otherScopeHist.Items) != 1 {
		t.Fatalf("other scope ana inbound rows affected: %+v", otherScopeHist.Items)
	}
	var preAccountLeft int
	must(t, pool.QueryRow(ctx,
		`SELECT count(*) FROM `+pgx.Identifier{schema, "outbox_inbound_messages"}.Sanitize()+`
WHERE scope='site' AND from_address ILIKE '%preaccount@example.com%'`,
	).Scan(&preAccountLeft))
	if preAccountLeft != 0 {
		t.Fatalf("pre-account inbound messages (including display-name/angle-bracket forms) survived EraseAddressTx: %d", preAccountLeft)
	}
}

func TestOncePerCategoryConcurrencyRetryAndBatchCheck(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	var failFirst sync.Mutex
	shouldFail := false
	sender := &conditionalSender{
		fn: func(_ context.Context, _ message.Message) error {
			failFirst.Lock()
			defer failFirst.Unlock()
			if shouldFail {
				return message.Refuse("mailbox_full")
			}
			return nil
		},
	}
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender})

	userA := uuid.NewString()
	userB := uuid.NewString()
	userC := uuid.NewString()
	userD := uuid.NewString()
	cat := "security-notice-2026-01"

	// 1. Concurrent transactional dispatches with OncePerCategory: true serialize via pg_advisory_xact_lock.
	const workers = 16
	results := make([]outbox.DispatchResult, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = o.Dispatch(ctx, "site", outbox.DispatchRequest{
				UserID:          userA,
				Channel:         outbox.ChannelEmail,
				Category:        cat,
				Classification:  outbox.ClassificationTransactional,
				Destination:     "usera@example.com",
				Title:           "Security notice",
				Body:            "Please review your account security.",
				OncePerCategory: true,
			})
		}(i)
	}
	close(start)
	wg.Wait()

	var queuedCount, suppressedCount int
	var winnerID string
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d err: %v", i, errs[i])
		}
		switch results[i].Decision {
		case outbox.DecisionQueued:
			queuedCount++
			winnerID = results[i].DeliveryID
		case outbox.DecisionSuppressed:
			if results[i].Reason != outbox.ReasonAlreadyNotifiedCategory {
				t.Fatalf("worker %d reason = %q, want %q", i, results[i].Reason, outbox.ReasonAlreadyNotifiedCategory)
			}
			suppressedCount++
		default:
			t.Fatalf("worker %d unexpected decision = %+v", i, results[i])
		}
	}
	if queuedCount != 1 || suppressedCount != workers-1 || winnerID == "" {
		t.Fatalf("queued=%d suppressed=%d winnerID=%q, want 1 and %d", queuedCount, suppressedCount, winnerID, workers-1)
	}
	for i := range workers {
		if results[i].DeliveryID != winnerID {
			t.Fatalf("worker %d DeliveryID = %q, want %q", i, results[i].DeliveryID, winnerID)
		}
	}

	// Deliver userA so status transitions to 'sent' -> OncePerCategory still suppresses.
	_, err := o.Process(ctx)
	must(t, err)
	afterSent, err := o.Dispatch(ctx, "site", outbox.DispatchRequest{
		UserID:          userA,
		Channel:         outbox.ChannelEmail,
		Category:        cat,
		Classification:  outbox.ClassificationTransactional,
		Destination:     "usera@example.com",
		Title:           "Duplicate after send",
		Body:            "Should not send",
		OncePerCategory: true,
	})
	must(t, err)
	if afterSent.Decision != outbox.DecisionSuppressed || afterSent.Reason != outbox.ReasonAlreadyNotifiedCategory || afterSent.DeliveryID != winnerID {
		t.Fatalf("after sent OncePerCategory = %+v", afterSent)
	}

	// 2. Failed row MUST NOT block retry!
	failFirst.Lock()
	shouldFail = true
	failFirst.Unlock()
	resB1, err := o.Dispatch(ctx, "site", outbox.DispatchRequest{
		UserID:          userB,
		Channel:         outbox.ChannelEmail,
		Category:        cat,
		Classification:  outbox.ClassificationTransactional,
		Destination:     "userb@example.com",
		Title:           "First attempt",
		Body:            "Will fail",
		OncePerCategory: true,
	})
	must(t, err)
	if resB1.Decision != outbox.DecisionQueued {
		t.Fatalf("resB1 = %+v", resB1)
	}
	_, err = o.Process(ctx)
	must(t, err)

	// CheckNotifiedCategory excludes failed-only userB.
	checkBeforeRetry, err := o.CheckNotifiedCategory(ctx, "site", cat, []string{strings.ToUpper(userA), userA, userB, userD})
	must(t, err)
	if len(checkBeforeRetry) != 1 || checkBeforeRetry[userA].DeliveryID != winnerID || checkBeforeRetry[userA].Status != outbox.StatusSent {
		t.Fatalf("CheckNotifiedCategory before retry = %+v", checkBeforeRetry)
	}

	// Retry userB now succeeds after previous row failed.
	failFirst.Lock()
	shouldFail = false
	failFirst.Unlock()
	resB2, err := o.Dispatch(ctx, "site", outbox.DispatchRequest{
		UserID:          userB,
		Channel:         outbox.ChannelEmail,
		Category:        cat,
		Classification:  outbox.ClassificationTransactional,
		Destination:     "userb@example.com",
		Title:           "Second attempt",
		Body:            "Will succeed",
		OncePerCategory: true,
	})
	must(t, err)
	if resB2.Decision != outbox.DecisionQueued || resB2.DeliveryID == resB1.DeliveryID {
		t.Fatalf("retry after failed = %+v (prev %s)", resB2, resB1.DeliveryID)
	}

	// 3. Held row blocks duplicate AND appears in CheckNotifiedCategory; discarded row does NOT.
	heldOutbox, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender, DeliveryMode: outbox.DeliveryModeHold})
	resC, err := heldOutbox.Dispatch(ctx, "site", outbox.DispatchRequest{
		UserID:          userC,
		Channel:         outbox.ChannelEmail,
		Category:        cat,
		Classification:  outbox.ClassificationTransactional,
		Destination:     "userc@example.com",
		Title:           "Held notice",
		Body:            "Waiting release",
		OncePerCategory: true,
	})
	must(t, err)
	if resC.Decision != outbox.DecisionHeld {
		t.Fatalf("resC = %+v", resC)
	}
	resCDup, err := heldOutbox.Dispatch(ctx, "site", outbox.DispatchRequest{
		UserID:          userC,
		Channel:         outbox.ChannelEmail,
		Category:        cat,
		Classification:  outbox.ClassificationTransactional,
		Destination:     "userc@example.com",
		Title:           "Held dup",
		Body:            "Suppressed",
		OncePerCategory: true,
	})
	must(t, err)
	if resCDup.Decision != outbox.DecisionSuppressed || resCDup.Reason != outbox.ReasonAlreadyNotifiedCategory {
		t.Fatalf("held dup = %+v", resCDup)
	}

	checkAll, err := o.CheckNotifiedCategory(ctx, "site", cat, []string{userA, userB, userC, userD})
	must(t, err)
	if len(checkAll) != 3 ||
		checkAll[userA].Status != outbox.StatusSent ||
		checkAll[userB].Status != outbox.StatusQueued ||
		checkAll[userC].Status != outbox.StatusHeld {
		t.Fatalf("CheckNotifiedCategory = %+v", checkAll)
	}
	if _, hasD := checkAll[userD]; hasD {
		t.Fatalf("unnotified userD should not appear: %+v", checkAll)
	}

	// Discard userC's held row -> userC is no longer notified.
	discarded, err := o.Discard(ctx, "site", []string{resC.DeliveryID}, "cancelled")
	must(t, err)
	if discarded != 1 {
		t.Fatalf("discarded = %d", discarded)
	}
	checkAfterDiscard, err := o.CheckNotifiedCategory(ctx, "site", cat, []string{userC})
	must(t, err)
	if len(checkAfterDiscard) != 0 {
		t.Fatalf("discarded userC still in CheckNotifiedCategory: %+v", checkAfterDiscard)
	}

	// Validation errors.
	if _, err := o.CheckNotifiedCategory(ctx, "site", cat, nil); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("empty userIDs err = %v", err)
	}
	if _, err := o.CheckNotifiedCategory(ctx, "site", "BAD_CAT", []string{userA}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("invalid category err = %v", err)
	}
}

type conditionalSender struct {
	fn func(context.Context, message.Message) error
}

func (s *conditionalSender) Send(ctx context.Context, m message.Message) error { return s.fn(ctx, m) }
func (s *conditionalSender) CheckHealth(context.Context) error                 { return nil }

func TestReplyToSigningCorrelationAndInboundPrecedence(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)

	// 1. Standalone compact 33-byte base32 signing, RFC 5321 <=64B local-part,
	// case-folding invariance, zero plaintext scope leak, rotation, and tamper/scope rejection.
	tid := uuid.NewString()
	addr, err := outbox.MintReplyToAddress(testReplyOldSecret, "reply.shop.example", "", "site-a", tid)
	must(t, err)
	localPart, dom, ok := strings.Cut(addr, "@")
	if !ok || dom != "reply.shop.example" || !strings.HasPrefix(localPart, "reply+") {
		t.Fatalf("minted address = %q", addr)
	}
	if len(localPart) != 59 || len(localPart) > 64 {
		t.Fatalf("local-part len = %d (%q), want 59 (<= 64)", len(localPart), localPart)
	}
	if strings.Contains(strings.ToLower(addr), "site-a") {
		t.Fatalf("minted reply-to address leaked plaintext scope: %q", addr)
	}
	// Verify with new primary + old previous secret, wrapped in display name header AND uppercased by an MTA!
	claims, err := outbox.VerifyReplyToToken(testReplySecret, "site-a", `"Support Team" <`+strings.ToUpper(addr)+`>`, "  "+testReplyOldSecret+"  ")
	must(t, err)
	if claims.Scope != "site-a" || claims.ThreadID != tid {
		t.Fatalf("verified claims = %+v", claims)
	}
	// Wrong scope MUST be rejected with ErrInvalidReplyToToken (also matches ErrInvalidToken).
	if _, err := outbox.VerifyReplyToToken(testReplySecret, "site-b", addr, testReplyOldSecret); !errors.Is(err, outbox.ErrInvalidReplyToToken) || !errors.Is(err, outbox.ErrInvalidToken) || strings.Contains(err.Error(), "tracking") {
		t.Fatalf("wrong-scope token err = %v, want ErrInvalidReplyToToken", err)
	}
	// Tampering payload or signature fails verification.
	tampered := strings.Replace(addr, "reply+", "reply+z", 1)
	if _, err := outbox.VerifyReplyToToken(testReplySecret, "site-a", tampered, testReplyOldSecret); !errors.Is(err, outbox.ErrInvalidReplyToToken) {
		t.Fatalf("tampered token err = %v, want ErrInvalidReplyToToken", err)
	}
	// Prefix length > 10 (would exceed 64B local-part) and malformed dotted prefixes are rejected.
	for _, badPrefix := range []string{"elevenchars", ".leading", "trailing.", "a..b"} {
		if _, err := outbox.MintReplyToAddress(testReplySecret, "reply.shop.example", badPrefix, "site-a", tid); !errors.Is(err, outbox.ErrInvalid) {
			t.Fatalf("MintReplyToAddress(prefix=%q) err = %v, want ErrInvalid", badPrefix, err)
		}
	}
	// ReplyToName without ReplyToDomain is rejected.
	if _, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, ReplyToSecret: testReplySecret, ReplyToName: "Support"}); err == nil {
		t.Fatal("expected ReplyToName without ReplyToDomain to fail")
	}

	// 2. Auto-stamped signed Reply-To during delivery.
	var capturedMsgs []message.Message
	capturingSender := &capturingEmailSender{
		onSend: func(_ context.Context, m message.Message) {
			capturedMsgs = append(capturedMsgs, m)
		},
	}
	o, clk := newOutbox(t, outbox.Config{
		Pool:                   pool,
		Schema:                 schema,
		Scope:                  "site-a",
		Email:                  capturingSender,
		ReplyToSecret:          testReplySecret,
		ReplyToPreviousSecrets: []string{" " + testReplyOldSecret + " "},
		ReplyToDomain:          "reply.shop.example",
		ReplyToName:            "Support",
	})

	disp1, err := o.Dispatch(ctx, "site-a", outbox.DispatchRequest{
		UserID:         ana,
		Channel:        outbox.ChannelEmail,
		Category:       "billing-migration-2026",
		Classification: outbox.ClassificationTransactional,
		Destination:    "ana@example.com",
		Title:          "Switch your billing method",
		Body:           "Reply to this email if you need help.",
		AuthorKind:     outbox.AuthorKindHuman,
		AuthorID:       "staff-1",
	})
	must(t, err)
	if disp1.Decision != outbox.DecisionQueued || disp1.ThreadID == "" {
		t.Fatalf("disp1 = %+v", disp1)
	}
	_, err = o.Process(ctx)
	must(t, err)
	if len(capturedMsgs) != 1 || capturedMsgs[0].ReplyTo == nil {
		t.Fatalf("capturedMsgs = %+v", capturedMsgs)
	}
	sentReplyTo := capturedMsgs[0].ReplyTo.Email
	sentLocal, _, _ := strings.Cut(sentReplyTo, "@")
	if len(sentLocal) > 64 {
		t.Fatalf("auto-stamped Reply-To local-part exceeds 64B: %d (%q)", len(sentLocal), sentReplyTo)
	}
	if capturedMsgs[0].Category != "billing_migration_2026" {
		t.Fatalf("a message.Sender got category %q, which message.Validate refuses", capturedMsgs[0].Category)
	}

	// VerifyReplyToAddress rejects cross-scope token!
	if _, err := o.VerifyReplyToAddress("site-b", sentReplyTo); !errors.Is(err, outbox.ErrInvalidReplyToToken) {
		t.Fatalf("cross-scope VerifyReplyToAddress err = %v, want ErrInvalidReplyToToken", err)
	}
	okClaims, err := o.VerifyReplyToAddress("site-a", strings.ToUpper(sentReplyTo))
	must(t, err)
	if okClaims.ThreadID != disp1.ThreadID || okClaims.Scope != "site-a" {
		t.Fatalf("VerifyReplyToAddress claims = %+v", okClaims)
	}

	// 3. Inbound correlation Precedence 1: signed Reply-To token in ToAddress (even case-folded).
	clk.Add(time.Minute)
	inb1, err := o.RecordInboundMessage(ctx, "site-a", outbox.InboundMessageRequest{
		ExternalID:   "sg-msg-001",
		FromAddress:  "ana@example.com",
		ToAddress:    "Support <" + strings.ToUpper(sentReplyTo) + ">",
		Subject:      "Re: Switch your billing method",
		BodyText:     "Can I pay with a different card?",
		BodyHTML:     "<p>Can I pay with a different card?</p>",
		RFCMessageID: "<cust-reply-1@mail.example.com>",
	})
	must(t, err)
	if !inb1.Created || inb1.Message.ThreadID != disp1.ThreadID || inb1.Message.UserID != ana || inb1.Message.Category != "billing-migration-2026" ||
		inb1.Message.MatchedBy != outbox.MatchedByToken || inb1.Message.MatchConflict || inb1.Message.ToAddress != strings.ToUpper(sentReplyTo) {
		t.Fatalf("inb1 = %+v", inb1)
	}

	// Idempotent replay on ExternalID returns Created=false and identical message.
	inb1Replay, err := o.RecordInboundMessage(ctx, "site-a", outbox.InboundMessageRequest{
		ExternalID:  "sg-msg-001",
		FromAddress: "ana@example.com",
		ToAddress:   "support@shop.example",
		Subject:     "Duplicate webhook",
		BodyText:    "Should be ignored",
	})
	must(t, err)
	if inb1Replay.Created || inb1Replay.Message.ID != inb1.Message.ID || inb1Replay.Message.BodyText != "Can I pay with a different card?" {
		t.Fatalf("inb1Replay = %+v", inb1Replay)
	}

	// 4. Cross-scope signed Reply-To token MUST NOT correlate into site-b!
	crossInb, err := o.RecordInboundMessage(ctx, "site-b", outbox.InboundMessageRequest{
		FromAddress: "ana@example.com",
		ToAddress:   sentReplyTo, // signed for site-a!
		Subject:     "Cross-scope attempt",
		BodyText:    "Must not link to site-a thread",
	})
	must(t, err)
	if crossInb.Message.ThreadID == disp1.ThreadID || crossInb.Message.UserID == ana {
		t.Fatalf("cross-scope token leaked thread/user into site-b: %+v", crossInb.Message)
	}

	// 5. A follow-up to the customer's own earlier mail matches by header.
	clk.Add(time.Minute)
	inb2, err := o.RecordInboundMessage(ctx, "site-a", outbox.InboundMessageRequest{
		ExternalID:   "cf-msg-002",
		FromAddress:  "ana@example.com",
		ToAddress:    "support@shop.example",
		Subject:      "Re: Switch your billing method",
		BodyText:     "Following up via plain support address",
		InReplyTo:    "cust-reply-1@mail.example.com",
		RFCMessageID: "<cust-reply-2@mail.example.com>",
	})
	must(t, err)
	if !inb2.Created || inb2.Message.ThreadID != disp1.ThreadID || inb2.Message.UserID != ana || inb2.Message.MatchedBy != outbox.MatchedByHeader {
		t.Fatalf("inb2 (InReplyTo inbound) = %+v", inb2)
	}

	// 6. Inbound correlation via References matching prior inbound rfc_message_id.
	clk.Add(time.Minute)
	inb3, err := o.RecordInboundMessage(ctx, "site-a", outbox.InboundMessageRequest{
		ExternalID:  "cf-msg-003",
		FromAddress: "ana@example.com",
		ToAddress:   "support@shop.example",
		Subject:     "Re: Switch your billing method",
		BodyText:    "One more detail",
		References:  "<unrelated@example.com> <cust-reply-2@mail.example.com>",
	})
	must(t, err)
	if !inb3.Created || inb3.Message.ThreadID != disp1.ThreadID || inb3.Message.UserID != ana {
		t.Fatalf("inb3 (References inbound) = %+v", inb3)
	}

	// 7. Outbound LLM reply referencing the inbound message auto-links to same thread.
	clk.Add(time.Minute)
	disp2, err := o.Dispatch(ctx, "site-a", outbox.DispatchRequest{
		UserID:         ana,
		Channel:        outbox.ChannelEmail,
		Category:       "billing-migration-2026",
		Classification: outbox.ClassificationTransactional,
		Destination:    "ana@example.com",
		Title:          "Re: Switch your billing method",
		Body:           "Yes! Click the link in your billing settings.",
		InReplyTo:      "<cust-reply-2@mail.example.com>",
		AuthorKind:     outbox.AuthorKindLLM,
		AuthorID:       "support-drafter-v1",
	})
	must(t, err)
	if disp2.ThreadID != disp1.ThreadID {
		t.Fatalf("disp2.ThreadID = %q, want %q", disp2.ThreadID, disp1.ThreadID)
	}
}

type capturingEmailSender struct {
	onSend func(context.Context, message.Message)
}

func (s *capturingEmailSender) Send(ctx context.Context, m message.Message) error {
	s.onSend(ctx, m)
	return nil
}
func (s *capturingEmailSender) CheckHealth(context.Context) error { return nil }

func TestUserHistoryThreadSensitiveRedactionMergeAndHTTP(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	spy := &spySender{}
	o, clk := newOutbox(t, outbox.Config{
		Pool:          pool,
		Schema:        schema,
		Scope:         "site",
		Email:         spy,
		ReplyToSecret: testReplySecret,
		ReplyToDomain: "reply.shop.example",
	})

	// 1. Outbound message #1 (human).
	t0 := clk.Now()
	d1, err := o.Dispatch(ctx, "site", outbox.DispatchRequest{
		UserID:         ana,
		Channel:        outbox.ChannelEmail,
		Category:       "security-notice-2026-01",
		Classification: outbox.ClassificationTransactional,
		Destination:    "ana@example.com",
		From:           &message.Address{Name: "Support", Email: "support@shop.example"},
		Title:          "Security Notice",
		Body:           "We reset your session for safety.",
		Fields:         []message.Field{{Label: "Incident", Value: "INC-2026-0101"}},
		Link:           &message.Link{Label: "Status", URL: "https://status.shop.example"},
		AuthorKind:     outbox.AuthorKindHuman,
		AuthorID:       "agent-1",
	})
	must(t, err)
	_, err = o.Process(ctx)
	must(t, err)

	// 2. Inbound customer reply #2 on same thread.
	clk.Add(2 * time.Minute)
	inb, err := o.RecordInboundMessage(ctx, "site", outbox.InboundMessageRequest{
		ExternalID:  "inbound-1",
		ThreadID:    d1.ThreadID,
		UserID:      ana,
		FromAddress: "ana@example.com",
		ToAddress:   "support@shop.example",
		Subject:     "Re: Security Notice",
		BodyText:    "Got it, thanks for letting me know!",
		BodyHTML:    "<p>Got it, thanks!</p>",
	})
	must(t, err)

	// 3. Sensitive OTP email #3 (MUST be redacted in ListUserHistory!).
	clk.Add(2 * time.Minute)
	must(t, o.Email().Send(ctx, message.Message{
		To:        message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category:  "authkit.login_code",
		Title:     "Your secret login code",
		Body:      "Code is 998877",
		Fields:    []message.Field{{Label: "Code", Value: "998877", Type: message.FieldCode}},
		Link:      &message.Link{URL: "https://shop.example/magic#secret"},
		Sensitive: true,
	}))

	// 4. Follow-up outbound LLM message #4 on thread 1.
	clk.Add(2 * time.Minute)
	d2, err := o.Dispatch(ctx, "site", outbox.DispatchRequest{
		UserID:         ana,
		Channel:        outbox.ChannelEmail,
		Category:       "security-notice-2026-01",
		Classification: outbox.ClassificationTransactional,
		Destination:    "ana@example.com",
		ThreadID:       d1.ThreadID,
		Title:          "Re: Security Notice",
		Body:           "Glad everything is working!",
		AuthorKind:     outbox.AuthorKindLLM,
		AuthorID:       "assistant-1",
	})
	must(t, err)

	// Verify GetThread returns chronological ASC chain (d1 -> inb -> d2).
	th, err := o.GetThread(ctx, outbox.GetThreadOptions{Scope: "site", ThreadID: d1.ThreadID})
	must(t, err)
	if th.ThreadID != d1.ThreadID || th.UserID != ana || th.Category != "security-notice-2026-01" {
		t.Fatalf("thread header = %+v", th)
	}
	if len(th.Messages) != 3 {
		t.Fatalf("thread messages len = %d, want 3: %+v", len(th.Messages), th.Messages)
	}
	if th.Messages[0].ID != d1.DeliveryID || th.Messages[0].Direction != outbox.DirectionOutbound ||
		th.Messages[0].AuthorKind != outbox.AuthorKindHuman || th.Messages[0].AuthorID != "agent-1" ||
		th.Messages[0].Subject != "Security Notice" || th.Messages[0].FromAddress != "support@shop.example" ||
		th.Messages[0].ToAddress != "ana@example.com" || len(th.Messages[0].Fields) != 1 || th.Messages[0].Link == nil {
		t.Fatalf("thread msg[0] = %+v", th.Messages[0])
	}
	if th.Messages[1].ID != inb.Message.ID || th.Messages[1].Direction != outbox.DirectionInbound ||
		th.Messages[1].BodyText != "Got it, thanks for letting me know!" || th.Messages[1].BodyHTML != "<p>Got it, thanks!</p>" ||
		th.Messages[1].ReceivedAt == nil {
		t.Fatalf("thread msg[1] = %+v", th.Messages[1])
	}
	if th.Messages[2].ID != d2.DeliveryID || th.Messages[2].AuthorKind != outbox.AuthorKindLLM || th.Messages[2].AuthorID != "assistant-1" {
		t.Fatalf("thread msg[2] = %+v", th.Messages[2])
	}

	// GetThread is paginated, either way round.
	t1, err := o.GetThread(ctx, outbox.GetThreadOptions{ThreadID: d1.ThreadID, Limit: 2})
	must(t, err)
	if !t1.HasMore || len(t1.Messages) != 2 || t1.Messages[1].ID != inb.Message.ID {
		t.Fatalf("thread page 1 = %+v", t1)
	}
	t2, err := o.GetThread(ctx, outbox.GetThreadOptions{ThreadID: d1.ThreadID, Limit: 2, Cursor: t1.NextCursor})
	must(t, err)
	if t2.HasMore || len(t2.Messages) != 1 || t2.Messages[0].ID != d2.DeliveryID || t2.UserID != ana {
		t.Fatalf("thread page 2 = %+v", t2)
	}
	newest, err := o.GetThread(ctx, outbox.GetThreadOptions{ThreadID: d1.ThreadID, Limit: 1, Order: outbox.OrderDesc})
	must(t, err)
	if len(newest.Messages) != 1 || newest.Messages[0].ID != d2.DeliveryID {
		t.Fatalf("newest thread message = %+v", newest)
	}
	if _, err := o.GetThread(ctx, outbox.GetThreadOptions{ThreadID: d1.ThreadID, Limit: 101}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("thread limit 101 err = %v, want ErrInvalid", err)
	}

	// Cross-scope GetThread returns ErrThreadNotFound (clean message, also matches ErrNotFound).
	if _, err := o.GetThread(ctx, outbox.GetThreadOptions{Scope: "other-scope", ThreadID: d1.ThreadID}); !errors.Is(err, outbox.ErrThreadNotFound) || !errors.Is(err, outbox.ErrNotFound) || strings.Contains(err.Error(), "tracking") {
		t.Fatalf("cross-scope GetThread err = %v, want ErrThreadNotFound", err)
	}

	// Verify ListUserHistory pagination (DESC, limit=2 -> 2 pages = 4 items) and sensitive redaction.
	p1, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{Scope: "site", UserID: ana, Limit: 2})
	must(t, err)
	if !p1.HasMore || p1.NextCursor == "" || len(p1.Items) != 2 {
		t.Fatalf("history p1 = %+v", p1)
	}
	p2, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{Scope: "site", UserID: ana, Limit: 2, Cursor: p1.NextCursor})
	must(t, err)
	if p2.HasMore || p2.NextCursor != "" || len(p2.Items) != 2 {
		t.Fatalf("history p2 = %+v", p2)
	}
	allDesc := append(p1.Items, p2.Items...)
	if allDesc[0].ID != d2.DeliveryID || allDesc[2].ID != inb.Message.ID || allDesc[3].ID != d1.DeliveryID {
		t.Fatalf("unexpected DESC order: %+v", allDesc)
	}
	// Item [1] is the sensitive OTP row: verify ZERO content/address leaked!
	sens := allDesc[1]
	if !sens.Sensitive || sens.Category != "authkit.login_code" ||
		sens.Subject != "" || sens.BodyText != "" || sens.BodyHTML != "" ||
		len(sens.Fields) != 0 || sens.Link != nil || sens.FromAddress != "" || sens.ToAddress != "" {
		t.Fatalf("sensitive row leaked data: %+v", sens)
	}

	// Filter mismatch on cursor is rejected.
	if _, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{
		Scope:  "site",
		UserID: ana,
		Order:  outbox.OrderAsc,
		Cursor: p1.NextCursor,
	}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("mismatched order cursor err = %v, want ErrInvalid", err)
	}

	// ASC order + direction/since filters.
	ascPage, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{
		Scope:  "site",
		UserID: ana,
		Order:  outbox.OrderAsc,
		Since:  t0.Add(time.Minute),
	})
	must(t, err)
	if len(ascPage.Items) != 3 || ascPage.Items[0].ID != inb.Message.ID || ascPage.Items[2].ID != d2.DeliveryID {
		t.Fatalf("ASC + since = %+v", ascPage.Items)
	}
	inbOnly, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{
		Scope:     "site",
		UserID:    ana,
		Direction: outbox.DirectionInbound,
	})
	must(t, err)
	if len(inbOnly.Items) != 1 || inbOnly.Items[0].ID != inb.Message.ID {
		t.Fatalf("inbound-only = %+v", inbOnly.Items)
	}

	// Operator AnalyticsHandler HTTP endpoints.
	h := o.AnalyticsHandler(func(_ *http.Request) (outbox.Operator, error) {
		return outbox.Operator{Scope: "site"}, nil
	})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/categories/check", bytes.NewReader([]byte(`{"category":"security-notice-2026-01","user_ids":["`+ana+`"]}`)))
	req.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), d1.DeliveryID) {
		t.Fatalf("POST /categories/check: %d %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/threads/"+d1.ThreadID, nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /threads/{id}: %d %s", rec.Code, rec.Body.String())
	}
	var httpThread outbox.Thread
	must(t, json.Unmarshal(rec.Body.Bytes(), &httpThread))
	if len(httpThread.Messages) != 3 {
		t.Fatalf("HTTP thread messages = %d, want 3", len(httpThread.Messages))
	}

	// MergeUserTx moves BOTH outbound and inbound rows to target user.
	targetUser := uuid.NewString()
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return o.MergeUserTx(ctx, tx, "site", ana, targetUser)
	}))
	mergedHist, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{Scope: "site", UserID: targetUser})
	must(t, err)
	if len(mergedHist.Items) != 4 {
		t.Fatalf("target user history after MergeUserTx = %d, want 4", len(mergedHist.Items))
	}
}

func notice(user, id, title string) outbox.DispatchRequest {
	return outbox.DispatchRequest{ID: id, UserID: user, Channel: outbox.ChannelEmail, Category: "support.reply",
		Classification: outbox.ClassificationTransactional, Destination: "to-" + user + "@example.com", Title: title, Body: "Hello."}
}

// A thread has one user: staff answering an unknown sender's mail as a user
// makes the thread theirs, nobody else can be filed in it, and erasing them
// leaves none of it.
func TestThreadBelongsToOneUser(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	spy := &capturingEmailSender{onSend: func(context.Context, message.Message) {}}
	o, clk := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: spy, ReplyToSecret: testReplySecret, ReplyToDomain: "reply.shop.example"})
	bob := uuid.NewString()
	record := func(req outbox.InboundMessageRequest) outbox.InboundMessage {
		t.Helper()
		clk.Add(time.Second)
		req.BodyText = "Private words"
		res, err := o.RecordInboundMessage(ctx, "site", req)
		must(t, err)
		return res.Message
	}
	history := func(user string) []outbox.CommunicationMessage {
		t.Helper()
		page, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{UserID: user})
		must(t, err)
		return page.Items
	}

	first := record(outbox.InboundMessageRequest{FromAddress: "stranger@example.com", RFCMessageID: "<first@mail.example>"})
	if first.UserID != "" || first.MatchedBy != outbox.MatchedByNone {
		t.Fatalf("unknown sender's mail = %+v", first)
	}
	reply := notice(ana, "", "Re: hello")
	reply.InReplyTo = "<first@mail.example>"
	answered, err := o.Dispatch(ctx, "site", reply)
	must(t, err)
	if answered.ThreadID != first.ThreadID {
		t.Fatalf("answer joined %q, want %q", answered.ThreadID, first.ThreadID)
	}
	if got := history(ana); len(got) != 2 {
		t.Fatalf("ana's history after claiming the thread = %+v", got)
	}

	// Bob cannot be sent into Ana's thread, nor joined to it by a header.
	toBob := notice(bob, "", "Yours")
	toBob.ThreadID = first.ThreadID
	if _, err := o.Dispatch(ctx, "site", toBob); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("dispatch to bob in ana's thread err = %v, want ErrInvalid", err)
	}
	toBob.ThreadID, toBob.InReplyTo = "", "<first@mail.example>"
	res, err := o.Dispatch(ctx, "site", toBob)
	must(t, err)
	if res.Decision != outbox.DecisionQueued || res.ThreadID == first.ThreadID {
		t.Fatalf("dispatch to bob answering ana's mail = %+v", res)
	}
	spoof := record(outbox.InboundMessageRequest{UserID: bob, FromAddress: "bob@example.com", InReplyTo: "<first@mail.example>"})
	if spoof.UserID != bob || spoof.ThreadID == first.ThreadID || spoof.MatchedBy != outbox.MatchedByExplicit || !spoof.MatchConflict {
		t.Fatalf("a header naming ana's mail overrode bob: %+v", spoof)
	}
	stated := record(outbox.InboundMessageRequest{ThreadID: spoof.ThreadID, FromAddress: "bob@example.com", References: "<first@mail.example>"})
	if stated.UserID != bob || stated.ThreadID != spoof.ThreadID || stated.MatchedBy != outbox.MatchedByExplicit || !stated.MatchConflict {
		t.Fatalf("a header overrode the stated thread: %+v", stated)
	}
	signed, err := o.MintReplyToAddress("site", first.ThreadID)
	must(t, err)
	forwarded := record(outbox.InboundMessageRequest{UserID: bob, FromAddress: "bob@example.com", ToAddress: signed})
	if forwarded.UserID != ana || forwarded.ThreadID != first.ThreadID || forwarded.MatchedBy != outbox.MatchedByToken || !forwarded.MatchConflict {
		t.Fatalf("signed reply = %+v", forwarded)
	}
	bobs := len(history(bob))

	// Racing dispatches to different users settle on one owner.
	contested := record(outbox.InboundMessageRequest{FromAddress: "contested@example.com"})
	errs := make([]error, 8)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Go(func() {
			req := notice(uuid.NewString(), "", "Hello")
			req.ThreadID = contested.ThreadID
			_, errs[i] = o.Dispatch(ctx, "site", req)
		})
	}
	wg.Wait()
	won := 0
	for _, err := range errs {
		if err == nil {
			won++
		} else if !errors.Is(err, outbox.ErrInvalid) {
			t.Fatal(err)
		}
	}
	th, err := o.GetThread(ctx, outbox.GetThreadOptions{ThreadID: contested.ThreadID})
	must(t, err)
	if won != 1 || len(th.Messages) != 2 || th.Messages[0].UserID == "" || th.Messages[0].UserID != th.Messages[1].UserID {
		t.Fatalf("%d dispatches won the contested thread: %+v", won, th)
	}

	// Erasure takes the thread's unnamed messages too, whatever wrote them.
	inbound := pgx.Identifier{schema, "outbox_inbound_messages"}.Sanitize()
	_, err = pool.Exec(ctx, `INSERT INTO `+inbound+` (scope,thread_id,matched_by,match_conflict,from_address,received_at,created_at)
VALUES ('site',$1::uuid,'none',false,'stranger@example.com',now(),now())`, first.ThreadID)
	must(t, err)
	must(t, o.EraseUser(ctx, ana))
	if _, err := o.GetThread(ctx, outbox.GetThreadOptions{ThreadID: first.ThreadID}); !errors.Is(err, outbox.ErrThreadNotFound) {
		t.Fatalf("ana's thread survived erasure: %v", err)
	}
	var left int
	must(t, pool.QueryRow(ctx, `SELECT count(*) FROM `+inbound+` WHERE from_address='stranger@example.com'`).Scan(&left))
	if left != 0 {
		t.Fatalf("%d of the stranger's messages survived ana's erasure", left)
	}
	if got := history(bob); len(got) != bobs {
		t.Fatalf("erasing ana left bob %d messages, want %d", len(got), bobs)
	}

	// A late reply to the erased thread rebuilds neither it nor her history.
	late := record(outbox.InboundMessageRequest{FromAddress: "stranger@example.com", ToAddress: signed, InReplyTo: "<first@mail.example>"})
	if late.UserID != "" || late.ThreadID == first.ThreadID || late.MatchedBy != outbox.MatchedByStaleToken {
		t.Fatalf("reply after erasure = %+v", late)
	}
	if got := history(ana); len(got) != 0 {
		t.Fatalf("ana's history after erasure = %+v", got)
	}
}

// Whatever a mail holds, it is recorded, and its signed address is read from
// the raw header.
func TestInboundMailIsCleanedNotRefused(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: &spySender{}, ReplyToSecret: testReplySecret, ReplyToDomain: "reply.shop.example"})
	sent, err := o.Dispatch(ctx, "site", notice(ana, "", "Hello"))
	must(t, err)
	signed, err := o.MintReplyToAddress("site", sent.ThreadID)
	must(t, err)

	res, err := o.RecordInboundMessage(ctx, "site", outbox.InboundMessageRequest{
		ExternalID:   strings.Repeat("e", 2000),
		FromAddress:  `"` + strings.Repeat("Ana ", 500) + `" <Ana@Example.com>`,
		ToAddress:    strings.Repeat("Someone Else <someone@example.com>,\r\n ", 100) + "Shop <" + signed + ">, broken <",
		Subject:      "Re:\r\n " + strings.Repeat("\u00e9", 1000),
		BodyText:     "before\x00after \xff" + strings.Repeat("\u20ac", outbox.MaxInboundBodyBytes),
		BodyHTML:     "<p>\x00</p>",
		RFCMessageID: "<" + strings.Repeat("m", 2000) + ">",
		InReplyTo:    strings.Repeat("<r@example.com> ", 500),
		References:   strings.Repeat("<r@example.com> ", 5000),
	})
	must(t, err)
	m := res.Message
	if m.ThreadID != sent.ThreadID || m.UserID != ana || m.MatchedBy != outbox.MatchedByToken || m.ToAddress != signed {
		t.Fatalf("matched thread %q user %q by %q to %q", m.ThreadID, m.UserID, m.MatchedBy, m.ToAddress)
	}
	if m.FromAddress != "Ana@Example.com" || !strings.HasPrefix(m.Subject, "Re: \u00e9") || len(m.Subject) > 998 ||
		!strings.HasPrefix(m.BodyText, "beforeafter \uFFFD\u20ac") || len(m.BodyText) > outbox.MaxInboundBodyBytes || m.BodyHTML != "<p></p>" {
		t.Fatalf("from %q subject %d bytes body %d bytes %.40q html %q", m.FromAddress, len(m.Subject), len(m.BodyText), m.BodyText, m.BodyHTML)
	}
	again, err := o.RecordInboundMessage(ctx, "site", outbox.InboundMessageRequest{ExternalID: strings.Repeat("e", 2000), BodyText: "again"})
	must(t, err)
	other, err := o.RecordInboundMessage(ctx, "site", outbox.InboundMessageRequest{ExternalID: strings.Repeat("e", 2001), BodyText: "other"})
	must(t, err)
	if again.Created || again.Message.ID != m.ID || !other.Created {
		t.Fatalf("long external IDs: again %+v other %+v", again, other)
	}
	must(t, o.EraseAddress(ctx, "ana@example.com"))
	page, err := o.ListUserHistory(ctx, outbox.ListUserHistoryOptions{UserID: ana, Direction: outbox.DirectionInbound})
	must(t, err)
	if len(page.Items) != 0 {
		t.Fatalf("EraseAddress left %+v", page.Items)
	}
}

// A repeated ID whose send failed is never answered as queued: it says failed,
// or with OncePerCategory is sent again.
func TestRepeatedDispatchAfterFailure(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	refuse := true
	var titles []string
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: &conditionalSender{fn: func(_ context.Context, m message.Message) error {
		if refuse {
			return message.Refuse("mailbox_full")
		}
		titles = append(titles, m.Title)
		return nil
	}}})
	dispatch := func(req outbox.DispatchRequest) outbox.DispatchResult {
		t.Helper()
		res, err := o.Dispatch(ctx, "site", req)
		must(t, err)
		return res
	}
	process := func(want int) {
		t.Helper()
		if n, err := o.Process(ctx); err != nil || n != want {
			t.Fatalf("processed %d, want %d: %v", n, want, err)
		}
	}
	plain, once := notice(ana, "plain", "Plain"), notice(ana, "once", "Once")
	once.Category, once.OncePerCategory = "security-notice-2026-01", true
	dispatch(plain)
	failed := dispatch(once)
	process(2)
	refuse = false

	if res := dispatch(plain); res.Decision != outbox.DecisionFailed || !strings.Contains(res.Reason, "mailbox_full") {
		t.Fatalf("repeat of a failed ID = %+v", res)
	}
	process(0)

	once.Title = "Once, corrected"
	retried := dispatch(once)
	if retried.Decision != outbox.DecisionQueued || retried.DeliveryID != failed.DeliveryID || retried.ThreadID != failed.ThreadID || retried.Reason != "" {
		t.Fatalf("retry = %+v, first %+v", retried, failed)
	}
	process(1)
	if len(titles) != 1 || titles[0] != "Once, corrected" {
		t.Fatalf("sent %q", titles)
	}
	if res := dispatch(once); res.Decision != outbox.DecisionSuppressed || res.Reason != outbox.ReasonAlreadyNotifiedCategory {
		t.Fatalf("repeat after the retry was sent = %+v", res)
	}
}
