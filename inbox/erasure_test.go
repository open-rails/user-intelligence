package inbox_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/journey"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/recovery"
	recoverypg "github.com/open-rails/user-intelligence/recovery/postgres"
)

// Inbox.EraseUserTx atomically erases notify, feedback, outbox, journey, and
// recovery records in a single transaction, isolated by scope and user.
func TestEraseUserTxErasesJourneyAndRecoveryAtomically(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	must(t, journeypg.Migrate(ctx, pool, schema))
	must(t, recoverypg.Migrate(ctx, pool, schema))

	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mail, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"}})
	must(t, err)
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Email: mail})
	must(t, err)

	journeyStore, err := journeypg.New(pool, journeypg.Config{Schema: schema})
	must(t, err)
	recoveryStore, err := recoverypg.New(pool, recoverypg.Config{Schema: schema})
	must(t, err)

	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, users []string) (map[string]message.Recipient, error) {
		found := map[string]message.Recipient{}
		for _, u := range users {
			switch u {
			case alice:
				found[u] = message.Recipient{Email: "alice@example.com"}
			case bob:
				found[u] = message.Recipient{Email: "bob@example.com"}
			}
		}
		return found, nil
	})
	prod := inbox.Producer{
		Name:       "billing",
		Origin:     notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant,
		Rules:      map[string]inbox.Rule{paymentFailed: {Email: true}},
	}
	s := mount(t, inbox.Config{
		Pool:      pool,
		Schema:    schema,
		Producers: []inbox.Producer{prod},
		Outbox:    out,
		Contacts:  contacts,
		Erasers:   []inbox.UserEraser{journeyStore, recoveryStore},
	}, map[string]inbox.Viewer{
		"alice-a": {Scope: "tenant-a", UserID: alice},
		"bob-a":   {Scope: "tenant-a", UserID: bob},
		"alice-b": {Scope: "tenant-b", UserID: alice},
	})

	// Seed notify + outbox in tenant-a (alice & bob) and tenant-b (alice).
	pubA := s.publisher("tenant-a", "billing")
	pubB := s.publisher("tenant-b", "billing")
	publish(t, pubA, failed(alice, "sub:alice-a"), failed(bob, "sub:bob-a"))
	publish(t, pubB, failed(alice, "sub:alice-b"))

	// Seed feedback for alice in tenant-a.
	fbA, err := s.inbox.Feedback("tenant-a")
	must(t, err)
	_, err = fbA.Record(ctx, feedback.Input{CustomerID: alice, Prompt: "cancel", Text: "Too expensive", Producer: feedback.ProducerCustomer})
	must(t, err)

	// Seed journey events + visitor links in tenant-a (alice & bob) and tenant-b (alice).
	_, err = journeyStore.Record(ctx, journey.EventInput{Scope: "tenant-a", Kind: journey.KindPageViewed, VisitorToken: "vis-alice-a"})
	must(t, err)
	_, err = journeyStore.Identify(ctx, "tenant-a", "vis-alice-a", alice)
	must(t, err)
	_, err = journeyStore.Record(ctx, journey.EventInput{Scope: "tenant-a", Kind: journey.KindPageViewed, UserID: bob})
	must(t, err)
	_, err = journeyStore.Record(ctx, journey.EventInput{Scope: "tenant-b", Kind: journey.KindPageViewed, UserID: alice})
	must(t, err)

	// Seed recovery consents + jobs + failure velocity rows in tenant-a (alice & bob) and tenant-b (alice).
	now := time.Now().UTC()
	_, err = recoveryStore.SetConsent(ctx, recovery.ConsentInput{Scope: "tenant-a", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true})
	must(t, err)
	_, err = recoveryStore.SetConsent(ctx, recovery.ConsentInput{Scope: "tenant-a", UserID: bob, Channel: recovery.ConsentEmail, OptedIn: true})
	must(t, err)
	_, err = recoveryStore.SetConsent(ctx, recovery.ConsentInput{Scope: "tenant-b", UserID: alice, Channel: recovery.ConsentEmail, OptedIn: true})
	must(t, err)
	_, _, err = recoveryStore.Schedule(ctx, recovery.ScheduleInput{
		Scope: "tenant-a", UserID: alice, RuleKind: recovery.RuleFailedFirstPayment,
		DedupeKey: "erase-alice-a", DueAt: now.Add(time.Hour),
		DeclineCause: "customer", DeclineReason: "insufficient_funds", Livemode: true,
	})
	must(t, err)
	_, _, err = recoveryStore.Schedule(ctx, recovery.ScheduleInput{
		Scope: "tenant-a", UserID: bob, RuleKind: recovery.RuleAbandonedCheckout,
		DedupeKey: "erase-bob-a", DueAt: now.Add(time.Hour), Livemode: true,
	})
	must(t, err)
	_, _, err = recoveryStore.Schedule(ctx, recovery.ScheduleInput{
		Scope: "tenant-b", UserID: alice, RuleKind: recovery.RuleAbandonedCheckout,
		DedupeKey: "erase-alice-b", DueAt: now.Add(time.Hour), Livemode: true,
	})
	must(t, err)

	// 1. Rolled-back Inbox.EraseUserTx leaves all 5 stores untouched.
	tx, err := pool.Begin(ctx)
	must(t, err)
	must(t, s.inbox.EraseUserTx(ctx, tx, "tenant-a", strings.ToUpper(alice)))
	must(t, tx.Rollback(ctx))

	tl, err := journeyStore.Timeline(ctx, journey.TimelineParams{Scope: "tenant-a", UserID: alice})
	must(t, err)
	if len(tl) != 1 {
		t.Fatalf("rolled-back EraseUserTx deleted journey timeline: %+v", tl)
	}
	rJobs, err := recoveryStore.ListUserJobs(ctx, "tenant-a", alice, 10)
	must(t, err)
	if len(rJobs) != 1 {
		t.Fatalf("rolled-back EraseUserTx deleted recovery jobs: %+v", rJobs)
	}

	// 2. Committed Inbox.EraseUserTx atomically erases alice in tenant-a across all 5 stores!
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return s.inbox.EraseUserTx(ctx, tx, "tenant-a", strings.ToUpper(alice))
	}))

	// Verify alice in tenant-a is erased across notify, outbox, journey, and recovery.
	if got := s.list("alice-a", "").Items; len(got) != 0 {
		t.Fatalf("alice-a inbox survived erasure: %+v", got)
	}
	outA, err := out.ForScope("tenant-a")
	must(t, err)
	if recs, err := outA.List(ctx, outbox.ListOptions{UserID: alice}); err != nil || len(recs) != 0 {
		t.Fatalf("alice-a outbox survived erasure: recs=%+v err=%v", recs, err)
	}
	if tl, err := journeyStore.Timeline(ctx, journey.TimelineParams{Scope: "tenant-a", UserID: alice}); err != nil || len(tl) != 0 {
		t.Fatalf("alice-a journey survived erasure: %+v err=%v", tl, err)
	}
	if rJobs, err := recoveryStore.ListUserJobs(ctx, "tenant-a", alice, 10); err != nil || len(rJobs) != 0 {
		t.Fatalf("alice-a recovery jobs survived erasure: %+v err=%v", rJobs, err)
	}
	if has, err := recoveryStore.HasConsent(ctx, "tenant-a", alice, recovery.ConsentEmail); err != nil || has {
		t.Fatalf("alice-a recovery consent survived erasure: has=%v err=%v", has, err)
	}

	// Verify bob in tenant-a and alice in tenant-b remain completely intact!
	if got := s.list("bob-a", "").Items; len(got) != 1 {
		t.Fatalf("bob-a inbox was touched: %+v", got)
	}
	if tl, err := journeyStore.Timeline(ctx, journey.TimelineParams{Scope: "tenant-a", UserID: bob}); err != nil || len(tl) != 1 {
		t.Fatalf("bob-a journey was touched: %+v err=%v", tl, err)
	}
	if rJobs, err := recoveryStore.ListUserJobs(ctx, "tenant-a", bob, 10); err != nil || len(rJobs) != 1 {
		t.Fatalf("bob-a recovery jobs were touched: %+v err=%v", rJobs, err)
	}
	if got := s.list("alice-b", "").Items; len(got) != 1 {
		t.Fatalf("alice-b inbox was touched: %+v", got)
	}
	if tl, err := journeyStore.Timeline(ctx, journey.TimelineParams{Scope: "tenant-b", UserID: alice}); err != nil || len(tl) != 1 {
		t.Fatalf("alice-b journey was touched: %+v err=%v", tl, err)
	}
	if rJobs, err := recoveryStore.ListUserJobs(ctx, "tenant-b", alice, 10); err != nil || len(rJobs) != 1 {
		t.Fatalf("alice-b recovery jobs were touched: %+v err=%v", rJobs, err)
	}
	if has, err := recoveryStore.HasConsent(ctx, "tenant-b", alice, recovery.ConsentEmail); err != nil || !has {
		t.Fatalf("alice-b recovery consent was touched: has=%v err=%v", has, err)
	}
}
