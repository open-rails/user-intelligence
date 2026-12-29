package inbox_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/outbox"
)

func directEmailPool(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL direct email tests")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	must(t, err)
	t.Cleanup(pool.Close)
	schema := "crm_direct_" + strings.ToLower(rand.Text())
	dropAfter(t, pool, schema)
	return pool, schema
}

func TestDirectEmailEndToEndHoldWithdrawReleaseAndLivemode(t *testing.T) {
	ctx := t.Context()
	pool, schema := directEmailPool(t)

	srv := smtptest.Start(t, smtptest.Options{})
	transport, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mailSender, err := email.New(email.Config{
		Transport: transport,
		Brand:     email.Brand{Name: "Shop"},
		Brands: map[string]email.Brand{
			"acme": {Name: "Acme"},
		},
	})
	must(t, err)

	contacts := message.ContactsFunc(func(_ context.Context, scope message.Scope, ids []string) (map[string]message.Recipient, error) {
		out := map[string]message.Recipient{}
		if scope.Tenant != "merchant-1" {
			return out, nil
		}
		for _, id := range ids {
			if id == alice {
				out[id] = message.Recipient{UserID: alice, Name: "Alice", Email: "alice@example.com"}
			}
		}
		return out, nil
	})

	de, err := inbox.NewDirectEmail(inbox.DirectEmailConfig{
		Pool:         pool,
		Schema:       schema,
		Scope:        "merchant-1",
		System:       "openrails",
		Email:        mailSender,
		Contacts:     contacts,
		DeliveryMode: outbox.DeliveryModeHold,
		BrandFrom: map[string]message.Address{
			"acme": {Name: "Acme Billing", Email: "billing@acme.example"},
		},
		Greeting: func(name, _ string) string { return "Hi " + name + "," },
	})
	must(t, err)
	must(t, de.Migrate(ctx))
	must(t, de.Validate(ctx))

	pub, err := de.Publisher("merchant-1")
	must(t, err)
	if de.Inbox() == nil || de.Outbox() == nil {
		t.Fatal("DirectEmail accessors returned nil")
	}

	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

	// 1. Publish live notice in DeliveryModeHold -> held in outbox, Process sends 0.
	must(t, pub.Publish(ctx, []hnotify.Publication{{
		RecipientID: alice,
		ID:          "inv:1",
		Sequence:    next(),
		Kind:        "openrails.payment_failed",
		Data:        json.RawMessage(`{"title":"Payment failed","body":"Please update your card.","brand":"acme"}`),
		CreatedAt:   now,
	}}))
	claimed, err := de.Process(ctx)
	must(t, err)
	if claimed != 0 || len(srv.Messages()) != 0 {
		t.Fatalf("Process in hold mode: claimed=%d sent=%d, want 0 and 0", claimed, len(srv.Messages()))
	}
	held, err := de.Outbox().ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(held.Items) != 1 {
		t.Fatalf("held count = %d, want 1", len(held.Items))
	}

	// 2. Withdraw cancels the held outbox row cleanly.
	must(t, pub.Withdraw(ctx, []hnotify.Withdrawal{{
		RecipientID: alice,
		ID:          "inv:1",
		Sequence:    next(),
	}}))
	held, err = de.Outbox().ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(held.Items) != 0 {
		t.Fatalf("held count after Withdraw = %d, want 0", len(held.Items))
	}

	// 3. Publish with livemode=false creates NO outbox row and sends nothing.
	must(t, pub.Publish(ctx, []hnotify.Publication{{
		RecipientID: alice,
		ID:          "inv:test",
		Sequence:    next(),
		Kind:        "openrails.receipt",
		Data:        json.RawMessage(`{"title":"Test receipt","body":"Sandbox","livemode":false}`),
		CreatedAt:   now,
	}}))
	allPage, err := de.Outbox().ListDeliveries(ctx, outbox.ListDeliveriesOptions{})
	must(t, err)
	if len(allPage.Items) != 0 {
		t.Fatalf("livemode=false created outbox rows: %+v", allPage.Items)
	}

	must(t, pub.Publish(ctx, []hnotify.Publication{{
		RecipientID: alice,
		ID:          "inv:retry",
		Sequence:    next(),
		Kind:        "openrails.payment_failed",
		Data:        json.RawMessage(`{"title":"Payment retry failed","email_eligible":false}`),
		CreatedAt:   now,
	}}))
	allPage, err = de.Outbox().ListDeliveries(ctx, outbox.ListDeliveriesOptions{})
	must(t, err)
	if len(allPage.Items) != 0 {
		t.Fatalf("email_eligible=false created outbox rows: %+v", allPage.Items)
	}

	// 4. New live Publish -> Release -> Process sends email with greeting & brand-from.
	must(t, pub.Publish(ctx, []hnotify.Publication{{
		RecipientID: alice,
		ID:          "inv:2",
		Sequence:    next(),
		Kind:        "openrails.receipt",
		Data:        json.RawMessage(`{"title":"Receipt #2","body":"Thanks for your order.","brand":"acme"}`),
		CreatedAt:   now,
	}}))
	held, err = de.Outbox().ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(held.Items) != 1 {
		t.Fatalf("held count for inv:2 = %d, want 1", len(held.Items))
	}
	released, err := de.Outbox().Release(ctx, "merchant-1", []string{held.Items[0].ID})
	must(t, err)
	if released != 1 {
		t.Fatalf("Release = %d, want 1", released)
	}
	claimed, err = de.Process(ctx)
	must(t, err)
	if claimed != 1 || len(srv.Messages()) != 1 {
		t.Fatalf("after Release Process: claimed=%d sent=%d, want 1 and 1", claimed, len(srv.Messages()))
	}
	sentMail := srv.Messages()[0]
	if !strings.Contains(string(sentMail.Raw), "Hi Alice,") {
		t.Fatalf("sent email missing greeting: %s", sentMail.Raw)
	}
	if !strings.Contains(string(sentMail.Raw), "billing@acme.example") {
		t.Fatalf("sent email missing brand From address: %s", sentMail.Raw)
	}
}

func TestDirectEmailMultiScopeDeliveryModeOf(t *testing.T) {
	ctx := t.Context()
	pool, schema := directEmailPool(t)

	srv := smtptest.Start(t, smtptest.Options{})
	transport, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mailSender, err := email.New(email.Config{Transport: transport, Brand: email.Brand{Name: "Shop"}})
	must(t, err)

	contacts := message.ContactsFunc(func(_ context.Context, scope message.Scope, ids []string) (map[string]message.Recipient, error) {
		out := map[string]message.Recipient{}
		for _, id := range ids {
			if id == alice {
				out[id] = message.Recipient{UserID: alice, Email: "alice@" + scope.Tenant + ".example"}
			}
		}
		return out, nil
	})

	de, err := inbox.NewDirectEmail(inbox.DirectEmailConfig{
		Pool:     pool,
		Schema:   schema,
		Email:    mailSender,
		Contacts: contacts,
		DeliveryModeOf: func(_ context.Context, scope string) (outbox.DeliveryMode, error) {
			if scope == "merchant-readonly" {
				return outbox.DeliveryModeHold, nil
			}
			return outbox.DeliveryModeLive, nil
		},
	})
	must(t, err)
	must(t, de.Migrate(ctx))

	roPub, err := de.Publisher("merchant-readonly")
	must(t, err)
	livePub, err := de.Publisher("merchant-live")
	must(t, err)

	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	pub := hnotify.Publication{
		RecipientID: alice,
		ID:          "order:1",
		Sequence:    next(),
		Kind:        "openrails.receipt",
		Data:        json.RawMessage(`{"title":"Order receipt","body":"Paid."}`),
		CreatedAt:   now,
	}
	must(t, roPub.Publish(ctx, []hnotify.Publication{pub}))
	must(t, livePub.Publish(ctx, []hnotify.Publication{pub}))

	claimed, err := de.Process(ctx)
	must(t, err)
	if claimed != 1 || len(srv.Messages()) != 1 {
		t.Fatalf("multi-scope Process: claimed=%d sent=%d, want 1 and 1", claimed, len(srv.Messages()))
	}
	if got := srv.Messages()[0].To; len(got) != 1 || got[0] != "alice@merchant-live.example" {
		t.Fatalf("sent recipient = %v, want alice@merchant-live.example", got)
	}

	roOut, err := de.Outbox().ForScope("merchant-readonly")
	must(t, err)
	roHeld, err := roOut.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(roHeld.Items) != 1 || roHeld.Items[0].Address != "alice@merchant-readonly.example" {
		t.Fatalf("readonly held items = %+v", roHeld.Items)
	}
}

func TestDirectEmailRetainForeverAndHyphenatedCategory(t *testing.T) {
	ctx := t.Context()
	pool, schema := directEmailPool(t)

	srv := smtptest.Start(t, smtptest.Options{})
	transport, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <support@shop.example>"})
	must(t, err)
	mailSender, err := email.New(email.Config{Transport: transport, Brand: email.Brand{Name: "Shop"}})
	must(t, err)

	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, ids []string) (map[string]message.Recipient, error) {
		out := map[string]message.Recipient{}
		for _, id := range ids {
			if id == alice {
				out[id] = message.Recipient{UserID: alice, Name: "Alice", Email: "alice@example.com"}
			}
		}
		return out, nil
	})

	now := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	de, err := inbox.NewDirectEmail(inbox.DirectEmailConfig{
		Pool:          pool,
		Schema:        schema,
		Scope:         "merchant-1",
		System:        "openrails",
		Email:         mailSender,
		Contacts:      contacts,
		Retain:        5 * time.Second,
		RetainForever: true,
		Now:           func() time.Time { return now },
	})
	must(t, err)
	must(t, de.Migrate(ctx))
	must(t, de.Validate(ctx))

	pub, err := de.Publisher("merchant-1")
	must(t, err)
	must(t, pub.Publish(ctx, []hnotify.Publication{{
		RecipientID: alice,
		ID:          "incident:1",
		Sequence:    next(),
		Kind:        "security-notice-2026-01",
		Data:        json.RawMessage(`{"title":"Security notice","body":"Please update your password."}`),
		CreatedAt:   now,
	}}))

	claimed, err := de.Process(ctx)
	must(t, err)
	if claimed != 1 || len(srv.Messages()) != 1 {
		t.Fatalf("claimed=%d sent=%d, want 1 and 1", claimed, len(srv.Messages()))
	}

	// Advance clock far past Retain; RetainForever: true keeps the record.
	now = now.Add(365 * 24 * time.Hour)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- de.Run(runCtx) }()
	time.Sleep(150 * time.Millisecond)
	stop()
	<-done

	page, err := de.Outbox().ListDeliveries(ctx, outbox.ListDeliveriesOptions{
		UserID:   alice,
		Category: "security-notice-2026-01",
	})
	must(t, err)
	if len(page.Items) != 1 || page.Items[0].Status != outbox.StatusSent {
		t.Fatalf("RetainForever DirectEmail deliveries = %+v", page.Items)
	}
}
