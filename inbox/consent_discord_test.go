package inbox_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
)

// TestUnsubscribeAtomicFixesSplitBrainAndCancelsQueued verifies that
// POST /unsubscribe/{token} atomically clears notification_recipients.marketing,
// revokes profiles.consent_email_marketing, inserts an active unsubscribe
// suppression, cancels queued marketing outbox rows while leaving queued
// transactional email rows deliverable, and honors IgnoreStaleAfterOptIn
// against GREATEST(marketing_set_at, profiles.consented_at).
func TestUnsubscribeAtomicFixesSplitBrainAndCancelsQueued(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	must(t, profilespg.Migrate(ctx, pool, schema))

	srv := smtptest.Start(t, smtptest.Options{})
	smtpClient, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mailSender, err := email.New(email.Config{Transport: smtpClient, Brand: email.Brand{Name: "Shop"}})
	must(t, err)

	profStore, err := profilespg.New(pool, profilespg.Config{Schema: schema})
	must(t, err)
	out, err := outbox.New(outbox.Config{
		Pool:     pool,
		Schema:   schema,
		Scope:    "site",
		Email:    mailSender,
		Profiles: profStore,
	})
	must(t, err)

	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, users []string) (map[string]message.Recipient, error) {
		found := map[string]message.Recipient{}
		for _, u := range users {
			if u == bob {
				found[u] = message.Recipient{Email: "bob@example.com"}
			}
		}
		return found, nil
	})
	billing := inbox.Producer{
		Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant,
		Rules: map[string]inbox.Rule{
			paymentFailed: {Email: true},
			offer:         {Email: true, Marketing: true},
		},
	}
	s := mount(t, inbox.Config{
		Pool:      pool,
		Schema:    schema,
		Producers: []inbox.Producer{billing},
		Outbox:    out,
		Profiles:  profStore,
		Contacts:  contacts,
		Unsubscribe: &inbox.Unsubscribe{
			BaseURL:               unsubscribeAt,
			Secrets:               []string{webhook.NewSecret()},
			IgnoreStaleAfterOptIn: true,
		},
	}, map[string]inbox.Viewer{"bob": {Scope: "site", UserID: bob}})

	store, err := s.inbox.Store("site")
	must(t, err)
	must(t, store.SetMarketing(ctx, bob, true))
	_, err = profStore.SetConsent(ctx, "site", bob, profiles.Consent{EmailMarketing: true, ConsentSource: "signup"})
	must(t, err)

	pub := s.publisher("site", "billing")
	// Send first offer to grab a valid one-click unsubscribe link.
	publish(t, pub, offered(bob, "offer:1"))
	_, err = out.Process(ctx)
	must(t, err)
	link := strings.Trim(srv.Wait(t, 1, 5*time.Second)[0].Header.Get("List-Unsubscribe"), "<>")
	local := s.url + strings.TrimPrefix(link, unsubscribeAt)

	// Queue a 2nd marketing offer AND a transactional payment failure without running Process yet.
	publish(t, pub, offered(bob, "offer:queued"), failed(bob, "sub:tx:1"))

	// Trigger one-click unsubscribe POST.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, local, strings.NewReader(url.Values{"List-Unsubscribe": {"One-Click"}}.Encode()))
	must(t, err)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	s.do(req).want(t, http.StatusOK, "")

	// 1. notification_recipients.marketing is false.
	mc, err := store.Marketing(ctx, bob)
	must(t, err)
	if mc.OptedIn {
		t.Fatal("notification_recipients.marketing remained true after unsubscribe")
	}

	// 2. profiles.consent_email_marketing is false with consent_source='one_click_unsubscribe'.
	prof, err := profStore.Get(ctx, "site", bob)
	must(t, err)
	if prof.Consent.EmailMarketing || prof.Consent.ConsentSource != "one_click_unsubscribe" {
		t.Fatalf("profiles consent not revoked atomically: %+v", prof.Consent)
	}

	// 3. Active unsubscribe suppression exists in outbox.suppressions.
	sups, err := out.ListSuppressions(ctx, "site", outbox.ListSuppressionsOptions{Channel: outbox.ChannelEmail, UserID: bob})
	must(t, err)
	if len(sups) != 1 || sups[0].Reason != outbox.ReasonUnsubscribe {
		t.Fatalf("expected active unsubscribe suppression, got %+v", sups)
	}

	// 4. Queued marketing email was cancelled/suppressed while queued transactional email still delivers!
	claimed, err := out.Process(ctx)
	must(t, err)
	if claimed != 1 {
		t.Fatalf("claimed = %d, want 1 (only transactional email should remain queued)", claimed)
	}
	msgs := srv.Wait(t, 2, 5*time.Second)
	if msgs[1].Subject != "Your payment failed" {
		t.Fatalf("2nd email subject = %q, want transactional payment failed", msgs[1].Subject)
	}

	// 5. Re-opt-in via profiles.SetConsent advances profiles.consented_at so replaying
	// the stale unsubscribe link is ignored even if notification_recipients.marketing_set_at is older.
	time.Sleep(2 * time.Millisecond)
	_, err = profStore.SetConsent(ctx, "site", bob, profiles.Consent{EmailMarketing: true, ConsentSource: "reoptin"})
	must(t, err)
	req2, err := http.NewRequestWithContext(ctx, http.MethodPost, local, strings.NewReader(url.Values{"List-Unsubscribe": {"One-Click"}}.Encode()))
	must(t, err)
	req2.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	s.do(req2).want(t, http.StatusOK, "")

	profAfter, err := profStore.Get(ctx, "site", bob)
	must(t, err)
	if !profAfter.Consent.EmailMarketing {
		t.Fatal("stale unsubscribe link overrode newer profiles.consented_at re-opt-in")
	}
}

// TestInboxDiscordDMDeliveryAndChannelConsent verifies that inbox.Rule{DiscordDM: true}
// resolves the recipient's Discord snowflake from notification_recipients, enforces
// profiles.Consent.DiscordDM for marketing rules, and delivers via DiscordBotSender.
func TestInboxDiscordDMDeliveryAndChannelConsent(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	must(t, profilespg.Migrate(ctx, pool, schema))

	const aliceSnowflake = "123456789012345678"

	var (
		mu       sync.Mutex
		sentBody []string
	)
	discordAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/users/@me/channels":
			_, _ = w.Write([]byte(`{"id":"dm_alice"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/channels/dm_alice/messages":
			var req struct {
				Content string `json:"content"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			sentBody = append(sentBody, req.Content)
			mu.Unlock()
			_, _ = w.Write([]byte(`{"id":"msg_dm_1"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer discordAPI.Close()

	bot, err := outbox.NewDiscordBotSender("test-bot-token", outbox.WithDiscordAPIBaseURL(discordAPI.URL))
	must(t, err)
	profStore, err := profilespg.New(pool, profilespg.Config{Schema: schema})
	must(t, err)
	out, err := outbox.New(outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Scope:           "site",
		DiscordDMSender: bot,
		Profiles:        profStore,
	})
	must(t, err)

	prod := inbox.Producer{
		Name: "drops", Origin: notify.OriginScope{System: "contentkit", Scope: "site"},
		Visibility: notify.VisibilityTenant,
		Rules: map[string]inbox.Rule{
			"contentkit.drop": {DiscordDM: true, Marketing: true},
		},
	}
	s := mount(t, inbox.Config{
		Pool:      pool,
		Schema:    schema,
		Producers: []inbox.Producer{prod},
		Outbox:    out,
		Profiles:  profStore,
	}, map[string]inbox.Viewer{"alice": {Scope: "site", UserID: alice}})

	store, err := s.inbox.Store("site")
	must(t, err)
	must(t, store.SetDiscordUserID(ctx, alice, aliceSnowflake))

	pub := s.publisher("site", "drops")
	dropNotice := func(id string) hnotify.Publication {
		n := failed(alice, id)
		n.Kind = "contentkit.drop"
		n.Data = json.RawMessage(`{"title":"New Episode","body":"Episode 10 is out!"}`)
		return n
	}

	// 1. Without DiscordDM opt-in, marketing DM is skipped.
	publish(t, pub, dropNotice("drop:1"))
	claimed, err := out.Process(ctx)
	must(t, err)
	if claimed != 0 {
		t.Fatalf("claimed = %d without DiscordDM opt-in, want 0", claimed)
	}

	// 2. Opt in to DiscordDM -> DM queues and delivers to alice's linked snowflake.
	_, err = profStore.SetConsent(ctx, "site", alice, profiles.Consent{DiscordDM: true})
	must(t, err)
	publish(t, pub, dropNotice("drop:2"))
	claimed, err = out.Process(ctx)
	must(t, err)
	if claimed != 1 {
		t.Fatalf("claimed = %d after DiscordDM opt-in, want 1", claimed)
	}
	mu.Lock()
	gotBodies := append([]string(nil), sentBody...)
	mu.Unlock()
	if len(gotBodies) != 1 || !strings.Contains(gotBodies[0], "Episode 10 is out!") {
		t.Fatalf("unexpected Discord DM bodies: %+v", gotBodies)
	}
}
