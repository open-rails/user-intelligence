package outbox_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
)

func TestHashDestinationNormalizationAndIsolation(t *testing.T) {
	// Email normalization: trim + lowercase produce identical 32-byte digest.
	h1 := outbox.HashDestination("site-a", outbox.ChannelEmail, "  Alice@Example.COM ")
	h2 := outbox.HashDestination("site-a", outbox.ChannelEmail, "alice@example.com")
	if len(h1) != 32 || !bytes.Equal(h1, h2) {
		t.Fatalf("email hashes did not normalize identically: len=%d equal=%v", len(h1), bytes.Equal(h1, h2))
	}

	// Scope and channel isolation produce distinct digests.
	hOtherScope := outbox.HashDestination("site-b", outbox.ChannelEmail, "alice@example.com")
	if bytes.Equal(h1, hOtherScope) {
		t.Fatal("different scopes collided in HashDestination")
	}
	hOtherChannel := outbox.HashDestination("site-a", outbox.ChannelSMS, "alice@example.com")
	if bytes.Equal(h1, hOtherChannel) {
		t.Fatal("different channels collided in HashDestination")
	}

	// Phone and Discord snowflake hashing.
	hp := outbox.HashDestination("site-a", outbox.ChannelSMS, " +14155550100 ")
	hd := outbox.HashDestination("site-a", outbox.ChannelDiscordDM, " 123456789012345678 ")
	if len(hp) != 32 || len(hd) != 32 || bytes.Equal(hp, hd) {
		t.Fatalf("unexpected phone/discord hashes: len(hp)=%d len(hd)=%d", len(hp), len(hd))
	}

	// Empty inputs return nil.
	if h := outbox.HashDestination("", outbox.ChannelEmail, "a@b.com"); h != nil {
		t.Fatalf("empty scope returned non-nil hash: %x", h)
	}
	if h := outbox.HashDestination("site-a", outbox.ChannelEmail, "   "); h != nil {
		t.Fatalf("empty raw returned non-nil hash: %x", h)
	}
}

func TestSuppressionEnforcementMatrix(t *testing.T) {
	allReasons := []string{
		outbox.ReasonUnsubscribe,
		outbox.ReasonHardBounce,
		outbox.ReasonSpamComplaint,
		outbox.ReasonSMSStop,
		outbox.ReasonDiscordDMClosed,
		outbox.ReasonManual,
	}

	// 1. transactional + sensitive=true (OTP / password reset): ONLY blocked by discord_dm_closed.
	for _, r := range allReasons {
		got := outbox.SuppressionBlocks(outbox.ClassificationTransactional, true, r)
		want := r == outbox.ReasonDiscordDMClosed
		if got != want {
			t.Errorf("SuppressionBlocks(transactional, sensitive=true, %q) = %v, want %v", r, got, want)
		}
	}

	// 2. transactional + sensitive=false: blocked by hard_bounce, spam_complaint, discord_dm_closed;
	// bypasses unsubscribe, sms_stop, manual.
	for _, r := range allReasons {
		got := outbox.SuppressionBlocks(outbox.ClassificationTransactional, false, r)
		want := r == outbox.ReasonHardBounce || r == outbox.ReasonSpamComplaint || r == outbox.ReasonDiscordDMClosed
		if got != want {
			t.Errorf("SuppressionBlocks(transactional, sensitive=false, %q) = %v, want %v", r, got, want)
		}
	}

	// 3. marketing & outreach: blocked by ALL active suppression reasons.
	for _, cls := range []string{outbox.ClassificationMarketing, outbox.ClassificationOutreach} {
		for _, r := range allReasons {
			if !outbox.SuppressionBlocks(cls, false, r) {
				t.Errorf("SuppressionBlocks(%q, false, %q) = false, want true", cls, r)
			}
		}
	}
}

// Postgres integration test: worker auto-suppresses Discord 50007 without
// poisoning remaining messages in the same batch, and enforces the suppression
// matrix + profile opt-in consent.
func TestPostgresWorkerDiscord50007AutoSuppressionAndBatchIsolation(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, profilespg.Migrate(ctx, pool, schema))

	const (
		closedSnowflake  = "111111111111111111"
		healthySnowflake = "222222222222222222"
	)

	var (
		closedSendAttempts  atomic.Int32
		healthySendAttempts atomic.Int32
	)
	discordAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/users/@me/channels":
			var req struct {
				RecipientID string `json:"recipient_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			if req.RecipientID == closedSnowflake {
				_, _ = w.Write([]byte(`{"id":"chan_closed"}`))
			} else {
				_, _ = w.Write([]byte(`{"id":"chan_healthy"}`))
			}
		case r.Method == http.MethodPost && r.URL.Path == "/channels/chan_closed/messages":
			closedSendAttempts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":50007,"message":"Cannot send messages to this user"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/channels/chan_healthy/messages":
			healthySendAttempts.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"msg_ok"}`))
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
		Now:             func() time.Time { return time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC) },
	})
	must(t, err)

	// Opt both bob (closed DM) and carol (healthy DM) into Discord DMs.
	_, err = profStore.SetConsent(ctx, "site", bob, profiles.Consent{DiscordDM: true})
	must(t, err)
	_, err = profStore.SetConsent(ctx, "site", carol, profiles.Consent{DiscordDM: true})
	must(t, err)

	dm := out.DiscordDM()
	must(t, dm.Send(ctx, outbox.WithClassification(outbox.WithDiscordUserID(message.Message{
		ID:       "dm:bob:1",
		To:       message.Recipient{UserID: bob},
		Category: "openrails.drop",
		Title:    "New Drop",
		Body:     "Check it out.",
	}, closedSnowflake), outbox.ClassificationMarketing)))
	must(t, dm.Send(ctx, outbox.WithClassification(outbox.WithDiscordUserID(message.Message{
		ID:       "dm:carol:1",
		To:       message.Recipient{UserID: carol},
		Category: "openrails.drop",
		Title:    "New Drop",
		Body:     "Check it out.",
	}, healthySnowflake), outbox.ClassificationMarketing)))

	// Single Process pass handles BOTH rows: Bob auto-suppresses on 50007 while
	// Carol delivers cleanly in the same batch!
	claimed, err := out.Process(ctx)
	must(t, err)
	if claimed != 2 {
		t.Fatalf("claimed = %d, want 2", claimed)
	}
	if closedSendAttempts.Load() != 1 || healthySendAttempts.Load() != 1 {
		t.Fatalf("attempts closed=%d healthy=%d, want 1 and 1", closedSendAttempts.Load(), healthySendAttempts.Load())
	}

	bobRecs, err := out.List(ctx, outbox.ListOptions{UserID: bob})
	must(t, err)
	if len(bobRecs) != 1 || bobRecs[0].Status != outbox.StatusSuppressed || bobRecs[0].Error != outbox.ReasonDiscordDMClosed {
		t.Fatalf("unexpected bob record after 50007: %+v", bobRecs)
	}
	if strings.Contains(bobRecs[0].Error, closedSnowflake) {
		t.Fatalf("outbox.error leaked raw Discord snowflake: %q", bobRecs[0].Error)
	}

	carolRecs, err := out.List(ctx, outbox.ListOptions{UserID: carol})
	must(t, err)
	if len(carolRecs) != 1 || carolRecs[0].Status != outbox.StatusSent {
		t.Fatalf("carol record was poisoned by bob's 50007: %+v", carolRecs)
	}

	// Verify active discord_dm_closed suppression row exists for Bob.
	sups, err := out.ListSuppressions(ctx, "site", outbox.ListSuppressionsOptions{Channel: outbox.ChannelDiscordDM, UserID: bob})
	must(t, err)
	if len(sups) != 1 || sups[0].Reason != outbox.ReasonDiscordDMClosed || sups[0].DestinationHash == "" {
		t.Fatalf("expected active discord_dm_closed suppression for bob, got %+v", sups)
	}

	// Subsequent send to Bob is settled as suppressed pre-send without hitting Discord API again.
	must(t, dm.Send(ctx, outbox.WithDiscordUserID(message.Message{
		ID:       "dm:bob:2",
		To:       message.Recipient{UserID: bob},
		Category: "openrails.receipt",
		Title:    "Receipt",
		Body:     "Thanks.",
	}, closedSnowflake)))
	claimed, err = out.Process(ctx)
	must(t, err)
	if claimed != 1 {
		t.Fatalf("claimed 2nd bob send = %d, want 1", claimed)
	}
	if closedSendAttempts.Load() != 1 {
		t.Fatalf("Discord API was called again for suppressed recipient: calls=%d", closedSendAttempts.Load())
	}

	// Sensitive transactional DM is ALSO blocked by discord_dm_closed.
	err = dm.Send(ctx, outbox.WithDiscordUserID(message.Message{
		ID:        "dm:bob:otp",
		To:        message.Recipient{UserID: bob},
		Category:  "authkit.otp",
		Title:     "Your code",
		Body:      "123456",
		Sensitive: true,
	}, closedSnowflake))
	if err == nil || closedSendAttempts.Load() != 1 {
		t.Fatalf("sensitive DM to closed recipient should be suppressed without API call: err=%v calls=%d", err, closedSendAttempts.Load())
	}

	// Lifting suppression restores delivery.
	lifted, err := out.LiftSuppression(ctx, "site", outbox.ChannelDiscordDM, bob, closedSnowflake, outbox.ReasonDiscordDMClosed)
	must(t, err)
	if lifted != 1 {
		t.Fatalf("lifted = %d, want 1", lifted)
	}
	sup, _, err := out.IsSuppressed(ctx, "site", outbox.ChannelDiscordDM, outbox.ClassificationMarketing, false, bob, closedSnowflake)
	must(t, err)
	if sup {
		t.Fatal("expected bob to be unsuppressed after LiftSuppression")
	}

	// EraseUser removes suppressions too.
	must(t, out.Suppress(ctx, "site", outbox.ChannelDiscordDM, bob, closedSnowflake, outbox.ReasonManual, "test"))
	must(t, out.EraseUser(ctx, bob))
	supsAfter, err := out.ListSuppressions(ctx, "site", outbox.ListSuppressionsOptions{UserID: bob, IncludeLifted: true})
	must(t, err)
	if len(supsAfter) != 0 {
		t.Fatalf("expected 0 suppression rows after EraseUser, got %+v", supsAfter)
	}
}
