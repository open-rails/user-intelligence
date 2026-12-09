package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/open-rails/helpers/message"
)

func TestValidDiscordUserIDAndFormatting(t *testing.T) {
	for _, valid := range []string{
		"12345678901234567",
		"123456789012345678",
		" 9876543210987654321098 ",
	} {
		if !ValidDiscordUserID(valid) {
			t.Errorf("ValidDiscordUserID(%q) = false, want true", valid)
		}
	}
	for _, invalid := range []string{
		"",
		"1234567890123456",        // 16 digits (too short)
		"12345678901234567890123", // 23 digits (too long)
		"1234567890123456a",       // non-digit
		"alice#1234",
		"+14155550100",
	} {
		if ValidDiscordUserID(invalid) {
			t.Errorf("ValidDiscordUserID(%q) = true, want false", invalid)
		}
	}

	rendered := FormatDiscordDM(message.Message{
		Title: "New Release",
		Body:  "Chapter 42 is live.",
		Fields: []message.Field{
			{Key: "series", Label: "Series", Value: "Mecha Dawn"},
			{Key: "internal", Value: "hidden", Type: message.FieldData},
		},
		Link: &message.Link{Label: "Read now", URL: "https://example.com/ch/42"},
	})
	for _, want := range []string{"**New Release**", "Chapter 42 is live.", "Series: Mecha Dawn", "Read now: https://example.com/ch/42"} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("FormatDiscordDM missing %q:\n%s", want, rendered)
		}
	}
	if strings.Contains(rendered, "hidden") {
		t.Fatalf("FormatDiscordDM leaked FieldData value:\n%s", rendered)
	}
}

func TestNewDiscordDMSenderValidation(t *testing.T) {
	var sent []DiscordDMMessage
	stub := stubDiscordTransport{
		send: func(_ context.Context, msg DiscordDMMessage) error {
			sent = append(sent, msg)
			return nil
		},
	}
	sender, err := NewDiscordDMSender(stub)
	if err != nil {
		t.Fatalf("NewDiscordDMSender: %v", err)
	}

	// Missing Discord user ID -> ErrNoAddress.
	err = sender.Send(t.Context(), message.Message{Category: "openrails.drop", Title: "Drop"})
	if !errors.Is(err, message.ErrNoAddress) {
		t.Fatalf("missing snowflake err = %v, want ErrNoAddress", err)
	}

	// Invalid snowflake -> ErrInvalidDiscordUserID without leaking raw value.
	bad := "not-a-snowflake-999"
	err = sender.Send(t.Context(), WithDiscordUserID(message.Message{Category: "openrails.drop", Title: "Drop"}, bad))
	if !errors.Is(err, ErrInvalidDiscordUserID) {
		t.Fatalf("bad snowflake err = %v, want ErrInvalidDiscordUserID", err)
	}
	if strings.Contains(err.Error(), bad) {
		t.Fatalf("ErrInvalidDiscordUserID leaked input: %q", err.Error())
	}

	// Message exceeding 2000 Unicode runes -> ErrDiscordDMTooLong.
	tooLong := strings.Repeat("あ", 2001)
	err = sender.Send(t.Context(), WithDiscordUserID(message.Message{
		Category: "openrails.drop",
		Title:    "Drop",
		Body:     tooLong,
	}, "123456789012345678"))
	if !errors.Is(err, ErrDiscordDMTooLong) {
		t.Fatalf("too long err = %v, want ErrDiscordDMTooLong", err)
	}

	// Exact 2000 runes (using CJK multi-byte UTF-8) succeeds.
	// "**A**\n\n" is 7 runes, so 1993 CJK runes brings total to exact 2000 runes.
	exact2000 := strings.Repeat("あ", 1993)
	err = sender.Send(t.Context(), WithDiscordUserID(message.Message{
		Category: "openrails.drop",
		Title:    "A",
		Body:     exact2000,
	}, "123456789012345678"))
	if err != nil {
		t.Fatalf("exact 2000 runes failed: %v", err)
	}
	if len(sent) != 1 || sent[0].To != "123456789012345678" {
		t.Fatalf("unexpected sent messages: %+v", sent)
	}
}

func TestDiscordBotSenderHTTP(t *testing.T) {
	const (
		botToken      = "test_discord_bot_secret_token"
		aliceSnowflake = "123456789012345678"
		bobSnowflake   = "234567890123456789"
		carolSnowflake = "345678901234567890"
		daveSnowflake  = "456789012345678901"
	)

	var (
		openCalls atomic.Int32
		sendCalls atomic.Int32
		failNext404 atomic.Bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bot "+botToken {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"401: Unauthorized","code":0}`))
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/users/@me":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"999999999999999999","username":"ui-bot"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/users/@me/channels":
			openCalls.Add(1)
			var req struct {
				RecipientID string `json:"recipient_id"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			w.Header().Set("Content-Type", "application/json")
			switch req.RecipientID {
			case aliceSnowflake:
				_, _ = w.Write([]byte(`{"id":"dm_chan_alice"}`))
			case bobSnowflake:
				_, _ = w.Write([]byte(`{"id":"dm_chan_bob"}`))
			case carolSnowflake:
				_, _ = w.Write([]byte(`{"id":"dm_chan_carol"}`))
			case daveSnowflake:
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"code":10013,"message":"Unknown User"}`))
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		case r.Method == http.MethodPost && r.URL.Path == "/channels/dm_chan_alice/messages":
			sendCalls.Add(1)
			if failNext404.Swap(false) {
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"code":10003,"message":"Unknown Channel"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"msg_1"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/channels/dm_chan_bob/messages":
			sendCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":50007,"message":"Cannot send messages to this user"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/channels/dm_chan_carol/messages":
			sendCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Retry-After", "2.5")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"message":"You are being rate limited.","retry_after":2.5}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	bot, err := NewDiscordBotSender(botToken, WithDiscordAPIBaseURL(srv.URL), WithDiscordDMCacheSize(2))
	if err != nil {
		t.Fatalf("NewDiscordBotSender: %v", err)
	}

	// 1. CheckHealth -> GET /users/@me.
	if err := bot.CheckHealth(t.Context()); err != nil {
		t.Fatalf("CheckHealth: %v", err)
	}

	// 2. Two sends to Alice hit /users/@me/channels only ONCE (DM channel cached).
	if err := bot.Send(t.Context(), DiscordDMMessage{To: aliceSnowflake, Content: "Hello 1"}); err != nil {
		t.Fatalf("Send Alice 1: %v", err)
	}
	if err := bot.Send(t.Context(), DiscordDMMessage{To: aliceSnowflake, Content: "Hello 2"}); err != nil {
		t.Fatalf("Send Alice 2: %v", err)
	}
	if openCalls.Load() != 1 {
		t.Fatalf("open DM channel calls = %d, want 1 (cached)", openCalls.Load())
	}

	// 3. Cached channel 404 evicts and re-opens once automatically.
	failNext404.Store(true)
	if err := bot.Send(t.Context(), DiscordDMMessage{To: aliceSnowflake, Content: "Hello 3"}); err != nil {
		t.Fatalf("Send Alice after 404 re-open: %v", err)
	}
	if openCalls.Load() != 2 {
		t.Fatalf("open DM channel calls after 404 = %d, want 2", openCalls.Load())
	}

	// 4. HTTP 403 {"code":50007} maps to ErrDiscordDMClosed.
	err = bot.Send(t.Context(), DiscordDMMessage{To: bobSnowflake, Content: "Hi Bob"})
	if !errors.Is(err, ErrDiscordDMClosed) {
		t.Fatalf("Send Bob (50007) err = %v, want ErrDiscordDMClosed", err)
	}
	if strings.Contains(err.Error(), bobSnowflake) || strings.Contains(err.Error(), botToken) {
		t.Fatalf("50007 error leaked PII or token: %q", err.Error())
	}

	// 5. HTTP 429 Retry-After returns a transient (non-permanent, non-50007) error.
	err = bot.Send(t.Context(), DiscordDMMessage{To: carolSnowflake, Content: "Hi Carol"})
	if err == nil {
		t.Fatal("Send Carol (429): expected error")
	}
	if errors.Is(err, ErrDiscordDMClosed) || isPermanentError(err) {
		t.Fatalf("429 should be transient retryable error, got: %v", err)
	}
	if !strings.Contains(err.Error(), "429") || !strings.Contains(err.Error(), "2.5") {
		t.Fatalf("429 error missing rate-limit details: %q", err.Error())
	}

	// 6. Unknown user 10013 returns permanent refusal without leaking snowflake.
	err = bot.Send(t.Context(), DiscordDMMessage{To: daveSnowflake, Content: "Hi Dave"})
	if !message.IsRefused(err) {
		t.Fatalf("Send Dave (10013) err = %v, want message.Refused", err)
	}
	if strings.Contains(err.Error(), daveSnowflake) {
		t.Fatalf("10013 error leaked snowflake: %q", err.Error())
	}

	// 7. Bad token CheckHealth fails without leaking the token.
	badBot, err := NewDiscordBotSender("wrong_secret_token", WithDiscordAPIBaseURL(srv.URL))
	if err != nil {
		t.Fatalf("NewDiscordBotSender bad token: %v", err)
	}
	if err := badBot.CheckHealth(t.Context()); err == nil {
		t.Fatal("CheckHealth with bad token: expected error")
	} else if strings.Contains(err.Error(), "wrong_secret_token") {
		t.Fatalf("CheckHealth leaked bot token: %q", err.Error())
	}
}

func TestSnowflakeRedactionInErrorSanitizer(t *testing.T) {
	raw := "discord refused user 123456789012345678 with status 403 code 50007"
	got := sanitizeErrorText(raw)
	if strings.Contains(got, "123456789012345678") {
		t.Fatalf("sanitizeErrorText leaked Discord snowflake: %q", got)
	}
	if !strings.Contains(got, "[redacted-id]") || !strings.Contains(got, "403") || !strings.Contains(got, "50007") {
		t.Fatalf("sanitizeErrorText corrupted non-snowflake status/code: %q", got)
	}

	if out := outcome(ErrDiscordDMClosed); out != ReasonDiscordDMClosed {
		t.Fatalf("outcome(ErrDiscordDMClosed) = %q, want %q", out, ReasonDiscordDMClosed)
	}
}

type stubDiscordTransport struct {
	send   func(context.Context, DiscordDMMessage) error
	health func(context.Context) error
}

func (s stubDiscordTransport) Send(ctx context.Context, msg DiscordDMMessage) error {
	if s.send != nil {
		return s.send(ctx, msg)
	}
	return nil
}

func (s stubDiscordTransport) CheckHealth(ctx context.Context) error {
	if s.health != nil {
		return s.health(ctx)
	}
	return nil
}
