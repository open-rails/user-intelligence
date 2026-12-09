package outbox_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"image/gif"
	"math"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	"github.com/open-rails/helpers/notify/webhook"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/inbox"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
)

const (
	bob   = "11111111-1111-4111-8111-111111111111"
	carol = "22222222-2222-4222-8222-222222222222"
	dave  = "33333333-3333-4333-8333-333333333333"
	eve   = "44444444-4444-4444-8444-444444444444"
)

func trackedMail(t *testing.T, opts smtptest.Options) (*smtptest.Server, *email.Sender) {
	t.Helper()
	srv := smtptest.Start(t, opts)
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <support@shop.example>"})
	must(t, err)
	sender, err := email.New(email.Config{
		Transport: outbox.WrapSMTPTransport(server),
		Brand:     email.Brand{Name: "Shop"},
	})
	must(t, err)
	return srv, sender
}

var (
	openPixelURLPattern = regexp.MustCompile(`https?://[^\s"'<>]+/t/o/[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.gif`)
	clickURLPattern     = regexp.MustCompile(`https?://[^\s"'<>]+/t/c/[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+`)
)

func TestTrackingConfigValidation(t *testing.T) {
	pool, schema := database(t)
	whsec := webhook.NewSecret()

	cases := []struct {
		name    string
		cfg     outbox.Config
		wantErr bool
	}{
		{
			name: "disabled",
			cfg:  outbox.Config{Pool: pool, Schema: schema, Scope: "site"},
		},
		{
			name:    "base url without secret",
			cfg:     outbox.Config{Pool: pool, Schema: schema, Scope: "site", TrackingBaseURL: "https://shop.example/api/inbox"},
			wantErr: true,
		},
		{
			name:    "secret without base url",
			cfg:     outbox.Config{Pool: pool, Schema: schema, Scope: "site", TrackingSecret: whsec},
			wantErr: true,
		},
		{
			name:    "previous secret without primary",
			cfg:     outbox.Config{Pool: pool, Schema: schema, Scope: "site", TrackingPreviousSecrets: []string{whsec}},
			wantErr: true,
		},
		{
			name:    "non-https non-loopback rejected",
			cfg:     outbox.Config{Pool: pool, Schema: schema, Scope: "site", TrackingBaseURL: "http://shop.example/api/inbox", TrackingSecret: whsec},
			wantErr: true,
		},
		{
			name: "loopback http allowed",
			cfg:  outbox.Config{Pool: pool, Schema: schema, Scope: "site", TrackingBaseURL: "http://127.0.0.1:8080/api/inbox", TrackingSecret: whsec},
		},
		{
			name:    "short secret rejected",
			cfg:     outbox.Config{Pool: pool, Schema: schema, Scope: "site", TrackingBaseURL: "https://shop.example/api/inbox", TrackingSecret: "too-short"},
			wantErr: true,
		},
		{
			name: "raw secret and whsec accepted",
			cfg:  outbox.Config{Pool: pool, Schema: schema, Scope: "site", TrackingBaseURL: "https://shop.example/api/inbox", TrackingSecret: "a-very-long-tracking-secret-32bytes", TrackingPreviousSecrets: []string{whsec}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			o, err := outbox.New(tc.cfg)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %s, got nil", tc.name)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %s: %v", tc.name, err)
			}
			wantEnabled := tc.cfg.TrackingBaseURL != ""
			if o.TrackingEnabled() != wantEnabled {
				t.Fatalf("TrackingEnabled() = %v, want %v", o.TrackingEnabled(), wantEnabled)
			}
		})
	}
}

func TestEmailTrackingEndToEndWithSMTPAndPixelInjection(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := trackedMail(t, smtptest.Options{})
	secret := webhook.NewSecret()

	o, clk := newOutbox(t, outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Email:           sender,
		TrackingBaseURL: "https://shop.example/api/inbox",
		TrackingSecret:  secret,
	})

	destURL := "https://shop.example/billing/update?plan=pro"
	msg := message.Message{
		ID:       "dunning_1",
		To:       message.Recipient{UserID: ana, Email: "ana@example.com", Name: "Ana"},
		Category: "openrails.payment_method_failed",
		Title:    "Update your payment method",
		Body:     "Your last renewal payment failed.",
		Link:     &message.Link{Label: "Update payment", URL: destURL},
	}
	must(t, o.Email().Send(ctx, msg))
	n, err := o.Process(ctx)
	must(t, err)
	if n != 1 {
		t.Fatalf("Process() = %d, want 1", n)
	}

	// Outbox.List retains the original Link.URL rather than the click-tracker URL.
	records := list(t, o)
	if len(records) != 1 || records[0].Link == nil || records[0].Link.URL != destURL {
		t.Fatalf("stored record link = %+v, want %q", records, destURL)
	}

	// Inspect actual SMTP payload.
	sent := srv.Messages()
	if len(sent) != 1 {
		t.Fatalf("smtp sent count = %d, want 1", len(sent))
	}
	htmlBody := sent[0].HTML
	textBody := sent[0].Text

	pixelURL := openPixelURLPattern.FindString(htmlBody)
	if pixelURL == "" {
		t.Fatalf("expected tracking pixel URL in HTML, got:\n%s", htmlBody)
	}
	if !strings.Contains(htmlBody, `<img src="`+pixelURL+`"`) {
		t.Fatalf("expected <img> tag with pixel URL in HTML, got:\n%s", htmlBody)
	}
	if strings.Contains(textBody, "/t/o/") || strings.Contains(textBody, outbox.FieldTrackingPixel) {
		t.Fatalf("plain-text email must not contain open pixel URL or FieldData key, got:\n%s", textBody)
	}

	clickURL := clickURLPattern.FindString(htmlBody)
	if clickURL == "" {
		t.Fatalf("expected tracked click URL in HTML, got:\n%s", htmlBody)
	}
	if strings.Contains(htmlBody, destURL) {
		t.Fatalf("expected CTA link in HTML to be rewritten to click URL, got:\n%s", htmlBody)
	}

	// Capture updated_at before tracking events to verify retention timestamp is untouched.
	var updatedBefore time.Time
	must(t, pool.QueryRow(ctx, `SELECT updated_at FROM `+schema+`.outbox WHERE scope='site' AND message_id='dunning_1'`).Scan(&updatedBefore))

	handler := o.TrackingHandler()
	openPath := strings.TrimPrefix(pixelURL, "https://shop.example/api/inbox")
	clickPath := strings.TrimPrefix(clickURL, "https://shop.example/api/inbox")

	// HEAD on open pixel returns 200 image/gif without incrementing open_count.
	clk.Add(2 * time.Minute)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodHead, openPath, nil))
	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "image/gif" {
		t.Fatalf("HEAD open pixel: code=%d ct=%q", rr.Code, rr.Header().Get("Content-Type"))
	}
	if got := list(t, o)[0]; got.OpenCount != 0 || got.OpenedAt != nil {
		t.Fatalf("HEAD must not increment open_count: got %+v", got)
	}

	// First GET on open pixel records opened_at and returns a valid 1x1 transparent GIF.
	firstOpenTime := clk.Now()
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, openPath, nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("GET open pixel: code=%d body=%s", rr.Code, rr.Body.String())
	}
	if ct := rr.Header().Get("Content-Type"); ct != "image/gif" {
		t.Fatalf("Content-Type = %q, want image/gif", ct)
	}
	if cc := rr.Header().Get("Cache-Control"); !strings.Contains(cc, "no-store") || !strings.Contains(cc, "no-cache") {
		t.Fatalf("Cache-Control = %q, want no-store/no-cache", cc)
	}
	if rp := rr.Header().Get("Referrer-Policy"); rp != "no-referrer" {
		t.Fatalf("Referrer-Policy = %q, want no-referrer", rp)
	}
	cfg, err := gif.DecodeConfig(bytes.NewReader(rr.Body.Bytes()))
	must(t, err)
	if cfg.Width != 1 || cfg.Height != 1 {
		t.Fatalf("GIF dimensions = %dx%d, want 1x1", cfg.Width, cfg.Height)
	}
	if _, err := gif.Decode(bytes.NewReader(rr.Body.Bytes())); err != nil {
		t.Fatalf("gif.Decode failed: %v", err)
	}

	// Second GET increments open_count while keeping opened_at at firstOpenTime.
	clk.Add(5 * time.Minute)
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, openPath, nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("second GET open pixel: code=%d", rr.Code)
	}
	rec := list(t, o)[0]
	if rec.OpenCount != 2 || rec.OpenedAt == nil || !rec.OpenedAt.Equal(firstOpenTime) {
		t.Fatalf("after 2 opens: open_count=%d opened_at=%v want 2 / %v", rec.OpenCount, rec.OpenedAt, firstOpenTime)
	}

	// HEAD on click redirect returns 302 Location without incrementing click_count.
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodHead, clickPath, nil))
	if rr.Code != http.StatusFound || rr.Header().Get("Location") != destURL {
		t.Fatalf("HEAD click: code=%d location=%q", rr.Code, rr.Header().Get("Location"))
	}
	if got := list(t, o)[0]; got.ClickCount != 0 || got.ClickedAt != nil {
		t.Fatalf("HEAD must not increment click_count: got %+v", got)
	}

	// GET on click redirect ignores malicious query parameters (zero open-redirect).
	clk.Add(3 * time.Minute)
	firstClickTime := clk.Now()
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, clickPath+"?url=https://evil.example&redirect=https://evil.example", nil))
	if rr.Code != http.StatusFound {
		t.Fatalf("GET click: code=%d body=%s", rr.Code, rr.Body.String())
	}
	if loc := rr.Header().Get("Location"); loc != destURL {
		t.Fatalf("Location = %q, want %q", loc, destURL)
	}

	// Second click increments click_count while preserving first clicked_at.
	clk.Add(4 * time.Minute)
	rr = httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, clickPath, nil))
	if rr.Code != http.StatusFound {
		t.Fatalf("second GET click: code=%d", rr.Code)
	}
	rec = list(t, o)[0]
	if rec.ClickCount != 2 || rec.ClickedAt == nil || !rec.ClickedAt.Equal(firstClickTime) {
		t.Fatalf("after 2 clicks: click_count=%d clicked_at=%v want 2 / %v", rec.ClickCount, rec.ClickedAt, firstClickTime)
	}

	// updated_at must remain unchanged after open/click updates (retention invariant).
	var updatedAfter time.Time
	must(t, pool.QueryRow(ctx, `SELECT updated_at FROM `+schema+`.outbox WHERE scope='site' AND message_id='dunning_1'`).Scan(&updatedAfter))
	if !updatedAfter.Equal(updatedBefore) {
		t.Fatalf("updated_at changed from %v to %v after tracking updates", updatedBefore, updatedAfter)
	}
}

func TestTrackingSecurityInvariantsAndKeyRotation(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := trackedMail(t, smtptest.Options{})
	oldSecret := webhook.NewSecret()
	newSecret := webhook.NewSecret()

	o, _ := newOutbox(t, outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Email:           sender,
		TrackingBaseURL: "https://shop.example/api/inbox",
		TrackingSecret:  oldSecret,
	})

	// 1. Sensitive message must NEVER be tracked (no token, no pixel, no click rewrite).
	resetURL := "https://shop.example/reset?token=secret-reset-value"
	must(t, o.Email().Send(ctx, message.Message{
		ID:        "reset_1",
		To:        message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category:  "authkit.password_reset",
		Title:     "Reset your password",
		Body:      "Use this one-time link.",
		Link:      &message.Link{Label: "Reset", URL: resetURL},
		Sensitive: true,
	}))
	sent := srv.Messages()
	if len(sent) != 1 {
		t.Fatalf("expected 1 sensitive email sent immediately, got %d", len(sent))
	}
	if strings.Contains(sent[0].HTML, "/t/o/") || strings.Contains(sent[0].HTML, "/t/c/") {
		t.Fatalf("sensitive email must never contain tracking URLs:\n%s", sent[0].HTML)
	}
	if !strings.Contains(sent[0].HTML, resetURL) {
		t.Fatalf("sensitive email link should remain untouched:\n%s", sent[0].HTML)
	}
	var tok, turl *string
	must(t, pool.QueryRow(ctx, `SELECT tracking_token, tracked_url FROM `+schema+`.outbox WHERE scope='site' AND message_id='reset_1'`).Scan(&tok, &turl))
	if tok != nil || turl != nil {
		t.Fatalf("sensitive row must have NULL tracking_token/tracked_url, got %v / %v", tok, turl)
	}

	// 2. Normal tracked email for tampering, cross-purpose replay, and key-rotation checks.
	must(t, o.Email().Send(ctx, receipt("tracked_1")))
	_, err := o.Process(ctx)
	must(t, err)
	htmlBody := srv.Messages()[1].HTML
	pixelURL := openPixelURLPattern.FindString(htmlBody)
	clickURL := clickURLPattern.FindString(htmlBody)
	if pixelURL == "" || clickURL == "" {
		t.Fatalf("missing tracking URLs in non-sensitive email")
	}
	openToken := strings.TrimSuffix(strings.TrimPrefix(pixelURL, "https://shop.example/api/inbox/t/o/"), ".gif")
	clickToken := strings.TrimPrefix(clickURL, "https://shop.example/api/inbox/t/c/")

	h := o.TrackingHandler()

	// Tampered signatures must be rejected with 400.
	tampered := openToken[:len(openToken)-2] + "AA"
	if tampered == openToken {
		tampered = openToken[:len(openToken)-2] + "BB"
	}
	for _, path := range []string{
		"/t/o/" + tampered + ".gif",
		"/t/o/not-a-valid-token.gif",
		"/t/c/" + tampered,
		"/t/c/not-a-valid-token",
		// Cross-purpose replay: open token used on click route & vice versa.
		"/t/c/" + openToken,
		"/t/o/" + clickToken + ".gif",
	} {
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, path, nil))
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("GET %s: code=%d, want 400 (body=%s)", path, rr.Code, rr.Body.String())
		}
	}

	// Missing .gif suffix on open route is 404.
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/t/o/"+openToken, nil))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("GET /t/o without .gif: code=%d, want 404", rr.Code)
	}

	// 3. Key rotation: new primary secret + old secret in TrackingPreviousSecrets verifies old links.
	rotated, _ := newOutbox(t, outbox.Config{
		Pool:                    pool,
		Schema:                  schema,
		Email:                   sender,
		TrackingBaseURL:         "https://shop.example/api/inbox",
		TrackingSecret:          newSecret,
		TrackingPreviousSecrets: []string{oldSecret},
	})
	rh := rotated.TrackingHandler()
	rr = httptest.NewRecorder()
	rh.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/t/o/"+openToken+".gif", nil))
	if rr.Code != http.StatusOK {
		t.Fatalf("rotated open pixel: code=%d", rr.Code)
	}
	rr = httptest.NewRecorder()
	rh.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/t/c/"+clickToken, nil))
	if rr.Code != http.StatusFound || rr.Header().Get("Location") != "https://shop.example/r/1" {
		t.Fatalf("rotated click redirect: code=%d location=%q", rr.Code, rr.Header().Get("Location"))
	}
}

func TestTrackingCleanupOnEraseUser(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := trackedMail(t, smtptest.Options{})
	secret := webhook.NewSecret()

	o, _ := newOutbox(t, outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Email:           sender,
		TrackingBaseURL: "https://shop.example/api/inbox",
		TrackingSecret:  secret,
	})
	must(t, o.Email().Send(ctx, receipt("erase_1")))
	_, err := o.Process(ctx)
	must(t, err)

	htmlBody := srv.Messages()[0].HTML
	openPath := strings.TrimPrefix(openPixelURLPattern.FindString(htmlBody), "https://shop.example/api/inbox")
	clickPath := strings.TrimPrefix(clickURLPattern.FindString(htmlBody), "https://shop.example/api/inbox")
	openToken := strings.TrimSuffix(strings.TrimPrefix(openPath, "/t/o/"), ".gif")

	// Before erasure, click redirects.
	h := o.TrackingHandler()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, clickPath, nil))
	if rr.Code != http.StatusFound {
		t.Fatalf("pre-erasure click: code=%d, want 302", rr.Code)
	}

	// Erase user.
	must(t, o.EraseUser(ctx, ana))

	// Click now returns 404 (row and tracked_url are gone).
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, clickPath, nil))
	if rr.Code != http.StatusNotFound {
		t.Fatalf("post-erasure click: code=%d, want 404", rr.Code)
	}

	// RecordOpen reports recorded=false; pixel route still serves 200 GIF without leaking erasure.
	recorded, err := o.RecordOpen(ctx, openToken)
	must(t, err)
	if recorded {
		t.Fatalf("post-erasure RecordOpen recorded=true, want false")
	}
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, openPath, nil))
	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "image/gif" {
		t.Fatalf("post-erasure open pixel: code=%d ct=%q", rr.Code, rr.Header().Get("Content-Type"))
	}
}

func TestSummaryAnalyticsAndJourneyConversionAttribution(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, behaviorpg.Migrate(ctx, pool, schema))
	must(t, behaviorpg.Validate(ctx, pool, schema))

	bstore, err := behaviorpg.New(pool, behaviorpg.Config{Schema: schema})
	must(t, err)

	rejectEve := smtptest.Options{
		RefuseRecipient: func(addr string) string {
			if addr == "eve@example.com" {
				return "550 5.1.1 user unknown"
			}
			return ""
		},
	}
	srv, sender := trackedMail(t, rejectEve)
	secret := webhook.NewSecret()

	o, clk := newOutbox(t, outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Scope:           "site",
		Email:           sender,
		TrackingBaseURL: "https://shop.example/api/inbox",
		TrackingSecret:  secret,
		JourneySchema:   schema,
	})
	t0 := clk.Now()

	sendDunning := func(id, userID, addr string) {
		must(t, o.Email().Send(ctx, message.Message{
			ID:       id,
			To:       message.Recipient{UserID: userID, Email: addr},
			Category: "openrails.payment_method_failed",
			Title:    "Payment failed",
			Body:     "Please update your card.",
			Link:     &message.Link{Label: "Update", URL: "https://shop.example/billing"},
		}))
	}

	// Queue dunning emails for ana, bob, carol, eve (eve will be rejected).
	sendDunning("dun_ana", ana, "ana@example.com")
	sendDunning("dun_bob", bob, "bob@example.com")
	sendDunning("dun_carol", carol, "carol@example.com")
	sendDunning("dun_eve", eve, "eve@example.com")

	// Queue winback email for dave.
	must(t, o.Email().Send(ctx, message.Message{
		ID:       "wb_dave",
		To:       message.Recipient{UserID: dave, Email: "dave@example.com"},
		Category: "openrails.winback_offer",
		Title:    "Come back",
		Body:     "20% off.",
		Link:     &message.Link{Label: "Re-subscribe", URL: "https://shop.example/pricing"},
	}))

	// Deliver queued emails.
	n, err := o.Process(ctx)
	must(t, err)
	if n != 5 {
		t.Fatalf("Process() = %d, want 5", n)
	}

	// Seed another scope to ensure strict tenant isolation (Process runs across all scopes).
	otherOutbox, err := o.ForScope("other-scope")
	must(t, err)
	must(t, otherOutbox.Email().Send(ctx, message.Message{
		ID:       "other_1",
		To:       message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category: "openrails.payment_method_failed",
		Title:    "Other scope",
	}))
	_, err = otherOutbox.Process(ctx)
	must(t, err)

	// Queue one still-pending email (never processed).
	must(t, o.Email().Send(ctx, message.Message{
		ID:       "wb_queued",
		To:       message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category: "openrails.winback_offer",
		Title:    "Queued follow-up",
	}))

	// Send one sensitive email to eve (sent immediately; must NOT be tracked or attributed).
	// eve@example.com is rejected by SMTP so otp_eve records as sensitive failed (outcome="refused: rejected").
	if err := o.Email().Send(ctx, message.Message{
		ID:        "otp_eve",
		To:        message.Recipient{UserID: eve, Email: "eve@example.com"},
		Category:  "authkit.login_code",
		Title:     "Your sign-in code",
		Fields:    []message.Field{{Label: "Code", Value: "123456", Type: message.FieldCode}},
		Sensitive: true,
	}); err == nil {
		t.Fatalf("expected refused SMTP error for eve@example.com")
	}
	// Also send one succeeding sensitive email to ana.
	must(t, o.Email().Send(ctx, message.Message{
		ID:        "otp_ana",
		To:        message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category:  "authkit.login_code",
		Title:     "Your sign-in code",
		Fields:    []message.Field{{Label: "Code", Value: "654321", Type: message.FieldCode}},
		Sensitive: true,
	}))

	// Extract tokens for ana, bob, carol from SMTP messages.
	tokensByAddr := map[string]struct{ open, click string }{}
	for _, m := range srv.Messages() {
		if len(m.To) == 0 {
			continue
		}
		addr := m.To[0]
		if _, exists := tokensByAddr[addr]; exists {
			continue
		}
		op := openPixelURLPattern.FindString(m.HTML)
		cl := clickURLPattern.FindString(m.HTML)
		if op != "" {
			tokensByAddr[addr] = struct{ open, click string }{
				open:  strings.TrimSuffix(strings.TrimPrefix(op, "https://shop.example/api/inbox/t/o/"), ".gif"),
				click: strings.TrimPrefix(cl, "https://shop.example/api/inbox/t/c/"),
			}
		}
	}

	// Simulate engagement:
	// - ana: opens twice, clicks once (1h after send)
	// - bob: opens once, does NOT click
	// - carol: opens once, clicks once (1h after send)
	// - dave: neither opens nor clicks
	clk.Add(1 * time.Hour)
	_, err = o.RecordOpen(ctx, tokensByAddr["ana@example.com"].open)
	must(t, err)
	_, err = o.RecordOpen(ctx, tokensByAddr["ana@example.com"].open)
	must(t, err)
	_, err = o.RecordClick(ctx, tokensByAddr["ana@example.com"].click)
	must(t, err)

	_, err = o.RecordOpen(ctx, tokensByAddr["bob@example.com"].open)
	must(t, err)

	_, err = o.RecordOpen(ctx, tokensByAddr["carol@example.com"].open)
	must(t, err)
	_, err = o.RecordClick(ctx, tokensByAddr["carol@example.com"].click)
	must(t, err)

	// Record unified behavior conversion events:
	// - ana converts 2 days after send (after click), tagged subscription_renewed -> attributed (sent + click)!
	_, err = bstore.Record(ctx, behavior.EventInput{
		Scope:          "site",
		OccurredAt:     t0.Add(48 * time.Hour),
		Event:          behavior.KindCheckoutPaid,
		UserID:         ana,
		IdempotencyKey: "evt_ana_renew",
		Properties:     map[string]any{"event_type": "subscription_renewed"},
	})
	must(t, err)

	// - bob converts 3 days after send (without clicking) -> attributed to sent, NOT after click!
	_, err = bstore.Record(ctx, behavior.EventInput{
		Scope:          "site",
		OccurredAt:     t0.Add(72 * time.Hour),
		Event:          behavior.KindCheckoutPaid,
		UserID:         bob,
		IdempotencyKey: "evt_bob_paid",
	})
	must(t, err)

	// - carol converts 20 days after send -> OUTSIDE default 14d attribution window!
	_, err = bstore.Record(ctx, behavior.EventInput{
		Scope:          "site",
		OccurredAt:     t0.Add(20 * 24 * time.Hour),
		Event:          behavior.KindCheckoutPaid,
		UserID:         carol,
		IdempotencyKey: "evt_carol_late",
	})
	must(t, err)

	// - dave converted 1 day BEFORE send -> must NOT be attributed!
	_, err = bstore.Record(ctx, behavior.EventInput{
		Scope:          "site",
		OccurredAt:     t0.Add(-24 * time.Hour),
		Event:          behavior.KindCheckoutPaid,
		UserID:         dave,
		IdempotencyKey: "evt_dave_before",
	})
	must(t, err)

	// Query summary with default 14d attribution window against journey_events.
	summary, err := o.Summary(ctx, outbox.SummaryOptions{})
	must(t, err)
	if !summary.AttributionEnabled {
		t.Fatalf("expected AttributionEnabled=true")
	}
	if summary.AttributionWindow != int64(outbox.DefaultAttributionWindow/time.Second) {
		t.Fatalf("AttributionWindow = %d, want %d", summary.AttributionWindow, int64(outbox.DefaultAttributionWindow/time.Second))
	}

	// Totals across scope "site":
	// Sent: ana(dun), bob(dun), carol(dun), dave(wb), ana(otp) => 5 sent
	// Failed: eve(dun), eve(otp) => 2 failed
	// Queued: ana(wb_queued) => 1 queued
	// UniqueUsers (sent): ana, bob, carol, dave => 4
	// TrackableSent (non-sensitive email sent): ana, bob, carol, dave => 4
	// Opened: ana, bob, carol => 3 (total_opens = 4), OpenRate = 3/4 = 0.75
	// Clicked: ana, carol => 2 (total_clicks = 2), ClickRate = 2/4 = 0.5
	// Converted: ana, bob => 2, ConvertedAfterClick: ana => 1, ConversionRate = 2/4 = 0.5
	tot := summary.Totals
	if tot.Sent != 5 || tot.Failed != 2 || tot.Queued != 1 || tot.UniqueUsers != 4 {
		t.Fatalf("unexpected totals counts: %+v", tot)
	}
	if tot.TrackableSent != 4 || tot.Opened != 3 || tot.TotalOpens != 4 || tot.Clicked != 2 || tot.TotalClicks != 2 {
		t.Fatalf("unexpected totals engagement: %+v", tot)
	}
	if math.Abs(tot.OpenRate-0.75) > 1e-9 || math.Abs(tot.ClickRate-0.5) > 1e-9 {
		t.Fatalf("unexpected totals rates: open=%v click=%v", tot.OpenRate, tot.ClickRate)
	}
	if tot.Converted != 2 || tot.ConvertedAfterClick != 1 || math.Abs(tot.ConversionRate-0.5) > 1e-9 {
		t.Fatalf("unexpected totals conversion: %+v", tot)
	}

	byCat := map[string]outbox.CategoryAnalytics{}
	for _, c := range summary.Categories {
		byCat[c.Category] = c
	}
	dun := byCat["openrails.payment_method_failed"]
	if dun.Sent != 3 || dun.Failed != 1 || dun.UniqueUsers != 3 || dun.Opened != 3 || dun.Clicked != 2 || dun.Converted != 2 || dun.ConvertedAfterClick != 1 {
		t.Fatalf("unexpected dunning category metrics: %+v", dun)
	}
	wb := byCat["openrails.winback_offer"]
	if wb.Sent != 1 || wb.Queued != 1 || wb.Converted != 0 {
		t.Fatalf("unexpected winback category metrics: %+v", wb)
	}
	otp := byCat["authkit.login_code"]
	if otp.Sent != 1 || otp.Failed != 1 || otp.TrackableSent != 0 || otp.Opened != 0 || otp.Clicked != 0 || otp.Converted != 0 {
		t.Fatalf("sensitive category must never report tracking or conversion: %+v", otp)
	}

	// Recent failures must include both failed sends without leaking addresses or codes.
	if len(summary.RecentFailures) != 2 {
		t.Fatalf("RecentFailures len = %d, want 2: %+v", len(summary.RecentFailures), summary.RecentFailures)
	}
	for _, f := range summary.RecentFailures {
		if strings.Contains(f.Error, "123456") {
			t.Fatalf("failure summary leaked sensitive code: %+v", f)
		}
		if f.Category == "authkit.login_code" && strings.Contains(f.Error, "eve@example.com") {
			t.Fatalf("sensitive failure summary leaked email address: %+v", f)
		}
	}

	// Filtering ConversionEvents strictly to ["subscription_renewed"] counts only ana.
	renewOnly, err := o.Summary(ctx, outbox.SummaryOptions{
		ConversionEvents: []string{"subscription_renewed"},
	})
	must(t, err)
	if renewOnly.Totals.Converted != 1 || renewOnly.Totals.ConvertedAfterClick != 1 {
		t.Fatalf("subscription_renewed filter: got %+v, want converted=1 after_click=1", renewOnly.Totals)
	}

	// Expanding attribution window to 30d includes carol too (3 converted, 2 after click).
	win30, err := o.Summary(ctx, outbox.SummaryOptions{
		AttributionWindow: 30 * 24 * time.Hour,
	})
	must(t, err)
	if win30.Totals.Converted != 3 || win30.Totals.ConvertedAfterClick != 2 {
		t.Fatalf("30d window: got converted=%d after_click=%d, want 3/2", win30.Totals.Converted, win30.Totals.ConvertedAfterClick)
	}

	// Custom AttributionQuery hook works independently of journey_events.
	custom, err := o.Summary(ctx, outbox.SummaryOptions{
		Attribution: outbox.AttributionQueryFunc(func(_ context.Context, req outbox.AttributionRequest) ([]outbox.ConversionEvent, error) {
			if req.Scope != "site" {
				t.Errorf("req.Scope = %q, want site", req.Scope)
			}
			return []outbox.ConversionEvent{
				{UserID: ana, OccurredAt: t0.Add(2 * time.Hour)},
				{UserID: dave, OccurredAt: t0.Add(3 * time.Hour)},
			}, nil
		}),
	})
	must(t, err)
	if !custom.AttributionEnabled || custom.Totals.Converted != 2 || custom.Totals.ConvertedAfterClick != 1 {
		t.Fatalf("custom attribution: got %+v, want converted=2 after_click=1", custom.Totals)
	}

	// Outbox without JourneySchema or Attribution disables attribution cleanly.
	noAttr, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Scope: "site"})
	plain, err := noAttr.Summary(ctx, outbox.SummaryOptions{})
	must(t, err)
	if plain.AttributionEnabled || plain.Totals.Converted != 0 || plain.Totals.ConvertedAfterClick != 0 || plain.Totals.ConversionRate != 0 {
		t.Fatalf("disabled attribution should zero conversion metrics: %+v", plain)
	}
}

func TestAnalyticsHTTPHandlerAndInboxTrackingMount(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, notifypg.Migrate(ctx, pool, schema))
	must(t, feedbackpg.Migrate(ctx, pool, schema))
	must(t, behaviorpg.Migrate(ctx, pool, schema))

	srv, sender := trackedMail(t, smtptest.Options{})
	secret := webhook.NewSecret()
	o, _ := newOutbox(t, outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Scope:           "site",
		Email:           sender,
		TrackingBaseURL: "https://shop.example/api/inbox",
		TrackingSecret:  secret,
		JourneySchema:   schema,
	})
	in, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, Outbox: o})
	must(t, err)

	// Send one tracked email.
	must(t, o.Email().Send(ctx, receipt("http_1")))
	_, err = o.Process(ctx)
	must(t, err)
	htmlBody := srv.Messages()[0].HTML
	openPath := strings.TrimPrefix(openPixelURLPattern.FindString(htmlBody), "https://shop.example/api/inbox")
	clickPath := strings.TrimPrefix(clickURLPattern.FindString(htmlBody), "https://shop.example/api/inbox")

	// inbox.Handler automatically mounts /t/o/ and /t/c/ without calling end-user identify.
	identifyCalled := false
	inboxHandler := in.Handler(func(*http.Request) (inbox.Viewer, error) {
		identifyCalled = true
		return inbox.Viewer{}, inbox.ErrUnauthenticated
	})
	rr := httptest.NewRecorder()
	inboxHandler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, openPath, nil))
	if rr.Code != http.StatusOK || rr.Header().Get("Content-Type") != "image/gif" {
		t.Fatalf("inbox mounted open pixel: code=%d ct=%q", rr.Code, rr.Header().Get("Content-Type"))
	}
	rr = httptest.NewRecorder()
	inboxHandler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, clickPath, nil))
	if rr.Code != http.StatusFound || rr.Header().Get("Location") != "https://shop.example/r/1" {
		t.Fatalf("inbox mounted click redirect: code=%d loc=%q", rr.Code, rr.Header().Get("Location"))
	}
	if identifyCalled {
		t.Fatalf("tracking routes on inbox.Handler must not invoke end-user identify")
	}

	// Operator analytics handler enforces auth (401/403), validates query params (400), and returns summary (200).
	analyticsHandler := in.EmailAnalyticsHandler(func(r *http.Request) (outbox.Operator, error) {
		switch r.Header.Get("Authorization") {
		case "":
			return outbox.Operator{}, outbox.ErrUnauthenticated
		case "Bearer user":
			return outbox.Operator{}, outbox.ErrForbidden
		case "Bearer staff":
			return outbox.Operator{Scope: "site"}, nil
		default:
			return outbox.Operator{}, outbox.ErrForbidden
		}
	})

	rr = httptest.NewRecorder()
	analyticsHandler.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/summary", nil))
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /summary: code=%d, want 401", rr.Code)
	}

	req := httptest.NewRequest(http.MethodGet, "/summary", nil)
	req.Header.Set("Authorization", "Bearer user")
	rr = httptest.NewRecorder()
	analyticsHandler.ServeHTTP(rr, req)
	if rr.Code != http.StatusForbidden {
		t.Fatalf("forbidden /summary: code=%d, want 403", rr.Code)
	}

	for _, badQuery := range []string{
		"/summary?range=10y",
		"/summary?range=7d&since=2026-01-01T00:00:00Z",
		"/summary?since=not-a-date",
		"/summary?attribution_window_days=999",
		"/summary?channel=carrier_pigeon",
	} {
		req := httptest.NewRequest(http.MethodGet, badQuery, nil)
		req.Header.Set("Authorization", "Bearer staff")
		rr := httptest.NewRecorder()
		analyticsHandler.ServeHTTP(rr, req)
		if rr.Code != http.StatusBadRequest {
			t.Fatalf("GET %s: code=%d, want 400", badQuery, rr.Code)
		}
	}

	req = httptest.NewRequest(http.MethodGet, "/summary?range=30d&attribution_window_days=14", nil)
	req.Header.Set("Authorization", "Bearer staff")
	rr = httptest.NewRecorder()
	analyticsHandler.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /summary: code=%d body=%s", rr.Code, rr.Body.String())
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	var got outbox.Analytics
	must(t, json.Unmarshal(rr.Body.Bytes(), &got))
	if got.Scope != "site" || got.Totals.Sent != 1 || got.Totals.Opened != 1 || got.Totals.Clicked != 1 {
		t.Fatalf("unexpected HTTP summary payload: %+v", got)
	}
}

func TestSummaryLastTouchAttributionAndMultiCurrencyRevenue(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, behaviorpg.Migrate(ctx, pool, schema))

	bstore, err := behaviorpg.New(pool, behaviorpg.Config{Schema: schema})
	must(t, err)

	_, sender := trackedMail(t, smtptest.Options{})
	o, clk := newOutbox(t, outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Scope:           "site",
		Email:           sender,
		TrackingBaseURL: "https://shop.example/api/inbox",
		TrackingSecret:  webhook.NewSecret(),
		JourneySchema:   schema,
	})
	t0 := clk.Now()

	// Day 0: send dunning email to ana and bob.
	must(t, o.Email().Send(ctx, message.Message{
		ID:       "lt_dun_ana",
		To:       message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category: "openrails.payment_method_failed",
		Title:    "Payment failed",
		Body:     "Update card",
	}))
	must(t, o.Email().Send(ctx, message.Message{
		ID:       "lt_dun_bob",
		To:       message.Recipient{UserID: bob, Email: "bob@example.com"},
		Category: "openrails.payment_method_failed",
		Title:    "Payment failed",
		Body:     "Update card",
	}))
	_, err = o.Process(ctx)
	must(t, err)

	// Day 1: send winback email to ana (more recent touch than dunning!).
	clk.Add(24 * time.Hour)
	must(t, o.Email().Send(ctx, message.Message{
		ID:       "lt_wb_ana",
		To:       message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category: "openrails.winback_offer",
		Title:    "Come back",
		Body:     "Special offer",
	}))
	_, err = o.Process(ctx)
	must(t, err)

	// Day 2: ana makes two purchases ($19.99 USD + €15.00 EUR) via commerce.* events.
	// Under last-touch attribution, BOTH must attribute ONLY to winback (zero double-counting on dunning!).
	_, err = bstore.RecordBatch(ctx, []behavior.EventInput{
		{
			Scope:          "site",
			OccurredAt:     t0.Add(48 * time.Hour),
			Event:          behavior.Kind("commerce.purchase"),
			UserID:         ana,
			Value:          behavior.Float64(19.99),
			ValueCurrency:  "USD",
			IdempotencyKey: "or_ana_1",
		},
		{
			Scope:          "site",
			OccurredAt:     t0.Add(50 * time.Hour),
			Event:          behavior.Kind("commerce.subscription_renewed"),
			UserID:         ana,
			Value:          behavior.Float64(15.00),
			ValueCurrency:  "EUR",
			IdempotencyKey: "or_ana_2",
		},
		// bob converts after dunning with $10.00 USD and a $5.00 event with no currency (-> UNKNOWN).
		{
			Scope:          "site",
			OccurredAt:     t0.Add(30 * time.Hour),
			Event:          behavior.Kind("commerce.subscription_started"),
			UserID:         bob,
			Value:          behavior.Float64(10.00),
			ValueCurrency:  "USD",
			IdempotencyKey: "or_bob_1",
		},
		{
			Scope:          "site",
			OccurredAt:     t0.Add(31 * time.Hour),
			Event:          behavior.KindCheckoutPaid,
			UserID:         bob,
			Value:          behavior.Float64(5.00),
			IdempotencyKey: "or_bob_2",
		},
	})
	must(t, err)

	summary, err := o.Summary(ctx, outbox.SummaryOptions{EventsSchema: schema})
	must(t, err)

	// Totals: 2 converted users (ana + bob), USD = 29.99, EUR = 15.00, UNKNOWN = 5.00.
	if summary.Totals.Converted != 2 {
		t.Fatalf("Totals.Converted = %d, want 2", summary.Totals.Converted)
	}
	if math.Abs(summary.Totals.AttributedRevenue["USD"]-29.99) > 1e-9 ||
		math.Abs(summary.Totals.AttributedRevenue["EUR"]-15.00) > 1e-9 ||
		math.Abs(summary.Totals.AttributedRevenue["UNKNOWN"]-5.00) > 1e-9 {
		t.Fatalf("Totals.AttributedRevenue = %+v, want {USD:29.99 EUR:15 UNKNOWN:5}", summary.Totals.AttributedRevenue)
	}

	byCat := map[string]outbox.CategoryAnalytics{}
	for _, c := range summary.Categories {
		byCat[c.Category] = c
	}
	// winback gets ana ($19.99 USD + €15.00 EUR); dunning gets ONLY bob ($10.00 USD + $5.00 UNKNOWN)!
	wb := byCat["openrails.winback_offer"]
	if wb.Converted != 1 || math.Abs(wb.AttributedRevenue["USD"]-19.99) > 1e-9 || math.Abs(wb.AttributedRevenue["EUR"]-15.00) > 1e-9 || len(wb.AttributedRevenue) != 2 {
		t.Fatalf("winback attribution = %+v, want converted=1 USD=19.99 EUR=15", wb)
	}
	dun := byCat["openrails.payment_method_failed"]
	if dun.Converted != 1 || math.Abs(dun.AttributedRevenue["USD"]-10.00) > 1e-9 || math.Abs(dun.AttributedRevenue["UNKNOWN"]-5.00) > 1e-9 || len(dun.AttributedRevenue) != 2 {
		t.Fatalf("dunning attribution = %+v, want converted=1 USD=10 UNKNOWN=5 (no ana double-count)", dun)
	}

	// Filtering strictly to Category="openrails.payment_method_failed" must STILL NOT steal ana from winback!
	dunFiltered, err := o.Summary(ctx, outbox.SummaryOptions{
		EventsSchema: schema,
		Category:     "openrails.payment_method_failed",
	})
	must(t, err)
	if dunFiltered.Totals.Converted != 1 || math.Abs(dunFiltered.Totals.AttributedRevenue["USD"]-10.00) > 1e-9 {
		t.Fatalf("filtered dunning stole last-touch credit: %+v", dunFiltered.Totals)
	}

	// Custom AttributionQuery also respects last-touch & multi-currency Value/ValueCurrency.
	custom, err := o.Summary(ctx, outbox.SummaryOptions{
		Attribution: outbox.AttributionQueryFunc(func(_ context.Context, _ outbox.AttributionRequest) ([]outbox.ConversionEvent, error) {
			return []outbox.ConversionEvent{
				{UserID: ana, OccurredAt: t0.Add(48 * time.Hour), Value: behavior.Float64(42.50), ValueCurrency: "gbp"},
			}, nil
		}),
	})
	must(t, err)
	if custom.Totals.Converted != 1 || math.Abs(custom.Totals.AttributedRevenue["GBP"]-42.50) > 1e-9 {
		t.Fatalf("custom revenue attribution = %+v, want converted=1 GBP=42.5", custom.Totals)
	}
}

func TestListDeliveriesAndHTTPPagination(t *testing.T) {
	pool, schema := database(t)
	_, sender := trackedMail(t, smtptest.Options{})
	o, clk := newOutbox(t, outbox.Config{
		Pool:   pool,
		Schema: schema,
		Scope:  "site",
		Email:  sender,
	})

	ctx := t.Context()
	for i := 0; i < 3; i++ {
		clk.Add(time.Minute)
		must(t, o.Email().Send(ctx, message.Message{
			ID:       fmt.Sprintf("deliv-%d", i),
			To:       message.Recipient{UserID: ana, Email: "ana@example.com"},
			Category: "billing",
			Title:    "Notice",
			Body:     "Body",
		}))
	}
	_, err := o.Process(ctx)
	must(t, err)

	// Walk via Go API with Limit=2.
	p1, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{
		UserID:  ana,
		Channel: outbox.ChannelEmail,
		Status:  "sent",
		Limit:   2,
	})
	must(t, err)
	if len(p1.Items) != 2 || !p1.HasMore || p1.NextCursor == "" {
		t.Fatalf("ListDeliveries page 1 = %+v", p1)
	}
	p2, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{
		UserID:  ana,
		Channel: outbox.ChannelEmail,
		Status:  "sent",
		Limit:   2,
		Cursor:  p1.NextCursor,
	})
	must(t, err)
	if len(p2.Items) != 1 || p2.HasMore || p2.NextCursor != "" {
		t.Fatalf("ListDeliveries page 2 = %+v", p2)
	}
	// Cross-filter cursor fails with ErrInvalid.
	if _, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{
		UserID: bob,
		Limit:  2,
		Cursor: p1.NextCursor,
	}); !errors.Is(err, outbox.ErrInvalid) {
		t.Fatalf("cross-filter cursor: got %v, want ErrInvalid", err)
	}

	// Verify GET /deliveries on AnalyticsHandler.
	h := o.AnalyticsHandler(func(_ *http.Request) (outbox.Operator, error) {
		return outbox.Operator{Scope: "site"}, nil
	})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/deliveries?user_id="+ana+"&limit=2", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /deliveries status = %d body=%s", rec.Code, rec.Body.String())
	}
	var hp outbox.DeliveryPage
	if err := json.Unmarshal(rec.Body.Bytes(), &hp); err != nil {
		t.Fatalf("decode delivery page: %v", err)
	}
	if len(hp.Items) != 2 || !hp.HasMore || hp.NextCursor == "" {
		t.Fatalf("GET /deliveries page = %+v", hp)
	}
}
