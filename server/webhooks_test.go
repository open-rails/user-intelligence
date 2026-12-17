package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/ingest/openrails"
	"github.com/open-rails/user-intelligence/profiles"
)

func testWebhookSecret(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return openrails.SecretPrefix + base64.StdEncoding.EncodeToString(raw)
}

func signWebhookReq(req *http.Request, msgID string, ts time.Time, body []byte, secrets ...string) {
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(openrails.HeaderWebhookID, msgID)
	req.Header.Set(openrails.HeaderWebhookTimestamp, strconv.FormatInt(ts.Unix(), 10))
	req.Header.Set(openrails.HeaderWebhookSignature, openrails.SignWebhook(msgID, ts, body, secrets...))
}

func TestWebhooksNotConfiguredReturns503(t *testing.T) {
	srv, err := New(Config{
		Keys:     []APIKey{{Scope: testScopeA, Role: RoleService, Secret: testSvcKey}},
		Profiles: newMemProfileStore(),
		Behavior: newMemBehaviorStore(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	for _, path := range []string{"/v1/webhooks/openrails", "/v1/webhooks/authkit"} {
		req := httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(`{"type":"test"}`)))
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s status = %d, want 503 (body=%s)", path, rec.Code, rec.Body.String())
		}
		var env struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
			t.Fatalf("%s decode error body: %v", path, err)
		}
		if env.Error.Code != CodeNotConfigured {
			t.Fatalf("%s error code = %q, want %q", path, env.Error.Code, CodeNotConfigured)
		}
	}
}

func TestOpenRailsWebhookEndToEnd(t *testing.T) {
	now := time.Date(2026, 12, 9, 20, 0, 0, 0, time.UTC)
	secAlphaOld := testWebhookSecret(t)
	secAlphaNew := testWebhookSecret(t)
	secBeta := testWebhookSecret(t)

	profStore := newMemProfileStore()
	behStore := newMemBehaviorStore()

	srv, err := New(Config{
		Keys:     []APIKey{{Scope: testScopeA, Role: RoleService, Secret: testSvcKey}},
		Profiles: profStore,
		Behavior: behStore,
		Now:      func() time.Time { return now },
		OpenRailsWebhooks: []OpenRailsWebhookConfig{
			{Scope: testScopeA, Secret: secAlphaNew, Secrets: []string{secAlphaOld}},
			{Scope: testScopeB, Secret: secBeta},
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	t.Run("valid signed subscription.activated updates billing and records behavior in bound scope", func(t *testing.T) {
		// Deliberately claim scope=site-beta in body while signing with site-alpha's secret.
		// Server MUST bind to site-alpha and ignore untrusted payload scope!
		body := []byte(`{
			"id": "evt_or_1",
			"type": "subscription.activated",
			"scope": "site-beta",
			"merchant_id": "site-beta",
			"occurred_at": "2026-12-09T20:00:00Z",
			"data": {
				"user_id": "` + testUserAlice + `",
				"subscription_id": "sub_123",
				"plan_key": "pro_monthly",
				"amount": "19.99",
				"currency": "usd"
			}
		}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
		signWebhookReq(req, "msg_1", now, body, secAlphaNew)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotScope := rec.Header().Get(HeaderBoundScope); gotScope != testScopeA {
			t.Fatalf("X-UI-Bound-Scope = %q, want %q", gotScope, testScopeA)
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["ok"] != true || resp["behavior_recorded"] != true || resp["profile_updated"] != true {
			t.Fatalf("unexpected response: %+v", resp)
		}

		// Verify profile written to site-alpha and NOT site-beta.
		p, err := profStore.Get(context.Background(), testScopeA, testUserAlice)
		if err != nil {
			t.Fatalf("Get profile in alpha: %v", err)
		}
		if !p.Billing.Active || p.Billing.Status != "active" || p.Billing.PlanKey != "pro_monthly" {
			t.Fatalf("unexpected billing: %+v", p.Billing)
		}
		if _, err := profStore.Get(context.Background(), testScopeB, testUserAlice); err != profiles.ErrNotFound {
			t.Fatalf("expected ErrNotFound in beta scope, got %v", err)
		}

		// Verify behavior recorded in site-alpha.
		events, err := behStore.ListByUser(context.Background(), testScopeA, testUserAlice, behavior.ListOptions{Limit: 10})
		if err != nil {
			t.Fatalf("ListByUser alpha: %v", err)
		}
		if len(events) != 1 || events[0].Event != openrails.KindCommerceSubscriptionStarted || events[0].Scope != testScopeA || events[0].IdempotencyKey == "" || events[0].ValueCurrency != "USD" {
			t.Fatalf("unexpected alpha behavior events: %+v", events)
		}
		betaEvents, err := behStore.ListByUser(context.Background(), testScopeB, testUserAlice, behavior.ListOptions{Limit: 10})
		if err != nil {
			t.Fatalf("ListByUser beta: %v", err)
		}
		if len(betaEvents) != 0 {
			t.Fatalf("expected 0 beta behavior events, got %d", len(betaEvents))
		}
	})

	t.Run("secret rotation accepts previous secret", func(t *testing.T) {
		body := []byte(`{"id":"evt_or_rot","type":"payment.succeeded","user_id":"` + testUserAlice + `","payment_id":"pay_rot","amount":"9.99","currency":"USD"}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
		signWebhookReq(req, "msg_rot", now, body, secAlphaOld)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("rotated secret status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
	})

	t.Run("unrecognized event type returns 200 ok ignored", func(t *testing.T) {
		body := []byte(`{"id":"evt_unknown","type":"merchant.settings.updated"}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
		signWebhookReq(req, "msg_ign", now, body, secBeta)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var resp map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		if resp["ok"] != true || resp["ignored"] != true {
			t.Fatalf("unexpected ignored response: %+v", resp)
		}
	})

	t.Run("invalid signature and expired timestamp return 401", func(t *testing.T) {
		body := []byte(`{"type":"payment.succeeded","user_id":"` + testUserAlice + `"}`)

		// Bad signature
		reqBad := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
		signWebhookReq(reqBad, "msg_bad", now, body, testWebhookSecret(t))
		recBad := httptest.NewRecorder()
		srv.ServeHTTP(recBad, reqBad)
		if recBad.Code != http.StatusUnauthorized {
			t.Fatalf("bad sig status = %d, want 401", recBad.Code)
		}

		// Expired timestamp (10 minutes old > 5m default skew)
		reqStale := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
		signWebhookReq(reqStale, "msg_stale", now.Add(-10*time.Minute), body, secAlphaNew)
		recStale := httptest.NewRecorder()
		srv.ServeHTTP(recStale, reqStale)
		if recStale.Code != http.StatusUnauthorized {
			t.Fatalf("stale ts status = %d, want 401", recStale.Code)
		}
	})
}

func TestAuthKitWebhookEndToEnd(t *testing.T) {
	now := time.Date(2026, 12, 9, 20, 0, 0, 0, time.UTC)
	secAlphaOld := testWebhookSecret(t)
	secAlphaNew := testWebhookSecret(t)
	secBeta := testWebhookSecret(t)

	profStore := newMemProfileStore()
	behStore := newMemBehaviorStore()

	srv, err := New(Config{
		Keys:     []APIKey{{Scope: testScopeA, Role: RoleService, Secret: testSvcKey}},
		Profiles: profStore,
		Behavior: behStore,
		Now:      func() time.Time { return now },
		AuthKitWebhooks: []AuthKitWebhookConfig{
			{Scope: testScopeA, Secret: secAlphaNew, Secrets: []string{secAlphaOld}},
			{Scope: testScopeB, Secret: secBeta},
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	// Seed behavior and profile in BOTH alpha and beta so we can verify cross-scope erasure isolation.
	if _, err := behStore.Record(context.Background(), behavior.EventInput{
		Scope:  testScopeA,
		Event:  behavior.KindContentViewed,
		UserID: testUserAlice,
	}); err != nil {
		t.Fatalf("seed alpha behavior: %v", err)
	}
	if _, err := behStore.Record(context.Background(), behavior.EventInput{
		Scope:  testScopeB,
		Event:  behavior.KindContentViewed,
		UserID: testUserAlice,
	}); err != nil {
		t.Fatalf("seed beta behavior: %v", err)
	}
	if _, err := profStore.UpsertTraits(context.Background(), testScopeB, testUserAlice, map[string]any{"username": "alice_beta"}); err != nil {
		t.Fatalf("seed beta profile: %v", err)
	}

	t.Run("user.registered extracts strictly non-PII traits and never stores raw email/phone", func(t *testing.T) {
		body := []byte(`{
			"id": "evt_ak_1",
			"type": "user.registered",
			"user_id": "` + testUserAlice + `",
			"username": "alice",
			"locale": "en-US",
			"email": "alice@example.com",
			"phone": "+14155550100",
			"email_verified": true,
			"phone_verified": false,
			"status": "active",
			"created_at": "2026-12-09T19:00:00Z",
			"occurred_at": "2026-12-09T20:00:00Z"
		}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/authkit", bytes.NewReader(body))
		signWebhookReq(req, "ak_msg_1", now, body, secAlphaNew)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		if gotScope := rec.Header().Get(HeaderBoundScope); gotScope != testScopeA {
			t.Fatalf("X-UI-Bound-Scope = %q, want %q", gotScope, testScopeA)
		}

		p, err := profStore.Get(context.Background(), testScopeA, testUserAlice)
		if err != nil {
			t.Fatalf("Get profile: %v", err)
		}
		if _, hasEmail := p.Traits["email"]; hasEmail {
			t.Fatalf("raw email leaked into traits: %+v", p.Traits)
		}
		if _, hasPhone := p.Traits["phone"]; hasPhone {
			t.Fatalf("raw phone leaked into traits: %+v", p.Traits)
		}
		if p.Traits["username"] != "alice" || p.Traits["locale"] != "en-US" || p.Traits["email_verified"] != true || p.Traits["phone_verified"] != false || p.Traits["account_status"] != "active" || p.Traits["created_at"] != "2026-12-09T19:00:00Z" || p.Traits["has_email"] != true || p.Traits["has_phone"] != true {
			t.Fatalf("unexpected traits: %+v", p.Traits)
		}
		if _, hasLegacyStatus := p.Traits["status"]; hasLegacyStatus {
			t.Fatalf("expected canonical account_status key, not status: %+v", p.Traits)
		}
	})

	t.Run("user.profile_updated with rotated secret and nested data updates traits", func(t *testing.T) {
		body := []byte(`{
			"type": "user.profile_updated",
			"data": {
				"user_id": "` + testUserAlice + `",
				"preferred_language": "ja-JP",
				"phone_verified": true
			}
		}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/authkit", bytes.NewReader(body))
		signWebhookReq(req, "ak_msg_2", now, body, secAlphaOld)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		p, err := profStore.Get(context.Background(), testScopeA, testUserAlice)
		if err != nil {
			t.Fatalf("Get profile: %v", err)
		}
		if p.Traits["locale"] != "ja-JP" || p.Traits["phone_verified"] != true {
			t.Fatalf("unexpected updated traits: %+v", p.Traits)
		}
	})

	t.Run("unknown event type returns 200 ok ignored", func(t *testing.T) {
		body := []byte(`{"type":"session.refreshed","user_id":"` + testUserAlice + `"}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/authkit", bytes.NewReader(body))
		signWebhookReq(req, "ak_msg_ign", now, body, secAlphaNew)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var resp map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		if resp["ok"] != true || resp["ignored"] != true {
			t.Fatalf("unexpected ignored response: %+v", resp)
		}
	})

	t.Run("user.purged invokes full atomic erasure in bound scope only", func(t *testing.T) {
		body := []byte(`{"type":"user.purged","user_id":"` + testUserAlice + `"}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/authkit", bytes.NewReader(body))
		signWebhookReq(req, "ak_msg_purge", now, body, secAlphaNew)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		if resp["ok"] != true || resp["action"] != "erased" {
			t.Fatalf("unexpected purge response: %+v", resp)
		}

		// Alpha profile is erased (tombstoned) and alpha behavior is erased.
		pAlpha, err := profStore.Get(context.Background(), testScopeA, testUserAlice)
		if err != nil {
			t.Fatalf("Get alpha profile: %v", err)
		}
		if pAlpha.ErasedAt == nil || len(pAlpha.Traits) != 0 {
			t.Fatalf("expected alpha profile erased, got %+v", pAlpha)
		}
		alphaBeh, _ := behStore.ListByUser(context.Background(), testScopeA, testUserAlice, behavior.ListOptions{Limit: 10})
		if len(alphaBeh) != 0 {
			t.Fatalf("expected 0 alpha behavior events after purge, got %d", len(alphaBeh))
		}

		// Beta scope MUST remain completely untouched!
		pBeta, err := profStore.Get(context.Background(), testScopeB, testUserAlice)
		if err != nil {
			t.Fatalf("Get beta profile: %v", err)
		}
		if pBeta.ErasedAt != nil || pBeta.Traits["username"] != "alice_beta" {
			t.Fatalf("beta profile was affected by alpha purge: %+v", pBeta)
		}
		betaBeh, _ := behStore.ListByUser(context.Background(), testScopeB, testUserAlice, behavior.ListOptions{Limit: 10})
		if len(betaBeh) != 1 {
			t.Fatalf("expected 1 beta behavior event untouched, got %d", len(betaBeh))
		}
	})

	t.Run("invalid signature and expired timestamp return 401", func(t *testing.T) {
		body := []byte(`{"type":"user.purged","user_id":"` + testUserAlice + `"}`)

		reqBad := httptest.NewRequest(http.MethodPost, "/v1/webhooks/authkit", bytes.NewReader(body))
		signWebhookReq(reqBad, "ak_bad", now, body, testWebhookSecret(t))
		recBad := httptest.NewRecorder()
		srv.ServeHTTP(recBad, reqBad)
		if recBad.Code != http.StatusUnauthorized {
			t.Fatalf("bad sig status = %d, want 401", recBad.Code)
		}

		reqStale := httptest.NewRequest(http.MethodPost, "/v1/webhooks/authkit", bytes.NewReader(body))
		signWebhookReq(reqStale, "ak_stale", now.Add(10*time.Minute), body, secAlphaNew)
		recStale := httptest.NewRecorder()
		srv.ServeHTTP(recStale, reqStale)
		if recStale.Code != http.StatusUnauthorized {
			t.Fatalf("stale ts status = %d, want 401", recStale.Code)
		}
	})
}

func TestWebhookConfigValidation(t *testing.T) {
	sharedSecret := testWebhookSecret(t)
	_, err := New(Config{
		Keys: []APIKey{{Scope: testScopeA, Role: RoleService, Secret: testSvcKey}},
		OpenRailsWebhooks: []OpenRailsWebhookConfig{
			{Scope: testScopeA, Secret: sharedSecret},
			{Scope: testScopeB, Secret: sharedSecret},
		},
	})
	if err == nil {
		t.Fatal("expected error when same webhook secret is bound to two different scopes")
	}

	_, err = New(Config{
		Keys: []APIKey{{Scope: testScopeA, Role: RoleService, Secret: testSvcKey}},
		AuthKitWebhooks: []AuthKitWebhookConfig{
			{Scope: testScopeA, Secret: "not_a_whsec_secret"},
		},
	})
	if err == nil {
		t.Fatal("expected error on invalid whsec_ secret")
	}
}
