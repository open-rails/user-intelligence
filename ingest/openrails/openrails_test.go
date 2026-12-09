package openrails

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/profiles"
)

type mockSink struct {
	behaviors  []behavior.EventInput
	profiles   []client.ProfileUpsert
	behaviorFn func(context.Context, ...behavior.EventInput) (client.EventBatchResult, error)
	profileFn  func(context.Context, client.ProfileUpsert) (profiles.Profile, error)
}

func (m *mockSink) RecordEvents(ctx context.Context, events ...behavior.EventInput) (client.EventBatchResult, error) {
	m.behaviors = append(m.behaviors, events...)
	if m.behaviorFn != nil {
		return m.behaviorFn(ctx, events...)
	}
	out := make([]behavior.Event, len(events))
	for i, e := range events {
		out[i] = behavior.Event{
			Event:          e.Event,
			UserID:         e.UserID,
			Subject:        e.Subject,
			Surface:        e.Surface,
			Value:          e.Value,
			ValueCurrency:  e.ValueCurrency,
			IdempotencyKey: e.IdempotencyKey,
			Properties:     e.Properties,
			OccurredAt:     e.OccurredAt,
		}
	}
	return client.EventBatchResult{
		Accepted: len(out),
		Rejected: []client.BatchRejection{},
		Events:   out,
	}, nil
}

func (m *mockSink) UpsertProfile(ctx context.Context, p client.ProfileUpsert) (profiles.Profile, error) {
	m.profiles = append(m.profiles, p)
	if m.profileFn != nil {
		return m.profileFn(ctx, p)
	}
	return profiles.Profile{UserID: p.UserID, Traits: p.Traits}, nil
}

func testSecret(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return SecretPrefix + base64.StdEncoding.EncodeToString(raw)
}

func signedHeaders(msgID string, ts time.Time, body []byte, secrets ...string) http.Header {
	h := http.Header{}
	h.Set(HeaderWebhookID, msgID)
	h.Set(HeaderWebhookTimestamp, strconv.FormatInt(ts.Unix(), 10))
	h.Set(HeaderWebhookSignature, SignWebhook(msgID, ts, body, secrets...))
	return h
}

func TestVerifyWebhook(t *testing.T) {
	active := testSecret(t)
	previous := testSecret(t)
	wrong := testSecret(t)
	now := time.Date(2026, 12, 9, 19, 30, 0, 0, time.UTC)
	body := []byte(`{"id":"evt_1","type":"payment.settled"}`)

	// Valid single secret.
	hdr := signedHeaders("msg_1", now, body, active)
	if err := VerifyWebhookAt(hdr, body, []string{active}, now, DefaultMaxSkew); err != nil {
		t.Fatalf("valid signature failed: %v", err)
	}

	// Dual-secret rotation header verifies against both active and previous.
	rotHdr := signedHeaders("msg_rot", now, body, active, previous)
	if err := VerifyWebhookAt(rotHdr, body, []string{active}, now, DefaultMaxSkew); err != nil {
		t.Fatalf("active rotation secret failed: %v", err)
	}
	if err := VerifyWebhookAt(rotHdr, body, []string{previous}, now, DefaultMaxSkew); err != nil {
		t.Fatalf("previous rotation secret failed: %v", err)
	}

	// Wrong secret fails.
	if err := VerifyWebhookAt(rotHdr, body, []string{wrong}, now, DefaultMaxSkew); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong secret err = %v, want ErrInvalidSignature", err)
	}

	// Tampered body fails.
	tampered := []byte(`{"id":"evt_1","type":"payment.settled","amount":"9999"}`)
	if err := VerifyWebhookAt(hdr, tampered, []string{active}, now, DefaultMaxSkew); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered body err = %v, want ErrInvalidSignature", err)
	}

	// Expired timestamp (older than 5m).
	oldTS := now.Add(-6 * time.Minute)
	oldHdr := signedHeaders("msg_old", oldTS, body, active)
	if err := VerifyWebhookAt(oldHdr, body, []string{active}, now, DefaultMaxSkew); !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("expired timestamp err = %v, want ErrStaleTimestamp", err)
	}

	// Future timestamp beyond skew.
	futureTS := now.Add(6 * time.Minute)
	futureHdr := signedHeaders("msg_future", futureTS, body, active)
	if err := VerifyWebhookAt(futureHdr, body, []string{active}, now, DefaultMaxSkew); !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("future timestamp err = %v, want ErrStaleTimestamp", err)
	}

	// Missing headers fail.
	if err := VerifyWebhookAt(http.Header{}, body, []string{active}, now, DefaultMaxSkew); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("missing headers err = %v, want ErrInvalidSignature", err)
	}

	// Invalid secret format fails.
	if err := VerifyWebhookAt(hdr, body, []string{"not-a-valid-secret"}, now, DefaultMaxSkew); !errors.Is(err, ErrInvalidSecret) {
		t.Fatalf("invalid secret err = %v, want ErrInvalidSecret", err)
	}
}

func TestMapAndIngestAllCommerceEvents(t *testing.T) {
	const userID = "19b55f14-408f-4cc3-bc72-a4028825ff19"
	occurred := time.Date(2026, 12, 9, 18, 0, 0, 0, time.UTC)

	tests := []struct {
		name           string
		event          Event
		wantKind       behavior.Kind
		wantSubjType   string
		wantSubjID     string
		wantProfile    bool
		wantSubStatus  string
		wantAtRisk     *bool
		wantBillingAct *bool
	}{
		{
			name: "checkout.succeeded flat",
			event: Event{
				ID:         "evt_chk_1",
				Type:       "checkout.succeeded",
				OccurredAt: occurred,
				UserID:     userID,
				ProductID:  "prod_pro",
				PriceID:    "price_monthly",
				Amount:     "29.99",
				Currency:   "usd",
				Metadata:   map[string]any{"campaign": "winter", "email": "secret@example.com"},
			},
			wantKind:     KindCommercePurchase,
			wantSubjType: "product",
			wantSubjID:   "prod_pro",
		},
		{
			name: "payment.succeeded",
			event: Event{
				ID:         "evt_pay_1",
				Type:       "payment.succeeded",
				OccurredAt: occurred,
				UserID:     userID,
				PaymentID:  "pay_123",
				Amount:     "19.99",
				Currency:   "USD",
			},
			wantKind:     KindCommercePurchase,
			wantSubjType: "payment",
			wantSubjID:   "pay_123",
		},
		{
			name: "payment.settled nested openrails envelope",
			event: Event{
				ID:         "evt_pay_2",
				MerchantID: "merchant-1",
				Type:       "payment.settled",
				OccurredAt: occurred,
				Data:       json.RawMessage(`{"payment_id":"pay_999","customer_id":"` + userID + `","amount":"49.00","currency":"EUR"}`),
			},
			wantKind:     KindCommercePurchase,
			wantSubjType: "payment",
			wantSubjID:   "pay_999",
		},
		{
			name: "invoice.paid",
			event: Event{
				ID:         "evt_inv_1",
				Type:       "invoice.paid",
				OccurredAt: occurred,
				CustomerID: userID,
				InvoiceID:  "in_42",
				Amount:     "15.00",
				Currency:   "USD",
			},
			wantKind:     KindCommercePurchase,
			wantSubjType: "invoice",
			wantSubjID:   "in_42",
		},
		{
			name: "checkout.session.completed",
			event: Event{
				ID:                "evt_cs_1",
				Type:              "checkout.session.completed",
				OccurredAt:        occurred,
				CustomerID:        userID,
				CheckoutSessionID: "cs_123",
				ProductIDs:        []string{"prod_alpha"},
				Amount:            "9.99",
				Currency:          "USD",
			},
			wantKind:     KindCommercePurchase,
			wantSubjType: "product",
			wantSubjID:   "prod_alpha",
		},
		{
			name: "subscription.created",
			event: Event{
				ID:             "evt_sub_1",
				Type:           "subscription.created",
				OccurredAt:     occurred,
				CustomerID:     userID,
				SubscriptionID: "sub_1",
				ProductID:      "prod_vip",
				Status:         "active",
			},
			wantKind:       KindCommerceSubscriptionStarted,
			wantSubjType:   "subscription",
			wantSubjID:     "sub_1",
			wantProfile:    true,
			wantSubStatus:  "active",
			wantAtRisk:     boolPtr(false),
			wantBillingAct: boolPtr(true),
		},
		{
			name: "subscription.activated",
			event: Event{
				ID:             "evt_sub_2",
				Type:           "subscription.activated",
				OccurredAt:     occurred,
				UserID:         userID,
				SubscriptionID: "sub_2",
				PlanKey:        "pro-annual",
			},
			wantKind:       KindCommerceSubscriptionStarted,
			wantSubjType:   "subscription",
			wantSubjID:     "sub_2",
			wantProfile:    true,
			wantSubStatus:  "active",
			wantAtRisk:     boolPtr(false),
			wantBillingAct: boolPtr(true),
		},
		{
			name: "subscription.renewed",
			event: Event{
				ID:             "evt_sub_3",
				Type:           "subscription.renewed",
				OccurredAt:     occurred,
				CustomerID:     userID,
				SubscriptionID: "sub_3",
				PlanKey:        "pro-monthly",
			},
			wantKind:       KindCommerceSubscriptionRenewed,
			wantSubjType:   "subscription",
			wantSubjID:     "sub_3",
			wantProfile:    true,
			wantSubStatus:  "active",
			wantAtRisk:     boolPtr(false),
			wantBillingAct: boolPtr(true),
		},
		{
			name: "subscription.canceled",
			event: Event{
				ID:             "evt_sub_4",
				Type:           "subscription.canceled",
				OccurredAt:     occurred,
				CustomerID:     userID,
				SubscriptionID: "sub_4",
				PlanKey:        "pro-monthly",
			},
			wantKind:       KindCommerceSubscriptionCanceled,
			wantSubjType:   "subscription",
			wantSubjID:     "sub_4",
			wantProfile:    true,
			wantSubStatus:  "canceled",
			wantBillingAct: boolPtr(false),
		},
		{
			name: "subscription.cancelled British spelling",
			event: Event{
				ID:             "evt_sub_5",
				Type:           "subscription.cancelled",
				OccurredAt:     occurred,
				UserID:         userID,
				SubscriptionID: "sub_5",
			},
			wantKind:       KindCommerceSubscriptionCanceled,
			wantSubjType:   "subscription",
			wantSubjID:     "sub_5",
			wantProfile:    true,
			wantSubStatus:  "canceled",
			wantBillingAct: boolPtr(false),
		},
		{
			name: "subscription.expired",
			event: Event{
				ID:             "evt_sub_6",
				Type:           "subscription.expired",
				OccurredAt:     occurred,
				UserID:         userID,
				SubscriptionID: "sub_6",
			},
			wantKind:       KindCommerceSubscriptionCanceled,
			wantSubjType:   "subscription",
			wantSubjID:     "sub_6",
			wantProfile:    true,
			wantSubStatus:  "canceled",
			wantBillingAct: boolPtr(false),
		},
		{
			name: "payment.failed",
			event: Event{
				ID:               "evt_pf_1",
				Type:             "payment.failed",
				OccurredAt:       occurred,
				CustomerID:       userID,
				PaymentAttemptID: "att_77",
				Reason:           "insufficient_funds",
				Amount:           "19.99",
				Currency:         "USD",
			},
			wantKind:     KindCommercePaymentFailed,
			wantSubjType: "payment_attempt",
			wantSubjID:   "att_77",
			wantProfile:  true,
			wantAtRisk:   boolPtr(true),
		},
		{
			name: "invoice.payment_failed",
			event: Event{
				ID:            "evt_ipf_1",
				Type:          "invoice.payment_failed",
				OccurredAt:    occurred,
				CustomerID:    userID,
				InvoiceID:     "in_88",
				FailureReason: "card_declined",
			},
			wantKind:     KindCommercePaymentFailed,
			wantSubjType: "invoice",
			wantSubjID:   "in_88",
			wantProfile:  true,
			wantAtRisk:   boolPtr(true),
		},
		{
			name: "refund.created",
			event: Event{
				ID:         "evt_ref_1",
				Type:       "refund.created",
				OccurredAt: occurred,
				UserID:     userID,
				PaymentID:  "pay_ref_1",
				Amount:     "10.00",
				Currency:   "USD",
			},
			wantKind:     KindCommerceRefund,
			wantSubjType: "payment",
			wantSubjID:   "pay_ref_1",
		},
		{
			name: "charge.refunded",
			event: Event{
				ID:         "evt_ref_2",
				Type:       "charge.refunded",
				OccurredAt: occurred,
				UserID:     userID,
				PaymentID:  "pay_ref_2",
				Amount:     "5.00",
				Currency:   "USD",
			},
			wantKind:     KindCommerceRefund,
			wantSubjType: "payment",
			wantSubjID:   "pay_ref_2",
		},
		{
			name: "payment.refunded openrails host event",
			event: Event{
				ID:         "evt_ref_3",
				Type:       "payment.refunded",
				OccurredAt: occurred,
				Data:       json.RawMessage(`{"payment_id":"pay_ref_3","customer_id":"` + userID + `","amount":"12.50","currency":"USD","reason":"requested_by_customer"}`),
			},
			wantKind:     KindCommerceRefund,
			wantSubjType: "payment",
			wantSubjID:   "pay_ref_3",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sink := &mockSink{}
			res, err := IngestEvent(context.Background(), sink, tc.event)
			if err != nil {
				t.Fatalf("IngestEvent error = %v", err)
			}
			if res.Ignored {
				t.Fatalf("expected ingested event, got ignored")
			}
			if res.EventKind != tc.wantKind {
				t.Fatalf("EventKind = %q, want %q", res.EventKind, tc.wantKind)
			}
			if len(sink.behaviors) != 1 {
				t.Fatalf("behaviors recorded = %d, want 1", len(sink.behaviors))
			}

			b := sink.behaviors[0]
			if b.Event != tc.wantKind {
				t.Errorf("behavior.Event = %q, want %q", b.Event, tc.wantKind)
			}
			if b.IdempotencyKey != tc.event.ID {
				t.Errorf("behavior.IdempotencyKey = %q, want %q", b.IdempotencyKey, tc.event.ID)
			}
			if b.Value != nil && tc.event.Currency != "" && b.ValueCurrency != strings.ToUpper(strings.TrimSpace(tc.event.Currency)) {
				t.Errorf("behavior.ValueCurrency = %q, want %q", b.ValueCurrency, strings.ToUpper(strings.TrimSpace(tc.event.Currency)))
			}
			if b.UserID != userID {
				t.Errorf("behavior.UserID = %q, want %q", b.UserID, userID)
			}
			if b.Subject == nil || b.Subject.System != SystemName || b.Subject.Type != tc.wantSubjType || b.Subject.ID != tc.wantSubjID {
				t.Errorf("behavior.Subject = %+v, want {System:%q Type:%q ID:%q}", b.Subject, SystemName, tc.wantSubjType, tc.wantSubjID)
			}

			// Verify domain validation accepts the mapped behavioral event.
			bWithScope := b
			bWithScope.Scope = "test-tenant"
			if _, err := behavior.Validate(bWithScope); err != nil {
				t.Fatalf("behavior.Validate failed: %v", err)
			}

			// Verify PII inside metadata was stripped.
			if md, ok := b.Properties["metadata"].(map[string]any); ok {
				if _, leaked := md["email"]; leaked {
					t.Errorf("PII key 'email' leaked into behavior properties metadata")
				}
			}

			if tc.wantProfile {
				if !res.ProfileUpdated || len(sink.profiles) != 1 {
					t.Fatalf("expected 1 profile update, got updated=%v count=%d", res.ProfileUpdated, len(sink.profiles))
				}
				p := sink.profiles[0]
				if _, err := profiles.ValidateTraits(p.Traits); err != nil {
					t.Fatalf("profiles.ValidateTraits failed: %v", err)
				}
				if tc.wantSubStatus != "" && p.Traits["subscription_status"] != tc.wantSubStatus {
					t.Errorf("subscription_status = %v, want %q", p.Traits["subscription_status"], tc.wantSubStatus)
				}
				if tc.wantAtRisk != nil && p.Traits["payment_at_risk"] != *tc.wantAtRisk {
					t.Errorf("payment_at_risk = %v, want %v", p.Traits["payment_at_risk"], *tc.wantAtRisk)
				}
				if tc.wantBillingAct != nil {
					if p.Billing == nil {
						t.Fatalf("expected Billing snapshot, got nil")
					}
					if _, err := profiles.ValidateBilling(*p.Billing); err != nil {
						t.Fatalf("profiles.ValidateBilling failed: %v", err)
					}
					if p.Billing.Active != *tc.wantBillingAct {
						t.Errorf("Billing.Active = %v, want %v", p.Billing.Active, *tc.wantBillingAct)
					}
				}
			} else if res.ProfileUpdated || len(sink.profiles) != 0 {
				t.Fatalf("expected no profile update, got updated=%v count=%d", res.ProfileUpdated, len(sink.profiles))
			}
		})
	}
}

func TestIngestEventEdgeCases(t *testing.T) {
	const userID = "19b55f14-408f-4cc3-bc72-a4028825ff19"

	t.Run("unknown event ignored cleanly", func(t *testing.T) {
		sink := &mockSink{}
		res, err := IngestEvent(context.Background(), sink, Event{
			ID:   "evt_unknown",
			Type: "incident.opened",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !res.Ignored {
			t.Fatalf("expected Ignored=true")
		}
		if len(sink.behaviors) != 0 || len(sink.profiles) != 0 {
			t.Fatalf("sink should not be called for ignored events")
		}
	})

	t.Run("missing user_id returns ErrMissingUserID", func(t *testing.T) {
		sink := &mockSink{}
		_, err := IngestEvent(context.Background(), sink, Event{
			ID:   "evt_no_user",
			Type: "payment.succeeded",
		})
		if !errors.Is(err, ErrMissingUserID) {
			t.Fatalf("err = %v, want ErrMissingUserID", err)
		}
	})

	t.Run("custom user resolver overrides missing user_id", func(t *testing.T) {
		sink := &mockSink{}
		res, err := IngestEvent(context.Background(), sink, Event{
			ID:        "evt_custom_user",
			Type:      "payment.succeeded",
			PaymentID: "pay_custom",
		}, WithUserResolver(func(context.Context, Event) (string, error) {
			return userID, nil
		}))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.UserID != userID || len(sink.behaviors) != 1 {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("erased profile skips profile upsert cleanly", func(t *testing.T) {
		sink := &mockSink{
			profileFn: func(context.Context, client.ProfileUpsert) (profiles.Profile, error) {
				return profiles.Profile{}, profiles.ErrErased
			},
		}
		res, err := IngestEvent(context.Background(), sink, Event{
			ID:             "evt_erased",
			Type:           "subscription.created",
			UserID:         userID,
			SubscriptionID: "sub_erased",
		})
		if err != nil {
			t.Fatalf("unexpected error on ErrErased: %v", err)
		}
		if !res.BehaviorRecorded || res.ProfileUpdated {
			t.Fatalf("got %+v, want BehaviorRecorded=true ProfileUpdated=false", res)
		}
	})

	t.Run("numeric json amount decodes cleanly", func(t *testing.T) {
		var evt Event
		raw := []byte(`{"id":"evt_num","type":"payment.succeeded","user_id":"` + userID + `","amount":1999,"currency":"usd"}`)
		if err := json.Unmarshal(raw, &evt); err != nil {
			t.Fatalf("unmarshal numeric amount: %v", err)
		}
		mapped, ok, err := MapEvent(evt, "")
		if err != nil || !ok {
			t.Fatalf("MapEvent failed: ok=%v err=%v", ok, err)
		}
		if mapped.Behavior.Value == nil || *mapped.Behavior.Value != 1999 || mapped.Behavior.ValueCurrency != "USD" || mapped.Behavior.IdempotencyKey != "evt_num" {
			t.Fatalf("unexpected mapped behavior: %+v", mapped.Behavior)
		}
	})
}

func TestWebhookHandlerEndToEnd(t *testing.T) {
	const userID = "19b55f14-408f-4cc3-bc72-a4028825ff19"
	secret := testSecret(t)
	now := time.Date(2026, 12, 9, 19, 30, 0, 0, time.UTC)

	sink := &mockSink{}
	h, err := NewWebhookHandler(WebhookConfig{
		Secret: secret,
		Sink:   sink,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewWebhookHandler: %v", err)
	}

	post := func(body []byte, ts time.Time, signWith string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
		if signWith != "" {
			req.Header = signedHeaders("msg_test", ts, body, signWith)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	t.Run("valid signed subscription.created ingests behavior and profile", func(t *testing.T) {
		body := []byte(`{"id":"evt_wh_1","type":"subscription.created","occurred_at":"2026-12-09T19:29:00Z","data":{"customer_id":"` + userID + `","subscription_id":"sub_wh_1","product_id":"prod_gold","status":"active"}}`)
		rec := post(body, now, secret)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["ingested"] != true || resp["profile_updated"] != true {
			t.Fatalf("unexpected response: %v", resp)
		}
		if len(sink.behaviors) != 1 || len(sink.profiles) != 1 {
			t.Fatalf("sink calls: behaviors=%d profiles=%d", len(sink.behaviors), len(sink.profiles))
		}
	})

	t.Run("unknown event returns 200 ignored", func(t *testing.T) {
		before := len(sink.behaviors)
		body := []byte(`{"id":"evt_wh_2","type":"event_log.updated","data":{"merchant_id":"m1","position":42}}`)
		rec := post(body, now, secret)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["ignored"] != true {
			t.Fatalf("expected ignored=true, got %v", resp)
		}
		if len(sink.behaviors) != before {
			t.Fatalf("sink should not have been called")
		}
	})

	t.Run("bad signature returns 401", func(t *testing.T) {
		body := []byte(`{"id":"evt_wh_3","type":"payment.succeeded","user_id":"` + userID + `"}`)
		rec := post(body, now, testSecret(t))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("expired timestamp returns 401", func(t *testing.T) {
		body := []byte(`{"id":"evt_wh_4","type":"payment.succeeded","user_id":"` + userID + `"}`)
		rec := post(body, now.Add(-10*time.Minute), secret)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("invalid JSON returns 400", func(t *testing.T) {
		body := []byte(`{not-json`)
		rec := post(body, now, secret)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("missing user_id on recognized event returns 400", func(t *testing.T) {
		body := []byte(`{"id":"evt_wh_5","type":"payment.succeeded"}`)
		rec := post(body, now, secret)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("oversized body returns 413", func(t *testing.T) {
		smallH, err := NewWebhookHandler(WebhookConfig{
			Secret:       secret,
			Sink:         sink,
			MaxBodyBytes: 64,
			Now:          func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWebhookHandler: %v", err)
		}
		body := []byte(`{"id":"` + strings.Repeat("a", 100) + `"}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
		req.Header = signedHeaders("msg_big", now, body, secret)
		rec := httptest.NewRecorder()
		smallH.ServeHTTP(rec, req)
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413", rec.Code)
		}
	})

	t.Run("GET returns 405", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/v1/webhooks/openrails", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
	})

	t.Run("multi-tenant SinkForScope routes by merchant_id", func(t *testing.T) {
		var gotScope string
		tenantSink := &mockSink{}
		multiH, err := NewWebhookHandler(WebhookConfig{
			Secret: secret,
			SinkForScope: func(_ context.Context, scope string) (Sink, error) {
				gotScope = scope
				return tenantSink, nil
			},
			Now: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWebhookHandler: %v", err)
		}
		body := []byte(`{"id":"evt_mt_1","merchant_id":"tenant-alpha","type":"payment.succeeded","user_id":"` + userID + `","payment_id":"pay_mt_1"}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
		req.Header = signedHeaders("msg_mt", now, body, secret)
		rec := httptest.NewRecorder()
		multiH.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if gotScope != "tenant-alpha" || len(tenantSink.behaviors) != 1 {
			t.Fatalf("gotScope=%q behaviors=%d", gotScope, len(tenantSink.behaviors))
		}
	})
}

func boolPtr(v bool) *bool { return &v }
