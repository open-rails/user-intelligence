package journey

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type stubRecorder struct {
	recorded   []EventInput
	identified []struct{ scope, visitor, user string }
}

func (s *stubRecorder) Record(_ context.Context, in EventInput) (Event, error) {
	ev, err := Validate(in)
	if err != nil {
		return Event{}, err
	}
	ev.ID = "0193a6f2-0000-7000-8000-000000000001"
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	}
	s.recorded = append(s.recorded, in)
	return ev, nil
}

func (s *stubRecorder) Identify(_ context.Context, scope, visitorToken, userID string) (int64, error) {
	if _, err := ValidateScope(scope); err != nil {
		return 0, err
	}
	if _, err := ValidateVisitorToken(visitorToken); err != nil {
		return 0, err
	}
	uid, err := ValidateUserID(userID)
	if err != nil {
		return 0, err
	}
	s.identified = append(s.identified, struct{ scope, visitor, user string }{scope, visitorToken, uid})
	return 2, nil
}

func postJSON(h http.Handler, path string, body any) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req := httptest.NewRequest(http.MethodPost, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestHandlerEventsBrowserKindsAndCacheControl(t *testing.T) {
	rec := &stubRecorder{}
	h := Handler(rec, func(_ *http.Request) (Viewer, error) {
		return Viewer{
			Scope:       "site-main",
			Country:     "US",
			DeviceClass: DeviceDesktop,
		}, nil
	})

	for _, kind := range BrowserEventKinds {
		rr := postJSON(h, "/events", map[string]any{
			"kind":        kind,
			"visitor_id":  "visitor-token-abc123",
			"signed_in":   false,
			"path":        "/pricing",
			"product_key": "pro",
			"attribution": map[string]any{"source": "google", "campaign": "q4"},
			"properties":  map[string]any{"cta": "buy_now"},
		})
		if rr.Code != http.StatusAccepted {
			t.Fatalf("kind %s: status = %d, body = %s", kind, rr.Code, rr.Body.String())
		}
		if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("kind %s: Cache-Control = %q, want no-store", kind, cc)
		}
	}
	if len(rec.recorded) != 4 {
		t.Fatalf("recorded %d events, want 4", len(rec.recorded))
	}
	if rec.recorded[0].Scope != "site-main" || rec.recorded[0].Country != "US" || rec.recorded[0].DeviceClass != DeviceDesktop {
		t.Fatalf("viewer context not propagated: %+v", rec.recorded[0])
	}
}

func TestHandlerRejectsBillingKindsEmptyIdentityAndUnknownFields(t *testing.T) {
	rec := &stubRecorder{}
	h := Handler(rec, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main"}, nil
	})

	for _, kind := range BillingEventKinds {
		rr := postJSON(h, "/events", map[string]any{
			"kind":       kind,
			"visitor_id": "visitor-token-abc123",
		})
		if rr.Code != http.StatusBadRequest {
			t.Errorf("billing kind %s: status = %d, want 400", kind, rr.Code)
		}
		if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
			t.Errorf("billing kind %s: Cache-Control = %q, want no-store", kind, cc)
		}
	}

	// Empty identity (anonymous viewer + no visitor_id).
	rr := postJSON(h, "/events", map[string]any{
		"kind": KindPageViewed,
	})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("empty identity: status = %d, want 400", rr.Code)
	}

	// Short / predictable visitor_id rejected with 400.
	rr = postJSON(h, "/events", map[string]any{
		"kind":       KindPageViewed,
		"visitor_id": "1",
	})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("short visitor_id: status = %d, want 400", rr.Code)
	}

	// Browser-supplied checkout_session_id rejected with 400.
	rr = postJSON(h, "/events", map[string]any{
		"kind":                KindPageViewed,
		"visitor_id":          "visitor-token-abc123",
		"checkout_session_id": "cs_spoofed_123",
	})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("browser checkout_session_id: status = %d, want 400", rr.Code)
	}

	// Unknown / raw IP top-level field rejected by DisallowUnknownFields.
	rr = postJSON(h, "/events", map[string]any{
		"kind":       KindPageViewed,
		"visitor_id": "visitor-token-abc123",
		"ip":         "203.0.113.1",
	})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("unknown ip field: status = %d, want 400", rr.Code)
	}

	// Raw IP inside properties rejected by Validate.
	rr = postJSON(h, "/events", map[string]any{
		"kind":       KindPageViewed,
		"visitor_id": "visitor-token-abc123",
		"properties": map[string]any{"client_ip": "203.0.113.1"},
	})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("client_ip in properties: status = %d, want 400", rr.Code)
	}

	if len(rec.recorded) != 0 {
		t.Fatalf("unexpectedly recorded %d events", len(rec.recorded))
	}
}

func TestHandlerIdentifyRequiresAuth(t *testing.T) {
	rec := &stubRecorder{}
	var currentUser string
	h := Handler(rec, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main", UserID: currentUser}, nil
	})

	// Anonymous viewer rejected with 401.
	rr := postJSON(h, "/identify", map[string]any{"visitor_id": "visitor-token-0001"})
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous identify: status = %d, want 401", rr.Code)
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}

	// Signed-in user without visitor_id rejected with 400.
	currentUser = testUserA
	rr = postJSON(h, "/identify", map[string]any{"visitor_id": "  "})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("empty visitor_id: status = %d, want 400", rr.Code)
	}

	// Signed-in user with short visitor_id rejected with 400.
	rr = postJSON(h, "/identify", map[string]any{"visitor_id": "vis-1"})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("short visitor_id on identify: status = %d, want 400", rr.Code)
	}

	// Signed-in user with high-entropy visitor_id succeeds with 204 No Content.
	rr = postJSON(h, "/identify", map[string]any{"visitor_id": "visitor-token-0001"})
	if rr.Code != http.StatusNoContent {
		t.Fatalf("authenticated identify: status = %d, want 204, body = %s", rr.Code, rr.Body.String())
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	if len(rec.identified) != 1 || rec.identified[0].user != testUserA || rec.identified[0].visitor != "visitor-token-0001" {
		t.Fatalf("unexpected identify calls: %+v", rec.identified)
	}
}

func TestHandlerDerivesSignedInStrictlyServerSide(t *testing.T) {
	rec := &stubRecorder{}
	var currentUser string
	h := Handler(rec, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main", UserID: currentUser}, nil
	})

	// Anonymous caller trying to spoof signed_in: true is recorded as SignedIn=false.
	rr := postJSON(h, "/events", map[string]any{
		"kind":       KindPageViewed,
		"visitor_id": "visitor-token-spoof-1",
		"signed_in":  true,
	})
	if rr.Code != http.StatusAccepted {
		t.Fatalf("anonymous event with signed_in=true: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if rec.recorded[0].SignedIn {
		t.Fatal("anonymous caller spoofed signed_in=true")
	}

	// Signed-in caller passing signed_in: false is recorded as SignedIn=true.
	currentUser = testUserA
	rr = postJSON(h, "/events", map[string]any{
		"kind":       KindPageViewed,
		"visitor_id": "visitor-token-spoof-1",
		"signed_in":  false,
	})
	if rr.Code != http.StatusAccepted {
		t.Fatalf("authenticated event with signed_in=false: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if !rec.recorded[1].SignedIn {
		t.Fatal("authenticated caller had signed_in overridden to false")
	}
}
