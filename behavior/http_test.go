package behavior

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type fakeRecorder struct {
	lastEvent         EventInput
	lastIdentifyScope string
	lastIdentifyUser  string
	lastIdentifyTok   string
	recordCalls       int
	identifyCalls     int
}

func (f *fakeRecorder) Record(_ context.Context, in EventInput) (Event, error) {
	f.recordCalls++
	f.lastEvent = in
	ev, err := Validate(in)
	if err != nil {
		return Event{}, err
	}
	ev.ID = "0194b4a0-0000-7000-8000-000000000001"
	ev.OccurredAt = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	return ev, nil
}

func (f *fakeRecorder) Identify(_ context.Context, scope, userID, visitorToken string) (int64, error) {
	f.identifyCalls++
	f.lastIdentifyScope = scope
	f.lastIdentifyUser = userID
	f.lastIdentifyTok = visitorToken
	if _, err := ValidateVisitorToken(visitorToken); err != nil {
		return 0, err
	}
	return 3, nil
}

func TestHandlerEventsAndIdentify(t *testing.T) {
	const (
		alice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
		vtok  = "vis_0123456789abcdef0123456789abcdef"
	)

	rec := &fakeRecorder{}
	var currentViewer Viewer
	var identifyErr error
	h := Handler(rec, func(_ *http.Request) (Viewer, error) {
		return currentViewer, identifyErr
	})

	post := func(path, body, contentType string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	// 1. Anonymous POST /events with high-entropy anonymous_id succeeds (202)
	//    and sets SkipVisitorLinkResolve=true and SignedIn=false.
	currentViewer = Viewer{Scope: "site-one", Country: "JP", DeviceClass: DeviceMobile}
	w := post("/events", `{"event":"content_viewed","anonymous_id":"`+vtok+`","item_id":"cnt_1","idempotency_key":"idem_1","request_id":"req_1","position":2,"surface":"web","value":1,"value_currency":"usd","path":"/items/1","utm_source":"google","properties":{"tag":"art","ip":"1.2.3.4"}}`, "application/json")
	if w.Code != http.StatusAccepted {
		t.Fatalf("anon POST /events = %d (%s), want 202", w.Code, w.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || resp["id"] == "" {
		t.Fatalf("unexpected 202 body: %s", w.Body.String())
	}
	if rec.lastEvent.Scope != "site-one" || rec.lastEvent.UserID != "" || rec.lastEvent.AnonymousID != vtok {
		t.Fatalf("unexpected recorded input: %+v", rec.lastEvent)
	}
	if !rec.lastEvent.SkipVisitorLinkResolve || rec.lastEvent.SignedIn {
		t.Fatalf("anonymous browser event must set SkipVisitorLinkResolve=true and SignedIn=false: %+v", rec.lastEvent)
	}
	if rec.lastEvent.Country != "JP" || rec.lastEvent.DeviceClass != DeviceMobile || rec.lastEvent.ItemID != "cnt_1" || rec.lastEvent.IdempotencyKey != "idem_1" || rec.lastEvent.RequestID != "req_1" {
		t.Fatalf("missing unified fields on recorded input: %+v", rec.lastEvent)
	}

	// 2. Strict JSON rejects unknown fields (including spoofed user_id or scope!).
	w = post("/events", `{"event":"page_viewed","anonymous_id":"`+vtok+`","user_id":"`+alice+`"}`, "application/json")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("spoofed user_id = %d, want 400", w.Code)
	}
	w = post("/events", `{"event":"page_viewed","anonymous_id":"`+vtok+`","scope":"other"}`, "application/json")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("spoofed scope = %d, want 400", w.Code)
	}

	// 3. Server-only checkout_session_id rejected with 400 on browser POST /events.
	w = post("/events", `{"event":"checkout_started","anonymous_id":"`+vtok+`","checkout_session_id":"cs_spoof"}`, "application/json")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("checkout_session_id from browser = %d, want 400", w.Code)
	}

	// 4. Low-entropy / short / whitespace anonymous_id rejected with 400.
	for _, bad := range []string{"short", "vis_0123456789ab space", " " + vtok} {
		w = post("/events", `{"event":"page_viewed","anonymous_id":"`+bad+`"}`, "application/json")
		if w.Code != http.StatusBadRequest {
			t.Errorf("bad anonymous_id %q = %d, want 400", bad, w.Code)
		}
	}

	// 5. Non-JSON Content-Type rejected with 415.
	w = post("/events", `{"event":"page_viewed","anonymous_id":"`+vtok+`"}`, "text/plain")
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain = %d, want 415", w.Code)
	}

	// 6. POST /identify rejects unauthenticated requests with 401.
	currentViewer = Viewer{Scope: "site-one"}
	w = post("/identify", `{"anonymous_id":"`+vtok+`"}`, "application/json")
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("anon POST /identify = %d, want 401", w.Code)
	}

	// 7. Authenticated POST /identify succeeds with 204 and passes (scope, userID, anonymousID).
	currentViewer = Viewer{Scope: "site-one", UserID: strings.ToUpper(alice)}
	w = post("/identify", `{"anonymous_id":"`+vtok+`"}`, "application/json")
	if w.Code != http.StatusNoContent {
		t.Fatalf("auth POST /identify = %d (%s), want 204", w.Code, w.Body.String())
	}
	if rec.lastIdentifyScope != "site-one" || rec.lastIdentifyUser != alice || rec.lastIdentifyTok != vtok {
		t.Fatalf("unexpected Identify args: scope=%q user=%q tok=%q", rec.lastIdentifyScope, rec.lastIdentifyUser, rec.lastIdentifyTok)
	}

	// 8. Authenticated POST /events uses server-derived UserID and sets SignedIn=true, SkipVisitorLinkResolve=false.
	w = post("/events", `{"event":"checkout_started","surface":"checkout"}`, "application/json")
	if w.Code != http.StatusAccepted {
		t.Fatalf("auth POST /events = %d (%s), want 202", w.Code, w.Body.String())
	}
	if rec.lastEvent.UserID != alice || rec.lastEvent.AnonymousID != "" || !rec.lastEvent.SignedIn || rec.lastEvent.SkipVisitorLinkResolve {
		t.Fatalf("unexpected auth event input: %+v", rec.lastEvent)
	}

	// 9. Unknown route returns 404 JSON.
	w = post("/unknown", `{}`, "application/json")
	if w.Code != http.StatusNotFound {
		t.Fatalf("unknown route = %d, want 404", w.Code)
	}

	// 10. ServerOnly events (e.g. checkout_paid, commerce.purchase) rejected with 403 forbidden on browser POST /events.
	for _, evName := range []string{"checkout_paid", "commerce.purchase", "checkout_created"} {
		w = post("/events", `{"event":"`+evName+`","surface":"checkout"}`, "application/json")
		if w.Code != http.StatusForbidden {
			t.Fatalf("browser %s = %d (%s), want 403", evName, w.Code, w.Body.String())
		}
		var errResp struct {
			Error struct {
				Code string `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &errResp); err != nil || errResp.Error.Code != CodeForbidden {
			t.Fatalf("browser %s error body = %s, want code=%q", evName, w.Body.String(), CodeForbidden)
		}
	}
}

func TestHandlerStrictSchemaAndCustomServerOnly(t *testing.T) {
	const vtok = "vis_0123456789abcdef0123456789abcdef"
	sc, err := NewSchema(SchemaSpec{
		Strict: true,
		Rules: []EventRule{
			{Event: "custom_click", Signal: SignalStep},
			{Event: "custom_billing", Signal: SignalConversion, Weight: 5.0, ServerOnly: true},
		},
	})
	if err != nil {
		t.Fatalf("NewSchema: %v", err)
	}
	rec := &fakeRecorder{}
	h := Handler(rec, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-one"}, nil
	}, WithEventSchema(sc))

	post := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	// Unregistered event rejected with 400 in strict mode.
	w := post(`{"event":"typo_event","anonymous_id":"` + vtok + `"}`)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("strict unregistered = %d (%s), want 400", w.Code, w.Body.String())
	}

	// Registered browser-allowed custom event accepted with 202.
	w = post(`{"event":"custom_click","anonymous_id":"` + vtok + `"}`)
	if w.Code != http.StatusAccepted {
		t.Fatalf("strict registered custom_click = %d (%s), want 202", w.Code, w.Body.String())
	}

	// Registered ServerOnly custom event rejected with 403 forbidden.
	w = post(`{"event":"custom_billing","anonymous_id":"` + vtok + `"}`)
	if w.Code != http.StatusForbidden {
		t.Fatalf("strict custom_billing = %d (%s), want 403", w.Code, w.Body.String())
	}
}
