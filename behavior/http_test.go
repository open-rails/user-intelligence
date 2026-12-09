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

	// 1. Anonymous POST /events with high-entropy visitor_id succeeds (202).
	currentViewer = Viewer{Scope: "site-one"}
	w := post("/events", `{"kind":"content_viewed","visitor_id":"`+vtok+`","subject":{"system":"contentkit","type":"content","id":"cnt_1"},"surface":"web","value":1,"properties":{"tag":"art","ip":"1.2.3.4"}}`, "application/json")
	if w.Code != http.StatusAccepted {
		t.Fatalf("anon POST /events = %d (%s), want 202", w.Code, w.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || resp["id"] == "" {
		t.Fatalf("unexpected 202 body: %s", w.Body.String())
	}
	if rec.lastEvent.Scope != "site-one" || rec.lastEvent.UserID != "" || rec.lastEvent.VisitorToken != vtok {
		t.Fatalf("unexpected recorded input: %+v", rec.lastEvent)
	}

	// 2. Strict JSON rejects unknown fields (including spoofed user_id or scope!).
	w = post("/events", `{"kind":"page_viewed","visitor_id":"`+vtok+`","user_id":"`+alice+`"}`, "application/json")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("spoofed user_id = %d, want 400", w.Code)
	}
	w = post("/events", `{"kind":"page_viewed","visitor_id":"`+vtok+`","scope":"other"}`, "application/json")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("spoofed scope = %d, want 400", w.Code)
	}

	// 3. Low-entropy / short / whitespace visitor_id rejected with 400.
	for _, bad := range []string{"short", "vis_0123456789ab space", " " + vtok} {
		w = post("/events", `{"kind":"page_viewed","visitor_id":"`+bad+`"}`, "application/json")
		if w.Code != http.StatusBadRequest {
			t.Errorf("bad visitor_id %q = %d, want 400", bad, w.Code)
		}
	}

	// 4. Non-JSON Content-Type rejected with 415.
	w = post("/events", `{"kind":"page_viewed","visitor_id":"`+vtok+`"}`, "text/plain")
	if w.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("text/plain = %d, want 415", w.Code)
	}

	// 5. POST /identify rejects unauthenticated requests with 401.
	currentViewer = Viewer{Scope: "site-one"}
	w = post("/identify", `{"visitor_id":"`+vtok+`"}`, "application/json")
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("anon POST /identify = %d, want 401", w.Code)
	}

	// 6. Authenticated POST /identify succeeds with 204 and passes (scope, userID, visitorToken).
	currentViewer = Viewer{Scope: "site-one", UserID: strings.ToUpper(alice)}
	w = post("/identify", `{"visitor_id":"`+vtok+`"}`, "application/json")
	if w.Code != http.StatusNoContent {
		t.Fatalf("auth POST /identify = %d (%s), want 204", w.Code, w.Body.String())
	}
	if rec.lastIdentifyScope != "site-one" || rec.lastIdentifyUser != alice || rec.lastIdentifyTok != vtok {
		t.Fatalf("unexpected Identify args: scope=%q user=%q tok=%q", rec.lastIdentifyScope, rec.lastIdentifyUser, rec.lastIdentifyTok)
	}

	// 7. Authenticated POST /events uses server-derived UserID even without visitor_id.
	w = post("/events", `{"kind":"checkout_started","surface":"checkout"}`, "application/json")
	if w.Code != http.StatusAccepted {
		t.Fatalf("auth POST /events = %d (%s), want 202", w.Code, w.Body.String())
	}
	if rec.lastEvent.UserID != alice || rec.lastEvent.VisitorToken != "" {
		t.Fatalf("unexpected auth event input: %+v", rec.lastEvent)
	}

	// 8. Unknown route returns 404 JSON.
	w = post("/unknown", `{}`, "application/json")
	if w.Code != http.StatusNotFound {
		t.Fatalf("unknown route = %d, want 404", w.Code)
	}
}
