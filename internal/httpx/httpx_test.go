package httpx

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestWriteJSONAndError(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteError(rec, http.StatusBadRequest, CodeInvalidRequest, "bad <input>")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if rec.Header().Get("Content-Type") != "application/json" || rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("unexpected headers: %v", rec.Header())
	}
	if strings.Contains(rec.Body.String(), `\u003c`) {
		t.Fatalf("HTML was escaped in JSON body: %s", rec.Body.String())
	}
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if env.Error.Code != CodeInvalidRequest || env.Error.Message != "bad <input>" {
		t.Fatalf("unexpected envelope: %+v", env)
	}
}

func TestReadBodyAndDecodeStrictJSON(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"ok"}`))
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	rec := httptest.NewRecorder()
	if !RequireJSON(rec, req) {
		t.Fatal("RequireJSON rejected valid content type")
	}
	raw, ok := ReadBody(rec, req, 1024, "too big", func(string, error) { t.Fatal("unexpected internal error") })
	if !ok {
		t.Fatal("ReadBody failed")
	}
	var dst struct {
		Name string `json:"name"`
	}
	if !DecodeStrictJSON(rec, raw, &dst) || dst.Name != "ok" {
		t.Fatalf("DecodeStrictJSON failed: %+v", dst)
	}

	// Unknown field rejected.
	rec2 := httptest.NewRecorder()
	if DecodeStrictJSON(rec2, []byte(`{"name":"ok","extra":1}`), &dst) || rec2.Code != http.StatusBadRequest {
		t.Fatalf("unknown field was not rejected: code=%d", rec2.Code)
	}

	// Oversized body rejected with 413.
	reqBig := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(strings.Repeat("x", 100)))
	recBig := httptest.NewRecorder()
	if _, ok := ReadBody(recBig, reqBig, 10, "too big", func(string, error) { t.Fatal("unexpected internal") }); ok || recBig.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body code=%d, want 413", recBig.Code)
	}
}

func TestHandleAuthError(t *testing.T) {
	errUnauth := errors.New("unauth")
	errForbid := errors.New("forbid")

	rec := httptest.NewRecorder()
	if HandleAuthError(rec, errUnauth, errUnauth, errForbid, nil) || rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth status = %d, want 401", rec.Code)
	}
	rec = httptest.NewRecorder()
	if HandleAuthError(rec, errForbid, errUnauth, errForbid, nil) || rec.Code != http.StatusForbidden {
		t.Fatalf("forbid status = %d, want 403", rec.Code)
	}
	called := false
	rec = httptest.NewRecorder()
	if HandleAuthError(rec, errors.New("boom"), errUnauth, errForbid, func(op string, _ error) { called = op == "identify" }) || !called {
		t.Fatal("unexpected error did not invoke onInternal")
	}
}

func TestParseWindow(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	spec := WindowSpec{
		StartParam:      "from",
		EndParam:        "to",
		DefaultRange:    "7d",
		DefaultEndToNow: true,
		Allow24h:        true,
		MaxRange:        366 * 24 * time.Hour,
	}
	from, to, r, err := ParseWindow("", "", "", now, spec)
	if err != nil || r != "7d" || !from.Equal(now.Add(-7*24*time.Hour)) || !to.Equal(now) {
		t.Fatalf("default window = (%v, %v, %q, %v)", from, to, r, err)
	}
	if _, _, _, err := ParseWindow("7d", now.Add(-time.Hour).Format(time.RFC3339), "", now, spec); err == nil {
		t.Fatal("expected error combining range with from")
	}

	outboxSpec := WindowSpec{
		StartParam:        "since",
		EndParam:          "before",
		AllowRangeWithEnd: true,
		AllowAll:          true,
		MaxRange:          365 * 24 * time.Hour,
		TimeLayout:        time.RFC3339,
	}
	since, before, r, err := ParseWindow("30d", "", now.Format(time.RFC3339), now, outboxSpec)
	if err != nil || r != "30d" || !since.Equal(now.Add(-30*24*time.Hour)) || !before.Equal(now) {
		t.Fatalf("outbox window = (%v, %v, %q, %v)", since, before, r, err)
	}
}
