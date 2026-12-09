package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

const testSecret = "whsec_test_signing_secret_0123456789abcdef"

func TestSignAndVerify(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	body := []byte(`{"id":"evt_1","type":"profile.updated","scope":"site-a","data":{"ok":true}}`)
	ts := now.Unix()
	sig := Sign(testSecret, ts, body)

	headers := http.Header{}
	headers.Set(HeaderTimestamp, strconv.FormatInt(ts, 10))
	headers.Set(HeaderSignature, sig)

	if err := VerifyAt(testSecret, headers, body, 5*time.Minute, now); err != nil {
		t.Fatalf("VerifyAt valid signature failed: %v", err)
	}

	// Default maxSkew (0 -> 5m) accepts skew up to 5 minutes.
	if err := VerifyAt(testSecret, headers, body, 0, now.Add(4*time.Minute+59*time.Second)); err != nil {
		t.Fatalf("VerifyAt within default skew failed: %v", err)
	}

	// Tampered body must fail.
	tampered := []byte(`{"id":"evt_1","type":"profile.updated","scope":"site-a","data":{"ok":false}}`)
	if err := VerifyAt(testSecret, headers, tampered, 5*time.Minute, now); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("tampered body: got %v, want ErrInvalidSignature", err)
	}

	// Wrong secret must fail.
	if err := VerifyAt("whsec_wrong_secret_0123456789", headers, body, 5*time.Minute, now); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong secret: got %v, want ErrInvalidSignature", err)
	}

	// Expired timestamp must fail.
	if err := VerifyAt(testSecret, headers, body, 5*time.Minute, now.Add(5*time.Minute+1*time.Second)); !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("expired timestamp: got %v, want ErrStaleTimestamp", err)
	}

	// Future timestamp beyond maxSkew must fail.
	if err := VerifyAt(testSecret, headers, body, 5*time.Minute, now.Add(-5*time.Minute-1*time.Second)); !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("future timestamp: got %v, want ErrStaleTimestamp", err)
	}

	// Missing timestamp header.
	noTS := http.Header{}
	noTS.Set(HeaderSignature, sig)
	if err := VerifyAt(testSecret, noTS, body, 5*time.Minute, now); !errors.Is(err, ErrMissingHeader) {
		t.Fatalf("missing timestamp: got %v, want ErrMissingHeader", err)
	}

	// Missing signature header.
	noSig := http.Header{}
	noSig.Set(HeaderTimestamp, strconv.FormatInt(ts, 10))
	if err := VerifyAt(testSecret, noSig, body, 5*time.Minute, now); !errors.Is(err, ErrMissingHeader) {
		t.Fatalf("missing signature: got %v, want ErrMissingHeader", err)
	}

	// Malformed timestamp header.
	badTS := http.Header{}
	badTS.Set(HeaderTimestamp, "not-a-number")
	badTS.Set(HeaderSignature, sig)
	if err := VerifyAt(testSecret, badTS, body, 5*time.Minute, now); !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("malformed timestamp: got %v, want ErrStaleTimestamp", err)
	}
}

func TestDispatcherDeliverHTTP(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		gotHeaders http.Header
		gotBody    []byte
		gotEvent   Event
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		gotHeaders = r.Header.Clone()
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		if err := json.Unmarshal(gotBody, &gotEvent); err != nil {
			t.Errorf("unmarshal body: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	d := NewDispatcher(DispatcherConfig{
		AllowLoopback: true,
		Timeout:       5 * time.Second,
		Now:           func() time.Time { return now },
	})

	ev := Event{
		ID:    "dlv_0193a6f2",
		Type:  "feedback.recorded",
		Scope: "site-main",
		Data:  json.RawMessage(`{"prompt":"cancellation"}`),
	}
	err := d.Deliver(context.Background(), Endpoint{URL: srv.URL, Secret: testSecret}, ev)
	if err != nil {
		t.Fatalf("Deliver failed: %v", err)
	}

	if got := gotHeaders.Get("Content-Type"); got != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", got)
	}
	if got := gotHeaders.Get(HeaderEvent); got != "feedback.recorded" {
		t.Fatalf("X-UI-Event = %q, want feedback.recorded", got)
	}
	if got := gotHeaders.Get(HeaderDeliveryID); got != "dlv_0193a6f2" {
		t.Fatalf("X-UI-Delivery-Id = %q, want dlv_0193a6f2", got)
	}
	if got := gotHeaders.Get(HeaderScope); got != "site-main" {
		t.Fatalf("X-UI-Scope = %q, want site-main", got)
	}
	if gotEvent.ID != ev.ID || gotEvent.Type != ev.Type || gotEvent.Scope != ev.Scope || !gotEvent.OccurredAt.Equal(now) {
		t.Fatalf("unexpected decoded event: %+v", gotEvent)
	}

	// Verify the received webhook using the public Verify API.
	if err := Verify(testSecret, gotHeaders, gotBody, DefaultMaxSkew); err != nil {
		t.Fatalf("Verify on delivered webhook failed: %v", err)
	}
}

func TestDispatcherValidationSSRFAndNoRedirects(t *testing.T) {
	// Default dispatcher blocks HTTP and loopback targets.
	strict := NewDispatcher(DispatcherConfig{})
	ev := Event{ID: "dlv_1", Type: "test.event", Scope: "site-a", Data: json.RawMessage(`{}`)}

	if err := strict.Deliver(context.Background(), Endpoint{URL: "http://127.0.0.1:9999/hook", Secret: testSecret}, ev); !errors.Is(err, ErrBlockedTarget) {
		t.Fatalf("loopback http: got %v, want ErrBlockedTarget", err)
	}
	if err := strict.Deliver(context.Background(), Endpoint{URL: "https://127.0.0.1:9999/hook", Secret: testSecret}, ev); !errors.Is(err, ErrBlockedTarget) {
		t.Fatalf("loopback https: got %v, want ErrBlockedTarget", err)
	}
	if err := strict.Deliver(context.Background(), Endpoint{URL: "https://localhost/hook", Secret: testSecret}, ev); !errors.Is(err, ErrBlockedTarget) {
		t.Fatalf("localhost https: got %v, want ErrBlockedTarget", err)
	}

	// Secret without whsec_ prefix rejected.
	if err := strict.Deliver(context.Background(), Endpoint{URL: "https://example.com/hook", Secret: "plain_secret"}, ev); !errors.Is(err, ErrInvalidEndpoint) {
		t.Fatalf("secret without whsec_: got %v, want ErrInvalidEndpoint", err)
	}

	// Redirects are never followed.
	redirectFollowed := false
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirectFollowed = true
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()

	d := NewDispatcher(DispatcherConfig{AllowLoopback: true})
	err := d.Deliver(context.Background(), Endpoint{URL: redirector.URL, Secret: testSecret}, ev)
	var delErr *DeliveryError
	if !errors.As(err, &delErr) || delErr.StatusCode != http.StatusFound || !errors.Is(err, ErrDeliveryFailed) {
		t.Fatalf("redirect response: got %v, want DeliveryError(302)", err)
	}
	if redirectFollowed {
		t.Fatal("dispatcher followed HTTP redirect")
	}
}
