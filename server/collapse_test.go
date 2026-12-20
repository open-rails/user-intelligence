package server

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/activity"
)

type spyActivityWriter struct {
	mu   sync.Mutex
	rows map[string][]activity.Row
}

func (w *spyActivityWriter) Add(scope string, rows ...activity.Row) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.rows == nil {
		w.rows = make(map[string][]activity.Row)
	}
	w.rows[scope] = append(w.rows[scope], rows...)
}

func (w *spyActivityWriter) Start()                     {}
func (w *spyActivityWriter) Flush(context.Context) error { return nil }
func (w *spyActivityWriter) Close(context.Context) error { return nil }

func TestOpenRailsWebhookRoutesThroughActivityWriter(t *testing.T) {
	now := time.Date(2026, 12, 16, 18, 0, 0, 0, time.UTC)
	secret := testWebhookSecret(t)
	profStore := newMemProfileStore()
	behStore := newMemBehaviorStore()
	aw := &spyActivityWriter{}

	srv, err := New(Config{
		Keys:           []APIKey{{Scope: testScopeA, Role: RoleService, Secret: testSvcKey}},
		Profiles:       profStore,
		Behavior:       behStore,
		ActivityWriter: aw,
		Now:            func() time.Time { return now },
		OpenRailsWebhooks: []OpenRailsWebhookConfig{
			{Scope: testScopeA, Secret: secret},
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	body, err := json.Marshal(map[string]any{
		"type":      "subscription.activated",
		"timestamp": now.Format(time.RFC3339),
		"data": map[string]any{
			"user_id": testUserAlice,
			"plan":    "pro_monthly",
			"status":  "active",
		},
	})
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/openrails", bytes.NewReader(body))
	signWebhookReq(req, "msg_clickhouse_route_1", now, body, secret)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/webhooks/openrails = %d (%s), want 200", rec.Code, rec.Body.String())
	}

	aw.mu.Lock()
	gotRows := append([]activity.Row(nil), aw.rows[testScopeA]...)
	aw.mu.Unlock()
	if len(gotRows) != 1 {
		t.Fatalf("expected 1 ClickHouse activity row from OpenRails webhook, got %d (%+v)", len(gotRows), gotRows)
	}
	behStore.mu.Lock()
	pgEvents := len(behStore.events)
	behStore.mu.Unlock()
	if pgEvents != 0 {
		t.Fatalf("expected 0 Postgres behavior_events writes when ActivityWriter attached, got %d", pgEvents)
	}
}
