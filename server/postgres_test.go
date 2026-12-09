package server

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	userintelligence "github.com/open-rails/user-intelligence"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
)

func postgresTestServer(t *testing.T) (*pgxpool.Pool, string, *httptest.Server) {
	t.Helper()
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL server integration tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "crm_srv_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})
	if err := userintelligence.Migrate(t.Context(), pool, schema); err != nil {
		t.Fatal(err)
	}

	srv, err := NewPostgres(PostgresConfig{
		Pool:   pool,
		Schema: schema,
		Keys: []APIKey{
			{Scope: testScopeA, Secret: testSvcKey, Role: RoleService, Name: "service"},
			{Scope: testScopeA, Secret: testIngestKey, Role: RoleIngest, Name: "ingest"},
			{Scope: testScopeA, Secret: testAdminKey, Role: RoleAdmin, Name: "admin"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv)
	t.Cleanup(ts.Close)
	return pool, schema, ts
}

func TestPostgresStandaloneLifecycleAndAtomicErasure(t *testing.T) {
	pool, schema, ts := postgresTestServer(t)

	// /readyz pings real Postgres.
	resp := doReq(t, http.MethodGet, ts.URL+"/readyz", "", nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /readyz = %d, want 200", resp.StatusCode)
	}

	visitorTok := "pg_test_visitor_token_9876543210"

	// 1. Seed profile.
	resp = doReq(t, http.MethodPut, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"traits":  map[string]any{"locale": "ja"},
		"billing": map[string]any{"status": "active", "plan_key": "pro", "active": true},
		"consent": map[string]any{"email_marketing": true, "proactive_outreach": true},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT profile = %d", resp.StatusCode)
	}

	// 2. Seed anonymous behavior event + identify -> links visitor_hash to Alice.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/behavior/events", testIngestKey, nil, map[string]any{
		"kind":       "content_viewed",
		"visitor_id": visitorTok,
		"subject":    map[string]any{"system": "contentkit", "type": "post", "id": "post_99"},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST behavior event = %d", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/behavior/identify", testSvcKey, nil, map[string]any{
		"user_id":       testUserAlice,
		"visitor_token": visitorTok,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST behavior identify = %d", resp.StatusCode)
	}

	// 3. Seed journey event + identify.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/journey/events", testIngestKey, nil, map[string]any{
		"kind":       "page_viewed",
		"visitor_id": visitorTok,
		"path":       "/pricing",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST journey event = %d", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/journey/identify", testSvcKey, map[string]string{
		HeaderUserID: testUserAlice,
	}, map[string]any{"visitor_id": visitorTok})
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("POST journey identify = %d", resp.StatusCode)
	}

	// 4. Seed feedback.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/feedback", testSvcKey, nil, map[string]any{
		"customer_id": testUserAlice,
		"prompt":      "cancellation",
		"text":        "Leaving for now",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST feedback = %d", resp.StatusCode)
	}

	// 5. Seed poll + anonymous pre-login vote using the same visitor token + authenticated vote on another poll.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/admin/polls/questions", testAdminKey, nil, map[string]any{
		"question": "Pick one",
		"options":  []map[string]any{{"label": "A"}, {"label": "B"}},
	})
	var poll polls.Question
	_ = json.NewDecoder(resp.Body).Decode(&poll)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST admin poll = %d", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/polls/questions/"+poll.ID+"/vote", testIngestKey, nil, map[string]any{
		"option_ids": []string{poll.Options[0].ID},
		"visitor_id": visitorTok,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST anon poll vote = %d", resp.StatusCode)
	}

	// 6. Execute atomic cross-subsystem GDPR erasure.
	resp = doReq(t, http.MethodDelete, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"email": "alice@example.com",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE profile = %d, want 204", resp.StatusCode)
	}

	// Verify profile tombstone & wiped traits.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, nil)
	var erasedProfile profiles.Profile
	_ = json.NewDecoder(resp.Body).Decode(&erasedProfile)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || erasedProfile.ErasedAt == nil || len(erasedProfile.Traits) != 0 || erasedProfile.Billing.Active {
		t.Fatalf("profile not properly erased: %+v", erasedProfile)
	}

	// Verify behavior events erased.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/behavior/users/"+testUserAlice+"/events", testSvcKey, nil, nil)
	var behList struct {
		Events []behavior.Event `json:"events"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&behList)
	resp.Body.Close()
	if len(behList.Events) != 0 {
		t.Fatalf("expected 0 behavior events after erasure, got %d", len(behList.Events))
	}

	// Verify feedback text blanked and new feedback fenced (403).
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/feedback?customer_id="+testUserAlice, testAdminKey, nil, nil)
	var fbPage feedback.Page
	_ = json.NewDecoder(resp.Body).Decode(&fbPage)
	resp.Body.Close()
	if len(fbPage.Answers) != 1 || fbPage.Answers[0].Text != "" || fbPage.Answers[0].ErasedAt == nil {
		t.Fatalf("feedback not blanked after erasure: %+v", fbPage)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/feedback", testSvcKey, nil, map[string]any{
		"customer_id": testUserAlice,
		"prompt":      "cancellation",
		"text":        "Should be fenced",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("POST feedback after erasure = %d, want 403", resp.StatusCode)
	}

	// Verify anonymous pre-login poll vote was also erased via visitor_hash stitching!
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/admin/polls/questions/"+poll.ID, testAdminKey, nil, nil)
	var pollAfter polls.Question
	_ = json.NewDecoder(resp.Body).Decode(&pollAfter)
	resp.Body.Close()
	if pollAfter.TotalVoters != 0 || pollAfter.TotalVotes != 0 {
		t.Fatalf("expected poll anonymous visitor vote erased, got voters=%d votes=%d", pollAfter.TotalVoters, pollAfter.TotalVotes)
	}

	// Verify journey_events row count is 0 in schema.
	var jrnCount int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM `+pgx.Identifier{schema, "journey_events"}.Sanitize()+` WHERE scope=$1`, testScopeA).Scan(&jrnCount); err != nil {
		t.Fatal(err)
	}
	if jrnCount != 0 {
		t.Fatalf("expected 0 journey_events after erasure, got %d", jrnCount)
	}
}
