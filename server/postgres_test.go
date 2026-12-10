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
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/feedback"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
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

	// 2. Seed anonymous event + identify -> links visitor_hash to Alice.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"event":        "content_viewed",
		"anonymous_id": visitorTok,
		"subject":      map[string]any{"system": "contentkit", "type": "post", "id": "post_99"},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST event = %d", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/identify", testSvcKey, nil, map[string]any{
		"user_id":      testUserAlice,
		"anonymous_id": visitorTok,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST identify = %d", resp.StatusCode)
	}

	// 3. Seed funnel events into unified stream and evaluate a 2-step funnel.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"event":        "page_viewed",
		"anonymous_id": visitorTok,
		"path":         "/pricing",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST funnel page_viewed event = %d", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testIngestKey, nil, map[string]any{
		"event":        "cta_clicked",
		"anonymous_id": visitorTok,
		"path":         "/pricing",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST funnel cta_clicked event = %d", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/funnels/evaluate", testAdminKey, nil, map[string]any{
		"steps": []map[string]any{
			{"name": "Pricing", "event": "page_viewed", "path": "/pricing"},
			{"name": "CTA", "event": "cta_clicked"},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST funnels/evaluate = %d", resp.StatusCode)
	}
	var funnelOut struct {
		Steps []struct {
			Actors int64 `json:"actors"`
		} `json:"steps"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&funnelOut)
	resp.Body.Close()
	if len(funnelOut.Steps) != 2 || funnelOut.Steps[0].Actors != 1 || funnelOut.Steps[1].Actors != 1 {
		t.Fatalf("expected 1 funnel actor across both steps before erasure, got %+v", funnelOut)
	}

	// 4. Seed feedback.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/feedback", testSvcKey, nil, map[string]any{
		"user_id": testUserAlice,
		"prompt":  "cancellation",
		"text":    "Leaving for now",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST feedback = %d", resp.StatusCode)
	}

	// 5. Seed poll + anonymous pre-login vote using the same anonymous ID.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/polls", testAdminKey, nil, map[string]any{
		"question": "Pick one",
		"options":  []map[string]any{{"label": "A"}, {"label": "B"}},
	})
	var poll polls.Question
	_ = json.NewDecoder(resp.Body).Decode(&poll)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("POST poll = %d", resp.StatusCode)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/polls/"+poll.ID+"/vote", testIngestKey, nil, map[string]any{
		"option_ids":   []string{poll.Options[0].ID},
		"anonymous_id": visitorTok,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST anon poll vote = %d", resp.StatusCode)
	}

	// Verify /v1/outreach/summary and /v1/outreach/deliveries routes work on Postgres.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/outreach/summary", testAdminKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/outreach/summary = %d, want 200", resp.StatusCode)
	}
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/outreach/deliveries", testAdminKey, nil, nil)
	var delivPage outbox.DeliveryPage
	_ = json.NewDecoder(resp.Body).Decode(&delivPage)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || delivPage.Items == nil || delivPage.HasMore {
		t.Fatalf("GET /v1/outreach/deliveries = %d, page=%+v", resp.StatusCode, delivPage)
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

	// Verify events erased.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/events?user_id="+testUserAlice, testSvcKey, nil, nil)
	var behList behavior.EventPage
	_ = json.NewDecoder(resp.Body).Decode(&behList)
	resp.Body.Close()
	if len(behList.Items) != 0 || behList.HasMore {
		t.Fatalf("expected 0 events after erasure, got %+v", behList)
	}

	// Verify feedback text blanked and new feedback fenced (403).
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/feedback?user_id="+testUserAlice, testAdminKey, nil, nil)
	var fbPage feedback.Page
	_ = json.NewDecoder(resp.Body).Decode(&fbPage)
	resp.Body.Close()
	if len(fbPage.Answers) != 1 || fbPage.Answers[0].Text != "" || fbPage.Answers[0].ErasedAt == nil {
		t.Fatalf("feedback not blanked after erasure: %+v", fbPage)
	}
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/feedback", testSvcKey, nil, map[string]any{
		"user_id": testUserAlice,
		"prompt":  "cancellation",
		"text":    "Should be fenced",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("POST feedback after erasure = %d, want 403", resp.StatusCode)
	}

	// Verify anonymous pre-login poll vote was also erased via visitor_hash stitching!
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/polls/"+poll.ID, testAdminKey, nil, nil)
	var pollAfter polls.Question
	_ = json.NewDecoder(resp.Body).Decode(&pollAfter)
	resp.Body.Close()
	if pollAfter.TotalVoters != 0 || pollAfter.TotalVotes != 0 {
		t.Fatalf("expected poll anonymous visitor vote erased, got voters=%d votes=%d", pollAfter.TotalVoters, pollAfter.TotalVotes)
	}

	// Verify behavior_events and legacy journey_events row counts are both 0 in schema.
	var behCount int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM `+pgx.Identifier{schema, "behavior_events"}.Sanitize()+` WHERE scope=$1`, testScopeA).Scan(&behCount); err != nil {
		t.Fatal(err)
	}
	if behCount != 0 {
		t.Fatalf("expected 0 behavior_events after erasure, got %d", behCount)
	}
	var jrnCount int
	if err := pool.QueryRow(t.Context(), `SELECT count(*) FROM `+pgx.Identifier{schema, "journey_events"}.Sanitize()+` WHERE scope=$1`, testScopeA).Scan(&jrnCount); err != nil {
		t.Fatal(err)
	}
	if jrnCount != 0 {
		t.Fatalf("expected 0 journey_events after erasure, got %d", jrnCount)
	}
}

func TestPostgresDeliverabilityConsentSyncAndAtomicSuppressionErasure(t *testing.T) {
	pool, schema, ts := postgresTestServer(t)
	ctx := t.Context()

	const (
		aliceEmail     = "alice@example.com"
		alicePhone     = "+14155550100"
		aliceSnowflake = "123456789012345678"
	)

	// 1. Set profile with timezone & consent -> OnConsentTx syncs notification_recipients.marketing.
	resp := doReq(t, http.MethodPut, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"timezone": "Asia/Tokyo",
		"consent": map[string]any{
			"email_marketing": true,
			"sms_marketing":   true,
			"discord_dm":      true,
			"consent_source":  "onboarding",
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT profile = %d", resp.StatusCode)
	}

	notifyStore, err := notifypg.New(pool, notifypg.Config{Schema: schema, Scope: testScopeA})
	if err != nil {
		t.Fatal(err)
	}
	mc, err := notifyStore.Marketing(ctx, testUserAlice)
	if err != nil || !mc.OptedIn {
		t.Fatalf("OnConsentTx did not sync notification_recipients.marketing: %+v, err=%v", mc, err)
	}
	if err := notifyStore.SetDiscordUserID(ctx, testUserAlice, aliceSnowflake); err != nil {
		t.Fatalf("SetDiscordUserID: %v", err)
	}

	// 2. Ingest deliverability events (unsubscribe, hard_bounce, sms_stop, discord_dm_closed, soft_bounce).
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/deliverability/events", testIngestKey, nil, map[string]any{
		"events": []map[string]any{
			{"kind": "unsubscribe", "user_id": testUserAlice, "email": aliceEmail},
			{"kind": "hard_bounce", "email": aliceEmail}, // address-only suppression (no user_id)
			{"kind": "sms_stop", "user_id": testUserAlice, "phone": alicePhone},
			{"kind": "discord_dm_closed", "user_id": testUserAlice, "discord_user_id": aliceSnowflake},
			{"kind": "soft_bounce", "email": aliceEmail},
		},
	})
	var delivRes DeliverabilityIngestResult
	_ = json.NewDecoder(resp.Body).Decode(&delivRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || delivRes.Suppressed != 4 || delivRes.Ignored != 1 {
		t.Fatalf("POST deliverability = %d, res=%+v", resp.StatusCode, delivRes)
	}

	// Verify consent revoked across profiles AND notification_recipients.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, nil)
	var revokedProf profiles.Profile
	_ = json.NewDecoder(resp.Body).Decode(&revokedProf)
	resp.Body.Close()
	if revokedProf.Consent.EmailMarketing || revokedProf.Consent.SMSMarketing || revokedProf.Consent.DiscordDM {
		t.Fatalf("expected all channel consents revoked, got %+v", revokedProf.Consent)
	}
	mc, err = notifyStore.Marketing(ctx, testUserAlice)
	if err != nil || mc.OptedIn {
		t.Fatalf("expected notification_recipients.marketing=false after unsubscribe event, got %+v", mc)
	}

	// 3. Explicit re-opt-in via PUT /v1/profiles lifts unsubscribe & discord_dm_closed,
	// while NEVER auto-lifting hard_bounce or sms_stop!
	resp = doReq(t, http.MethodPut, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"consent": map[string]any{
			"email_marketing": true,
			"sms_marketing":   true,
			"discord_dm":      true,
			"consent_source":  "reoptin",
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT profile re-opt-in = %d", resp.StatusCode)
	}

	resp = doReq(t, http.MethodGet, ts.URL+"/v1/suppressions", testAdminKey, nil, nil)
	var listResp struct {
		Suppressions []outbox.Suppression `json:"suppressions"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listResp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET suppressions = %d", resp.StatusCode)
	}
	activeReasons := map[string]bool{}
	for _, s := range listResp.Suppressions {
		activeReasons[s.Reason] = true
	}
	if activeReasons[outbox.ReasonUnsubscribe] || activeReasons[outbox.ReasonDiscordDMClosed] {
		t.Fatalf("explicit re-opt-in failed to lift unsubscribe/discord_dm_closed: %+v", listResp.Suppressions)
	}
	if !activeReasons[outbox.ReasonHardBounce] || !activeReasons[outbox.ReasonSMSStop] {
		t.Fatalf("re-opt-in improperly auto-lifted hard_bounce or sms_stop: %+v", listResp.Suppressions)
	}

	// 4. sms_start lifts sms_stop.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/deliverability/events", testSvcKey, nil, map[string]any{
		"kind":    "sms_start",
		"user_id": testUserAlice,
		"phone":   alicePhone,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST sms_start = %d", resp.StatusCode)
	}

	// 5. Atomic GDPR erasure wipes ALL suppressions (user-keyed AND address-only),
	// clears notification_recipients.discord_user_id, and wipes profiles timezone/consent!
	resp = doReq(t, http.MethodDelete, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"email":           aliceEmail,
		"phone":           alicePhone,
		"discord_user_id": aliceSnowflake,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE profile = %d, want 204", resp.StatusCode)
	}

	var supCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{schema, "suppressions"}.Sanitize()+` WHERE scope=$1`, testScopeA).Scan(&supCount); err != nil {
		t.Fatal(err)
	}
	if supCount != 0 {
		t.Fatalf("expected 0 rows in suppressions after atomic GDPR erasure, got %d", supCount)
	}

	discordAfter, err := notifyStore.DiscordUserID(ctx, testUserAlice)
	if err != nil || discordAfter != "" {
		t.Fatalf("expected discord_user_id cleared after erasure, got %q (err=%v)", discordAfter, err)
	}

	resp = doReq(t, http.MethodGet, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, nil)
	var erasedProf profiles.Profile
	_ = json.NewDecoder(resp.Body).Decode(&erasedProf)
	resp.Body.Close()
	if erasedProf.ErasedAt == nil || erasedProf.Timezone != "" || erasedProf.Consent.DiscordDM || erasedProf.Consent.ConsentedAt != nil || erasedProf.Consent.ConsentSource != "" {
		t.Fatalf("profile new columns not wiped on erasure: %+v", erasedProf)
	}
}

func TestPostgresServerQueryTokenDiscovery(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL server integration tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	schema := "crm_srv_qt_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
	})
	if err := userintelligence.Migrate(t.Context(), pool, schema); err != nil {
		t.Fatal(err)
	}

	qtKey := querytoken.SigningKey{Scope: testScopeA, Secret: []byte("pg-server-query-token-secret-01234567")}
	srv, err := NewPostgres(PostgresConfig{
		Pool:   pool,
		Schema: schema,
		Keys: []APIKey{
			{Scope: testScopeA, Secret: testSvcKey, Role: RoleService},
		},
		QueryTokenKeys: []querytoken.SigningKey{qtKey},
	})
	if err != nil {
		t.Fatalf("NewPostgres: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// Seed catalog items via service key.
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/catalog/items", testSvcKey, nil, map[string]any{
		"items": []map[string]any{
			{
				"system": "contentkit", "type": "gallery", "id": "pg_safe",
				"title": "Postgres Dragon Safe", "facets": map[string][]string{"rating": {"all_ages"}},
				"card": map[string]any{"badge": "safe"}, "active": true,
			},
			{
				"system": "contentkit", "type": "gallery", "id": "pg_hidden",
				"title": "Postgres Dragon Hidden", "facets": map[string][]string{"rating": {"all_ages"}},
				"card": map[string]any{"badge": "hidden"}, "active": true,
			},
			{
				"system": "contentkit", "type": "gallery", "id": "pg_r18",
				"title": "Postgres Dragon Mature", "facets": map[string][]string{"rating": {"r18"}},
				"card": map[string]any{"badge": "r18"}, "active": true,
			},
		},
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("seed catalog = %d", resp.StatusCode)
	}

	// Record content_hidden for Alice on pg_hidden.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", testSvcKey, nil, map[string]any{
		"event":   "content_hidden",
		"user_id": testUserAlice,
		"subject": map[string]any{"system": "contentkit", "type": "gallery", "id": "pg_hidden"},
		"value":   1,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("record content_hidden = %d", resp.StatusCode)
	}

	signer, err := querytoken.NewSigner(qtKey)
	if err != nil {
		t.Fatal(err)
	}
	tok, err := signer.Sign(querytoken.Claims{
		UserID:        testUserAlice,
		ForcedFilters: &catalog.Filter{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Browser calls /v1/search directly with signed token, attempting to OR rating=r18.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/search", tok, map[string]string{
		HeaderExpectedScope: testScopeA,
	}, map[string]any{
		"query":          "Dragon",
		"exclude_hidden": true,
		"filter": map[string]any{
			"or": []map[string]any{
				{"facet_eq": map[string]any{"key": "rating", "value": "r18"}},
				{"facet_eq": map[string]any{"key": "rating", "value": "all_ages"}},
			},
		},
	})
	var res recommend.SearchResult
	_ = json.NewDecoder(resp.Body).Decode(&res)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/search = %d", resp.StatusCode)
	}
	if len(res.Items) != 1 || res.Items[0].ID != "pg_safe" || res.Items[0].Card["badge"] != "safe" {
		t.Fatalf("unexpected Postgres query-token search result: %+v", res.Items)
	}
}
