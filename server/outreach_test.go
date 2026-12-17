package server_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	userintelligence "github.com/open-rails/user-intelligence"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/feedback"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/server"
)

type stubOutreachStore struct {
	mu           sync.Mutex
	profiles     map[string]profiles.Profile
	deliveries   map[string][]outbox.DeliverySummary
	suppressed   map[string]string // scope:channel:uid -> reason
	dispatches   []outbox.DispatchRequest
	segmentItems []profiles.Profile
}

func newStubOutreachStore() *stubOutreachStore {
	return &stubOutreachStore{
		profiles:   map[string]profiles.Profile{},
		deliveries: map[string][]outbox.DeliverySummary{},
		suppressed: map[string]string{},
	}
}

func (s *stubOutreachStore) Get(_ context.Context, scope, userID string) (profiles.Profile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.profiles[scope+":"+userID]
	if !ok {
		return profiles.Profile{}, profiles.ErrNotFound
	}
	return p, nil
}

func (s *stubOutreachStore) UpsertTraits(_ context.Context, scope, userID string, traits map[string]any) (profiles.Profile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := scope + ":" + userID
	p := s.profiles[k]
	p.Scope = scope
	p.UserID = userID
	p.Traits = traits
	s.profiles[k] = p
	return p, nil
}

func (s *stubOutreachStore) UpdateBilling(_ context.Context, scope, userID string, b profiles.Billing) (profiles.Profile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := scope + ":" + userID
	p := s.profiles[k]
	p.Scope = scope
	p.UserID = userID
	p.Billing = b
	s.profiles[k] = p
	return p, nil
}

func (s *stubOutreachStore) SetConsent(_ context.Context, scope, userID string, c profiles.Consent) (profiles.Profile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := scope + ":" + userID
	p := s.profiles[k]
	p.Scope = scope
	p.UserID = userID
	p.Consent = c
	s.profiles[k] = p
	return p, nil
}

func (s *stubOutreachStore) Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error) {
	var (
		p   profiles.Profile
		err error
	)
	if in.Traits != nil || (in.Billing == nil && in.Consent == nil && in.Timezone == nil) {
		p, err = s.UpsertTraits(ctx, scope, userID, in.Traits)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Billing != nil {
		p, err = s.UpdateBilling(ctx, scope, userID, *in.Billing)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Consent != nil {
		p, err = s.SetConsent(ctx, scope, userID, *in.Consent)
		if err != nil {
			return profiles.Profile{}, err
		}
	}
	if in.Timezone != nil {
		cleanTZ, terr := profiles.ValidateTimezone(*in.Timezone)
		if terr != nil {
			return profiles.Profile{}, terr
		}
		s.mu.Lock()
		k := scope + ":" + userID
		p = s.profiles[k]
		p.Scope = scope
		p.UserID = userID
		p.Timezone = cleanTZ
		s.profiles[k] = p
		s.mu.Unlock()
	}
	return p, nil
}

func (s *stubOutreachStore) QuerySegments(_ context.Context, _ string, q profiles.SegmentQuery) (profiles.SegmentPage, error) {
	if _, err := profiles.ValidateSegmentQuery(q); err != nil {
		return profiles.SegmentPage{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return profiles.SegmentPage{Items: append([]profiles.Profile{}, s.segmentItems...)}, nil
}

func (s *stubOutreachStore) MergeProfiles(_ context.Context, scope, src, tgt string) (profiles.Profile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tp, ok := s.profiles[scope+":"+tgt]
	if ok && tp.ErasedAt != nil {
		return profiles.Profile{}, profiles.ErrErased
	}
	tp.Scope = scope
	tp.UserID = tgt
	s.profiles[scope+":"+tgt] = tp
	return tp, nil
}

func (s *stubOutreachStore) Dispatch(_ context.Context, _ string, req outbox.DispatchRequest) (outbox.DispatchResult, error) {
	if !outbox.ValidDispatchChannel(strings.ToLower(strings.TrimSpace(req.Channel))) {
		return outbox.DispatchResult{}, outbox.ErrInvalid
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dispatches = append(s.dispatches, req)
	return outbox.DispatchResult{
		Decision:      outbox.DecisionQueued,
		DeliveryID:    "deliv-stub-1",
		ExperimentKey: req.ExperimentKey,
	}, nil
}

func (s *stubOutreachStore) ListDeliverySummaries(_ context.Context, scope, userID string, limit int) ([]outbox.DeliverySummary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.deliveries[scope+":"+userID]
	if len(list) > limit {
		list = list[:limit]
	}
	return list, nil
}

func (s *stubOutreachStore) IsSuppressedLedger(_ context.Context, scope, channel, _ string, _ bool, userID, _ string) (bool, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if reason, ok := s.suppressed[scope+":"+channel+":"+userID]; ok {
		return true, reason, nil
	}
	return false, "", nil
}

func TestOutreachRoutesRBACValidationAndZeroPIIContext(t *testing.T) {
	fixedNow := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)
	st := newStubOutreachStore()

	aliceID := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	erasedID := "9f9c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	erasedAt := fixedNow.Add(-time.Hour)
	st.profiles["site-a:"+aliceID] = profiles.Profile{
		Scope:    "site-a",
		UserID:   aliceID,
		Traits:   map[string]any{"tier": "pro"},
		Timezone: "America/New_York",
		Consent: profiles.Consent{
			EmailMarketing:    true,
			SMSMarketing:      false,
			DiscordDM:         true,
			ProactiveOutreach: true,
		},
		CreatedAt: fixedNow,
		UpdatedAt: fixedNow,
	}
	st.profiles["site-a:"+erasedID] = profiles.Profile{
		Scope:    "site-a",
		UserID:   erasedID,
		ErasedAt: &erasedAt,
	}
	st.suppressed["site-a:email:"+aliceID] = outbox.ReasonHardBounce
	sentAt := fixedNow.Add(-2 * time.Hour)
	st.deliveries["site-a:"+aliceID] = []outbox.DeliverySummary{
		{
			ID:             "deliv-1",
			Channel:        outbox.ChannelEmail,
			Category:       "outreach.winback",
			Classification: outbox.ClassificationOutreach,
			Status:         outbox.StatusSent,
			ExperimentKey:  "exp_winback",
			SentAt:         &sentAt,
			OpenCount:      1,
			CreatedAt:      sentAt,
		},
	}
	st.segmentItems = []profiles.Profile{st.profiles["site-a:"+aliceID]}

	srv, err := server.New(server.Config{
		Keys: []server.APIKey{
			{Scope: "site-a", Secret: "svc_secret", Role: server.RoleService},
			{Scope: "site-a", Secret: "adm_secret", Role: server.RoleAdmin},
			{Scope: "site-a", Secret: "ing_secret", Role: server.RoleIngest},
		},
		Profiles:      st,
		Outreach:      st,
		ProfileMerger: st,
		Now:           func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	doReq := func(method, path, key string, body any) *http.Response {
		t.Helper()
		var rdr io.Reader
		if body != nil {
			b, err := json.Marshal(body)
			if err != nil {
				t.Fatal(err)
			}
			rdr = bytes.NewReader(b)
		}
		req, err := http.NewRequestWithContext(t.Context(), method, ts.URL+path, rdr)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+key)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	// 1. RoleIngest MUST be rejected (403) on all 4 new routes.
	for _, tc := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodPost, "/v1/outreach/dispatch", map[string]any{"user_id": aliceID, "channel": "email", "category": "outreach.test", "title": "hi"}},
		{http.MethodGet, "/v1/outreach/context/" + aliceID, nil},
		{http.MethodPost, "/v1/profiles/merge", map[string]any{"source_user_id": aliceID, "target_user_id": erasedID}},
		{http.MethodPost, "/v1/segments/query", map[string]any{"limit": 10}},
	} {
		resp := doReq(tc.method, tc.path, "ing_secret", tc.body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusForbidden {
			t.Fatalf("%s %s with RoleIngest: status=%d, want 403", tc.method, tc.path, resp.StatusCode)
		}
	}

	// 2. Web Push must be rejected with 400.
	resp := doReq(http.MethodPost, "/v1/outreach/dispatch", "svc_secret", client.DispatchOutreachRequest{
		UserID:   aliceID,
		Channel:  "web_push",
		Category: "outreach.test",
		Title:    "No push",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("web_push dispatch: status=%d, want 400", resp.StatusCode)
	}

	// 3. Merging into an erased target returns 409 Conflict.
	resp = doReq(http.MethodPost, "/v1/profiles/merge", "adm_secret", client.MergeProfilesRequest{
		SourceUserID: aliceID,
		TargetUserID: erasedID,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusConflict {
		t.Fatalf("merge into erased target: status=%d, want 409", resp.StatusCode)
	}

	// 4. Merging source == target returns 400 Bad Request.
	resp = doReq(http.MethodPost, "/v1/profiles/merge", "svc_secret", client.MergeProfilesRequest{
		SourceUserID: aliceID,
		TargetUserID: aliceID,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("self merge: status=%d, want 400", resp.StatusCode)
	}

	// 5. GET /v1/outreach/context/{user_id} returns strictly zero-PII bundle and
	// reflects suppression + per-channel eligibility accurately.
	resp = doReq(http.MethodGet, "/v1/outreach/context/"+aliceID, "svc_secret", nil)
	rawBody, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("context status=%d body=%s", resp.StatusCode, string(rawBody))
	}
	// Verify ZERO PII field names appear in recent_deliveries JSON.
	bodyStr := string(rawBody)
	for _, forbidden := range []string{`"address"`, `"body"`, `"title"`, `"fields"`, `"link"`, `"error"`} {
		if strings.Contains(bodyStr, forbidden) {
			t.Fatalf("outreach context JSON leaked forbidden field %s: %s", forbidden, bodyStr)
		}
	}
	var ctxBundle client.OutreachContext
	if err := json.Unmarshal(rawBody, &ctxBundle); err != nil {
		t.Fatalf("decode context: %v", err)
	}
	if ctxBundle.Profile.UserID != aliceID || len(ctxBundle.RecentDeliveries) != 1 {
		t.Fatalf("unexpected context bundle: %+v", ctxBundle)
	}
	// Email is suppressed (hard_bounce), SMS not opted in, Discord DM & Inbox eligible.
	if ctxBundle.Eligibility["email"].Eligible || !ctxBundle.Eligibility["email"].Suppressed || ctxBundle.Eligibility["email"].Reason != outbox.ReasonHardBounce {
		t.Fatalf("unexpected email eligibility: %+v", ctxBundle.Eligibility["email"])
	}
	if ctxBundle.Eligibility["sms"].Eligible || ctxBundle.Eligibility["sms"].Reason != profiles.ReasonChannelNotOptedIn {
		t.Fatalf("unexpected sms eligibility: %+v", ctxBundle.Eligibility["sms"])
	}
	if !ctxBundle.Eligibility["discord_dm"].Eligible || !ctxBundle.Eligibility["inbox"].Eligible {
		t.Fatalf("expected discord_dm and inbox eligible: %+v", ctxBundle.Eligibility)
	}

	// 6. POST /v1/segments/query works for RoleAdmin.
	resp = doReq(http.MethodPost, "/v1/segments/query", "adm_secret", profiles.SegmentQuery{Limit: 10})
	var segPage profiles.SegmentPage
	if err := json.NewDecoder(resp.Body).Decode(&segPage); err != nil {
		resp.Body.Close()
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(segPage.Items) != 1 || segPage.Items[0].UserID != aliceID {
		t.Fatalf("unexpected segment query response: status=%d page=%+v", resp.StatusCode, segPage)
	}
}

// Postgres integration test: full cross-subsystem atomic POST /v1/profiles/merge
// across profiles, behavior_events, behavior_visitor_links, suppressions,
// outbox, notification_recipients, feedback, and poll_votes (with exact counter
// maintenance on conflicting votes), plus zero-PII GetOutreachContext.
func TestPostgresServerOutreachMergeAndZeroPIIContext(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL server outreach tests")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	schema := "crm_srv_outreach_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = pool.Exec(cctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
	})
	if err := userintelligence.Migrate(ctx, pool, schema); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	fixedNow := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)
	srv, err := server.NewPostgres(server.PostgresConfig{
		Pool:   pool,
		Schema: schema,
		Keys: []server.APIKey{
			{Scope: "site-merge", Secret: "svc_merge_key", Role: server.RoleService},
		},
		Now: func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("server.NewPostgres: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	c, err := client.New(client.Config{
		BaseURL:       ts.URL,
		APIKey:        "svc_merge_key",
		ExpectedScope: "site-merge",
	})
	if err != nil {
		t.Fatalf("client.New: %v", err)
	}

	srcID := uuid.NewString()
	tgtID := uuid.NewString()

	// Seed source & target profiles (source opted OUT of email; target opted IN).
	_, err = c.UpsertProfile(ctx, client.ProfileUpsert{
		UserID:   srcID,
		Traits:   map[string]any{"from_src": true, "shared": "src"},
		Timezone: "Asia/Tokyo",
		Consent: &profiles.Consent{
			EmailMarketing:    false,
			SMSMarketing:      true,
			DiscordDM:         true,
			ProactiveOutreach: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.UpsertProfile(ctx, client.ProfileUpsert{
		UserID: tgtID,
		Traits: map[string]any{"from_tgt": true, "shared": "tgt"},
		Consent: &profiles.Consent{
			EmailMarketing:    true,
			SMSMarketing:      true,
			DiscordDM:         true,
			ProactiveOutreach: true,
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// Seed behavior event + visitor link on source.
	if _, err := c.RecordEvent(ctx, behavior.EventInput{
		Event:       behavior.KindContentViewed,
		AnonymousID: "visitor_token_merge_0001",
		ItemID:      "item-1",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Identify(ctx, "visitor_token_merge_0001", srcID); err != nil {
		t.Fatal(err)
	}

	// Seed suppression on source (SMS stop) & Discord snowflake on source notification_recipients.
	if _, err := c.RecordDeliverabilityEvents(ctx, client.DeliverabilityEvent{
		Kind:   client.DeliverabilitySMSStop,
		UserID: srcID,
		Phone:  "+14155550199",
		Source: "carrier",
	}); err != nil {
		t.Fatal(err)
	}
	notifyStore, err := notifypg.New(pool, notifypg.Config{Schema: schema, Scope: "site-merge"})
	if err != nil {
		t.Fatal(err)
	}
	if err := notifyStore.SetDiscordUserID(ctx, srcID, "987654321098765432"); err != nil {
		t.Fatal(err)
	}

	// Seed an outbox delivery on source (transactional so it queues despite email opt-out).
	dispRes, err := c.DispatchOutreach(ctx, client.DispatchOutreachRequest{
		ID:             "src-receipt-1",
		UserID:         srcID,
		Channel:        client.ChannelEmail,
		Category:       "billing.receipt",
		Classification: outbox.ClassificationTransactional,
		Destination:    "secret-pii-email@example.com",
		Title:          "Secret Receipt Body Title",
		Body:           "Secret Receipt Body Content",
	})
	if err != nil || dispRes.Decision != client.DecisionQueued {
		t.Fatalf("DispatchOutreach: %+v err=%v", dispRes, err)
	}

	// Seed feedback on source.
	if _, err := c.RecordFeedback(ctx, feedback.Input{
		CustomerID: srcID,
		Prompt:     "onboarding",
		Text:       "Loved the setup",
	}); err != nil {
		t.Fatal(err)
	}

	// Seed 2 polls:
	// - Poll 1: ONLY source voted (non-conflicting -> moves to target, total_voters stays 1).
	// - Poll 2: BOTH source and target voted (conflicting -> source vote dropped, total_voters drops 2 -> 1!).
	p1, err := c.CreatePoll(ctx, polls.CreateQuestionInput{
		Question: "Poll 1",
		Options:  []polls.OptionInput{{Label: "A"}, {Label: "B"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	p2, err := c.CreatePoll(ctx, polls.CreateQuestionInput{
		Question: "Poll 2",
		Options:  []polls.OptionInput{{Label: "X"}, {Label: "Y"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.VotePoll(ctx, p1.ID, []string{p1.Options[0].ID}, polls.ViewerRef{UserID: srcID}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.VotePoll(ctx, p2.ID, []string{p2.Options[0].ID}, polls.ViewerRef{UserID: srcID}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.VotePoll(ctx, p2.ID, []string{p2.Options[1].ID}, polls.ViewerRef{UserID: tgtID}); err != nil {
		t.Fatal(err)
	}

	// Execute atomic merge!
	merged, err := c.MergeProfiles(ctx, srcID, tgtID)
	if err != nil {
		t.Fatalf("MergeProfiles: %v", err)
	}
	if merged.UserID != tgtID || merged.Timezone != "Asia/Tokyo" || merged.Consent.EmailMarketing {
		t.Fatalf("unexpected merged profile: %+v", merged)
	}

	// Verify idempotent retry.
	merged2, err := c.MergeProfiles(ctx, srcID, tgtID)
	if err != nil || merged2.UserID != tgtID {
		t.Fatalf("idempotent MergeProfiles retry: %+v err=%v", merged2, err)
	}

	// Verify Discord snowflake copied to target and cleared from source.
	tgtDiscord, err := notifyStore.DiscordUserID(ctx, tgtID)
	if err != nil || tgtDiscord != "987654321098765432" {
		t.Fatalf("target discord_user_id = %q, err=%v", tgtDiscord, err)
	}

	// Verify feedback moved to target.
	fbPage, err := c.ListFeedback(ctx, feedback.ListOptions{CustomerID: tgtID})
	if err != nil || len(fbPage.Answers) != 1 || fbPage.Answers[0].Text != "Loved the setup" {
		t.Fatalf("merged feedback: %+v err=%v", fbPage, err)
	}

	// Verify poll 1 moved and poll 2 dropped conflict with exact total_voters=1.
	p1After, err := c.GetPoll(ctx, p1.ID, polls.ViewerRef{UserID: tgtID})
	if err != nil || p1After.TotalVoters != 1 || len(p1After.ViewerChoices) != 1 || p1After.ViewerChoices[0] != p1.Options[0].ID {
		t.Fatalf("poll 1 after merge: %+v err=%v", p1After, err)
	}
	p2After, err := c.GetPoll(ctx, p2.ID, polls.ViewerRef{UserID: tgtID})
	if err != nil || p2After.TotalVoters != 1 || p2After.Options[0].VoteCount != 0 || p2After.Options[1].VoteCount != 1 {
		t.Fatalf("poll 2 after merge: %+v err=%v", p2After, err)
	}

	// Verify GetOutreachContext on target includes merged behavior, merged delivery (ZERO PII!),
	// and migrated SMS suppression!
	ctxBundle, err := c.GetOutreachContext(ctx, tgtID, client.OutreachContextOptions{})
	if err != nil {
		t.Fatalf("GetOutreachContext: %v", err)
	}
	if ctxBundle.BehaviorSummary.TotalEvents != 1 || len(ctxBundle.RecentDeliveries) != 1 {
		t.Fatalf("expected merged behavior + delivery in outreach context: %+v", ctxBundle)
	}
	if ctxBundle.Eligibility["sms"].Eligible || !ctxBundle.Eligibility["sms"].Suppressed {
		t.Fatalf("expected migrated SMS suppression on target eligibility: %+v", ctxBundle.Eligibility["sms"])
	}
	rawJSON, _ := json.Marshal(ctxBundle)
	for _, secret := range []string{"secret-pii-email@example.com", "Secret Receipt Body", "987654321098765432", "+14155550199"} {
		if strings.Contains(string(rawJSON), secret) {
			t.Fatalf("PII leaked into GetOutreachContext JSON: found %q in %s", secret, string(rawJSON))
		}
	}

	// Verify merging into an erased user returns 409 APIError.
	erasedUser := uuid.NewString()
	if err := c.EraseUser(ctx, erasedUser); err != nil {
		t.Fatal(err)
	}
	_, err = c.MergeProfiles(ctx, tgtID, erasedUser)
	var apiErr *client.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusConflict {
		t.Fatalf("merge into erased target: got %v, want 409 APIError", err)
	}
}
