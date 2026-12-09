package server

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
)

type memDeliverabilityStore struct {
	mu           sync.Mutex
	now          func() time.Time
	suppressions []outbox.Suppression
}

func newMemDeliverabilityStore(now func() time.Time) *memDeliverabilityStore {
	if now == nil {
		now = time.Now
	}
	return &memDeliverabilityStore{now: now}
}

func (m *memDeliverabilityStore) RecordDeliverabilityEvents(_ context.Context, scope string, events []DeliverabilityEvent) (DeliverabilityIngestResult, error) {
	norm := make([]normalizedDeliverabilityEvent, len(events))
	for i, ev := range events {
		n, err := normalizeDeliverabilityEvent(ev)
		if err != nil {
			return DeliverabilityIngestResult{}, err
		}
		norm[i] = n
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	var res DeliverabilityIngestResult
	now := m.now().UTC()
	for _, ev := range norm {
		switch ev.kind {
		case DeliverabilitySoftBounce:
			res.Ignored++
		case DeliverabilitySMSStart:
			hashHex := hex.EncodeToString(outbox.HashDestination(scope, outbox.ChannelSMS, ev.address))
			for i := range m.suppressions {
				s := &m.suppressions[i]
				if s.Scope != scope || s.Channel != outbox.ChannelSMS || s.Reason != outbox.ReasonSMSStop || s.LiftedAt != nil {
					continue
				}
				if (ev.userID != "" && s.UserID == ev.userID) || (hashHex != "" && s.DestinationHash == hashHex) {
					t := now
					s.LiftedAt = &t
					res.Lifted++
				}
			}
			res.Processed++
		default:
			hashHex := hex.EncodeToString(outbox.HashDestination(scope, ev.channel, ev.address))
			exists := false
			for _, s := range m.suppressions {
				if s.Scope == scope && s.Channel == ev.channel && s.Reason == ev.reason && s.LiftedAt == nil {
					if (ev.userID != "" && s.UserID == ev.userID) || (hashHex != "" && s.DestinationHash == hashHex) {
						exists = true
						break
					}
				}
			}
			if !exists {
				m.suppressions = append(m.suppressions, outbox.Suppression{
					ID:              uuid.NewString(),
					Scope:           scope,
					Channel:         ev.channel,
					UserID:          ev.userID,
					DestinationHash: hashHex,
					Reason:          ev.reason,
					Source:          ev.source,
					CreatedAt:       now,
				})
			}
			res.Suppressed++
			res.Processed++
		}
	}
	return res, nil
}

func (m *memDeliverabilityStore) ListSuppressions(_ context.Context, scope string, opts outbox.ListSuppressionsOptions) ([]outbox.Suppression, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []outbox.Suppression{}
	for i := len(m.suppressions) - 1; i >= 0; i-- {
		s := m.suppressions[i]
		if s.Scope != scope {
			continue
		}
		if !opts.IncludeLifted && s.LiftedAt != nil {
			continue
		}
		if opts.Channel != "" && s.Channel != opts.Channel {
			continue
		}
		if opts.UserID != "" && s.UserID != opts.UserID {
			continue
		}
		if opts.Reason != "" && s.Reason != opts.Reason {
			continue
		}
		out = append(out, s)
		if opts.Limit > 0 && len(out) >= opts.Limit {
			break
		}
	}
	return out, nil
}

func (m *memDeliverabilityStore) LiftSuppression(_ context.Context, scope string, req LiftSuppressionRequest) (int64, error) {
	ch, uid, addr, err := normalizeLiftRequest(req)
	if err != nil {
		return 0, err
	}
	hashHex := hex.EncodeToString(outbox.HashDestination(scope, ch, addr))
	m.mu.Lock()
	defer m.mu.Unlock()
	var lifted int64
	now := m.now().UTC()
	for i := range m.suppressions {
		s := &m.suppressions[i]
		if s.Scope != scope || s.Channel != ch || s.LiftedAt != nil {
			continue
		}
		if req.Reason != "" && s.Reason != req.Reason {
			continue
		}
		if (uid != "" && s.UserID == uid) || (hashHex != "" && s.DestinationHash == hashHex) {
			t := now
			s.LiftedAt = &t
			lifted++
		}
	}
	return lifted, nil
}

func (m *memProfileStore) SetTimezone(_ context.Context, scope, userID, tz string) (profiles.Profile, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls++
	k := m.key(scope, userID)
	if m.erased[k] {
		return profiles.Profile{}, profiles.ErrErased
	}
	cleanTZ, err := profiles.ValidateTimezone(tz)
	if err != nil {
		return profiles.Profile{}, err
	}
	now := m.nowFunc().UTC()
	p, ok := m.items[k]
	if !ok {
		p = profiles.Profile{Scope: scope, UserID: userID, CreatedAt: now}
	}
	p.Timezone = cleanTZ
	p.UpdatedAt = now
	m.items[k] = p
	return p, nil
}

func TestDeliverabilityEndpointsAndProfileTimezone(t *testing.T) {
	fixedNow := time.Date(2026, 12, 9, 16, 0, 0, 0, time.UTC)
	profStore := newMemProfileStore()
	profStore.nowFunc = func() time.Time { return fixedNow }
	delivStore := newMemDeliverabilityStore(func() time.Time { return fixedNow })

	srv, err := New(Config{
		Keys: []APIKey{
			{Scope: testScopeA, Secret: testSvcKey, Role: RoleService, Name: "svc"},
			{Scope: testScopeA, Secret: testIngestKey, Role: RoleIngest, Name: "ingest"},
			{Scope: testScopeA, Secret: testAdminKey, Role: RoleAdmin, Name: "admin"},
		},
		Profiles:       profStore,
		Deliverability: delivStore,
		Now:            func() time.Time { return fixedNow },
	})
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. PUT /v1/profiles/{user_id} sets validated IANA timezone and rejects "Local".
	resp := doReq(t, http.MethodPut, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"timezone": "America/New_York",
		"consent": map[string]any{
			"email_marketing": true,
			"discord_dm":      true,
		},
	})
	var p profiles.Profile
	_ = json.NewDecoder(resp.Body).Decode(&p)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || p.Timezone != "America/New_York" || !p.Consent.DiscordDM {
		t.Fatalf("PUT profile timezone = %d, profile=%+v", resp.StatusCode, p)
	}

	resp = doReq(t, http.MethodPut, ts.URL+"/v1/profiles/"+testUserAlice, testSvcKey, nil, map[string]any{
		"timezone": "Local",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("PUT profile Local timezone = %d, want 400", resp.StatusCode)
	}

	// 2. POST /v1/deliverability/events accepts RoleIngest, RoleService, RoleAdmin.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/deliverability/events", testIngestKey, nil, map[string]any{
		"events": []map[string]any{
			{"kind": "hard_bounce", "user_id": testUserAlice, "email": "Alice@Example.com", "source": "ses"},
			{"kind": "soft_bounce", "email": "temp@example.com"},
			{"kind": "sms_stop", "user_id": testUserAlice, "phone": "+14155550100"},
			{"kind": "discord_dm_closed", "user_id": testUserAlice, "discord_user_id": "123456789012345678"},
		},
	})
	var ingestRes DeliverabilityIngestResult
	_ = json.NewDecoder(resp.Body).Decode(&ingestRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || ingestRes.Processed != 3 || ingestRes.Suppressed != 3 || ingestRes.Ignored != 1 {
		t.Fatalf("POST deliverability batch = %d, res=%+v", resp.StatusCode, ingestRes)
	}

	// 3. sms_start lifts sms_stop.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/deliverability/events", testSvcKey, nil, map[string]any{
		"kind":    "sms_start",
		"user_id": testUserAlice,
		"phone":   "+14155550100",
	})
	_ = json.NewDecoder(resp.Body).Decode(&ingestRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || ingestRes.Lifted != 1 {
		t.Fatalf("POST sms_start = %d, res=%+v", resp.StatusCode, ingestRes)
	}

	// 4. GET /v1/suppressions rejects RoleIngest (403) and succeeds for RoleAdmin/RoleService.
	resp = doReq(t, http.MethodGet, ts.URL+"/v1/suppressions", testIngestKey, nil, nil)
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("GET suppressions with RoleIngest = %d, want 403", resp.StatusCode)
	}

	resp = doReq(t, http.MethodGet, ts.URL+"/v1/suppressions?user_id="+testUserAlice, testAdminKey, nil, nil)
	var listResp struct {
		Suppressions []outbox.Suppression `json:"suppressions"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&listResp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(listResp.Suppressions) != 2 {
		t.Fatalf("GET active suppressions = %d, items=%+v (want 2: hard_bounce + discord_dm_closed)", resp.StatusCode, listResp.Suppressions)
	}

	// 5. POST /v1/suppressions/lift rejects RoleIngest (403) and lifts for RoleAdmin.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/suppressions/lift", testIngestKey, nil, map[string]any{
		"channel": "discord_dm",
		"user_id": testUserAlice,
		"reason":  "discord_dm_closed",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("POST lift with RoleIngest = %d, want 403", resp.StatusCode)
	}

	resp = doReq(t, http.MethodPost, ts.URL+"/v1/suppressions/lift", testAdminKey, nil, map[string]any{
		"channel": "discord_dm",
		"user_id": testUserAlice,
		"reason":  "discord_dm_closed",
	})
	var liftResp struct {
		Lifted int64 `json:"lifted"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&liftResp)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || liftResp.Lifted != 1 {
		t.Fatalf("POST lift = %d, resp=%+v", resp.StatusCode, liftResp)
	}

	// 6. Invalid payloads return 400.
	for _, bad := range []map[string]any{
		{"kind": "unknown_kind", "email": "a@b.com"},
		{"kind": "hard_bounce"},
		{"kind": "sms_stop", "channel": "email", "phone": "+14155550100"},
		{"kind": "sms_stop", "phone": "555-1234"},
		{"kind": "discord_dm_closed", "discord_user_id": "not-a-snowflake"},
	} {
		resp = doReq(t, http.MethodPost, ts.URL+"/v1/deliverability/events", testSvcKey, nil, bad)
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("POST invalid deliverability %+v = %d, want 400", bad, resp.StatusCode)
		}
	}
}
