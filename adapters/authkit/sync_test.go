package authkit

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/authkit/iam"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/profiles"
)

type stubProfileSyncSink struct {
	upserts  []client.ProfileUpsert
	erased   []string
	upsertFn func(context.Context, client.ProfileUpsert) (profiles.Profile, error)
	eraseFn  func(context.Context, string, ...client.EraseOption) error
}

func (s *stubProfileSyncSink) UpsertProfile(ctx context.Context, p client.ProfileUpsert) (profiles.Profile, error) {
	s.upserts = append(s.upserts, p)
	if s.upsertFn != nil {
		return s.upsertFn(ctx, p)
	}
	return profiles.Profile{UserID: p.UserID, Traits: p.Traits}, nil
}

func (s *stubProfileSyncSink) EraseUser(ctx context.Context, userID string, opts ...client.EraseOption) error {
	s.erased = append(s.erased, userID)
	if s.eraseFn != nil {
		return s.eraseFn(ctx, userID, opts...)
	}
	return nil
}

type stubEventSource struct {
	pages   []iam.EventPage
	queries []iam.EventQuery
	err     error
	callIdx int
}

func (s *stubEventSource) List(_ context.Context, q iam.EventQuery) (iam.EventPage, error) {
	s.queries = append(s.queries, q)
	if s.err != nil {
		return iam.EventPage{}, s.err
	}
	if s.callIdx >= len(s.pages) {
		return iam.EventPage{NextCursor: q.After}, nil
	}
	page := s.pages[s.callIdx]
	s.callIdx++
	return page, nil
}

func strPtr(v string) *string { return &v }

func testSyncWebhookSecret(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	return WebhookSecretPrefix + base64.StdEncoding.EncodeToString(raw)
}

func TestSyncAccountEventWithDirectory(t *testing.T) {
	now := time.Date(2026, 12, 9, 19, 0, 0, 0, time.UTC)
	userID := uuid.NewString()
	purgedID := uuid.NewString()

	dir := &stubUserDirectory{
		users: map[string]iam.User{
			userID: {
				ID:                userID,
				Email:             strPtr("alice@example.com"),
				Phone:             strPtr("+14155550100"),
				Username:          "alice",
				EmailVerified:     true,
				PhoneVerified:     false,
				MFARequired:       true,
				PreferredLanguage: strPtr("en-US"),
				CreatedAt:         &now,
				UpdatedAt:         now,
			},
		},
	}

	t.Run("user.registered syncs authoritative non-PII traits", func(t *testing.T) {
		sink := &stubProfileSyncSink{}
		res, err := SyncAccountEvent(context.Background(), dir, sink, iam.Event{
			ID:         "evt_reg_1",
			Type:       iam.EventUserRegistered,
			UserID:     userID,
			OccurredAt: now,
		})
		if err != nil {
			t.Fatalf("SyncAccountEvent error = %v", err)
		}
		if res.Action != SyncActionProfileUpdated || res.UserID != userID {
			t.Fatalf("res = %+v, want profile_updated for %s", res, userID)
		}
		if len(sink.upserts) != 1 {
			t.Fatalf("upserts = %d, want 1", len(sink.upserts))
		}
		traits := sink.upserts[0].Traits
		if _, err := profiles.ValidateTraits(traits); err != nil {
			t.Fatalf("ValidateTraits failed: %v", err)
		}
		if _, hasRawEmail := traits["email"]; hasRawEmail {
			t.Fatalf("raw email leaked into traits")
		}
		if _, hasRawPhone := traits["phone"]; hasRawPhone {
			t.Fatalf("raw phone leaked into traits")
		}
		if traits["username"] != "alice" || traits["email_verified"] != true || traits["has_email"] != true || traits["locale"] != "en-US" || traits["account_status"] != "active" {
			t.Fatalf("unexpected traits: %+v", traits)
		}
	})

	t.Run("user.purged erases user", func(t *testing.T) {
		sink := &stubProfileSyncSink{}
		res, err := SyncAccountEvent(context.Background(), dir, sink, iam.Event{
			ID:     "evt_purge_1",
			Type:   iam.EventUserPurged,
			UserID: purgedID,
		})
		if err != nil {
			t.Fatalf("SyncAccountEvent error = %v", err)
		}
		if res.Action != SyncActionErased || len(sink.erased) != 1 || sink.erased[0] != purgedID {
			t.Fatalf("res=%+v erased=%v", res, sink.erased)
		}
	})

	t.Run("lagged event for already-purged user is ignored cleanly", func(t *testing.T) {
		sink := &stubProfileSyncSink{}
		res, err := SyncAccountEvent(context.Background(), dir, sink, iam.Event{
			ID:     "evt_lag_1",
			Type:   iam.EventUserUsernameChanged,
			UserID: purgedID,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Action != SyncActionIgnored || len(sink.upserts) != 0 {
			t.Fatalf("expected ignored, got res=%+v upserts=%d", res, len(sink.upserts))
		}
	})

	t.Run("non-profile event kinds are ignored", func(t *testing.T) {
		sink := &stubProfileSyncSink{}
		res, err := SyncAccountEvent(context.Background(), dir, sink, iam.Event{
			ID:     "evt_role_1",
			Type:   iam.EventRoleGranted,
			UserID: userID,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Action != SyncActionIgnored || len(sink.upserts) != 0 || len(sink.erased) != 0 {
			t.Fatalf("expected ignored, got res=%+v", res)
		}
	})

	t.Run("profiles.ErrErased on upsert is ignored cleanly", func(t *testing.T) {
		sink := &stubProfileSyncSink{
			upsertFn: func(context.Context, client.ProfileUpsert) (profiles.Profile, error) {
				return profiles.Profile{}, profiles.ErrErased
			},
		}
		res, err := SyncAccountEvent(context.Background(), dir, sink, iam.Event{
			ID:     "evt_erased_1",
			Type:   iam.EventUserEmailChanged,
			UserID: userID,
		})
		if err != nil {
			t.Fatalf("unexpected error on ErrErased: %v", err)
		}
		if res.Action != SyncActionIgnored {
			t.Fatalf("action = %q, want ignored", res.Action)
		}
	})

	t.Run("directory and sink errors propagate", func(t *testing.T) {
		dirErr := errors.New("authkit db down")
		badDir := &stubUserDirectory{err: dirErr}
		if _, err := SyncAccountEvent(context.Background(), badDir, &stubProfileSyncSink{}, iam.Event{
			Type:   iam.EventUserRegistered,
			UserID: userID,
		}); !errors.Is(err, dirErr) {
			t.Fatalf("dir err = %v, want %v", err, dirErr)
		}

		sinkErr := errors.New("ui server unavailable")
		badSink := &stubProfileSyncSink{
			eraseFn: func(context.Context, string, ...client.EraseOption) error { return sinkErr },
		}
		if _, err := SyncAccountEvent(context.Background(), dir, badSink, iam.Event{
			Type:   iam.EventUserPurged,
			UserID: userID,
		}); !errors.Is(err, sinkErr) {
			t.Fatalf("erase err = %v, want %v", err, sinkErr)
		}
	})
}

func TestSyncAccountEventWithoutDirectory(t *testing.T) {
	userID := uuid.NewString()
	now := time.Date(2026, 12, 9, 19, 15, 0, 0, time.UTC)

	cases := []struct {
		name      string
		evt       iam.Event
		checkKey  string
		checkWant any
	}{
		{
			name:      "user.email_verified",
			evt:       iam.Event{Type: "user.email_verified", UserID: userID, OccurredAt: now},
			checkKey:  "email_verified",
			checkWant: true,
		},
		{
			name:      "user.phone_verified",
			evt:       iam.Event{Type: "user.phone_verified", UserID: userID, OccurredAt: now},
			checkKey:  "phone_verified",
			checkWant: true,
		},
		{
			name:      "user.locale_changed",
			evt:       iam.Event{Type: "user.locale_changed", UserID: userID, Current: "ja-JP", OccurredAt: now},
			checkKey:  "locale",
			checkWant: "ja-JP",
		},
		{
			name:      "user.banned",
			evt:       iam.Event{Type: iam.EventUserBanned, UserID: userID, OccurredAt: now},
			checkKey:  "account_status",
			checkWant: "banned",
		},
		{
			name:      "user.deleted",
			evt:       iam.Event{Type: iam.EventUserDeleted, UserID: userID, OccurredAt: now},
			checkKey:  "deleted",
			checkWant: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sink := &stubProfileSyncSink{}
			res, err := SyncAccountEvent(context.Background(), nil, sink, tc.evt)
			if err != nil {
				t.Fatalf("SyncAccountEvent error = %v", err)
			}
			if res.Action != SyncActionProfileUpdated || len(sink.upserts) != 1 {
				t.Fatalf("res=%+v upserts=%d", res, len(sink.upserts))
			}
			traits := sink.upserts[0].Traits
			if _, err := profiles.ValidateTraits(traits); err != nil {
				t.Fatalf("ValidateTraits failed: %v", err)
			}
			if traits[tc.checkKey] != tc.checkWant {
				t.Fatalf("traits[%q] = %v, want %v", tc.checkKey, traits[tc.checkKey], tc.checkWant)
			}
		})
	}
}

func TestAccountSyncFunc(t *testing.T) {
	activeID := uuid.NewString()
	purgedID := uuid.NewString()
	dir := &stubUserDirectory{
		users: map[string]iam.User{
			activeID: {ID: activeID, Username: "bob", EmailVerified: true},
		},
	}
	sink := &stubProfileSyncSink{}
	syncFn := AccountSyncFunc(dir, sink)

	if err := syncFn(context.Background(), activeID); err != nil {
		t.Fatalf("syncFn active error = %v", err)
	}
	if len(sink.upserts) != 1 || sink.upserts[0].UserID != activeID {
		t.Fatalf("expected active profile upsert, got %+v", sink.upserts)
	}

	if err := syncFn(context.Background(), purgedID); err != nil {
		t.Fatalf("syncFn purged error = %v", err)
	}
	if len(sink.erased) != 1 || sink.erased[0] != purgedID {
		t.Fatalf("expected purged user erase, got %+v", sink.erased)
	}
}

func TestAccountEventTailerCursorAdvancementAndErrorRetention(t *testing.T) {
	u1 := uuid.NewString()
	u2 := uuid.NewString()
	dir := &stubUserDirectory{
		users: map[string]iam.User{
			u1: {ID: u1, Username: "u1", EmailVerified: true},
		},
	}

	t.Run("drains multiple pages and saves cursor per page", func(t *testing.T) {
		savedCursors := []string{}
		persisted := "cur_0"

		src := &stubEventSource{
			pages: []iam.EventPage{
				{
					Events: []iam.Event{
						{ID: "e1", Type: iam.EventUserRegistered, UserID: u1},
						{ID: "e2", Type: iam.EventRoleGranted, UserID: u1},
					},
					NextCursor: "cur_1",
					HasMore:    true,
				},
				{
					Events: []iam.Event{
						{ID: "e3", Type: iam.EventUserPurged, UserID: u2},
					},
					NextCursor: "cur_2",
					HasMore:    false,
				},
			},
		}
		sink := &stubProfileSyncSink{}

		tailer, err := NewAccountEventTailer(AccountEventTailerConfig{
			Events: src,
			Users:  dir,
			Sink:   sink,
			LoadCursor: func(context.Context) (string, error) {
				return persisted, nil
			},
			SaveCursor: func(_ context.Context, cur string) error {
				persisted = cur
				savedCursors = append(savedCursors, cur)
				return nil
			},
			BatchSize: 50,
		})
		if err != nil {
			t.Fatalf("NewAccountEventTailer: %v", err)
		}

		res, err := tailer.PollOnce(context.Background())
		if err != nil {
			t.Fatalf("PollOnce: %v", err)
		}
		if res.EventsProcessed != 3 || res.ProfilesUpdated != 1 || res.UsersErased != 1 || res.EventsIgnored != 1 {
			t.Fatalf("unexpected PollResult: %+v", res)
		}
		if res.Cursor != "cur_2" || tailer.Cursor() != "cur_2" || persisted != "cur_2" {
			t.Fatalf("cursor = %q/%q/%q, want cur_2", res.Cursor, tailer.Cursor(), persisted)
		}
		if len(savedCursors) != 2 || savedCursors[0] != "cur_1" || savedCursors[1] != "cur_2" {
			t.Fatalf("savedCursors = %v, want [cur_1 cur_2]", savedCursors)
		}
		if len(src.queries) != 2 || src.queries[0].After != "cur_0" || src.queries[1].After != "cur_1" {
			t.Fatalf("unexpected queries: %+v", src.queries)
		}
	})

	t.Run("error during page processing retains previous cursor", func(t *testing.T) {
		persisted := "cur_before"
		savedCount := 0
		wantErr := errors.New("temporary sink failure")

		src := &stubEventSource{
			pages: []iam.EventPage{
				{
					Events: []iam.Event{
						{ID: "e_fail", Type: iam.EventUserPurged, UserID: u2},
					},
					NextCursor: "cur_after_fail",
					HasMore:    false,
				},
			},
		}
		sink := &stubProfileSyncSink{
			eraseFn: func(context.Context, string, ...client.EraseOption) error {
				return wantErr
			},
		}

		tailer, err := NewAccountEventTailer(AccountEventTailerConfig{
			Events: src,
			Users:  dir,
			Sink:   sink,
			LoadCursor: func(context.Context) (string, error) {
				return persisted, nil
			},
			SaveCursor: func(_ context.Context, cur string) error {
				savedCount++
				persisted = cur
				return nil
			},
		})
		if err != nil {
			t.Fatalf("NewAccountEventTailer: %v", err)
		}

		if _, err := tailer.PollOnce(context.Background()); !errors.Is(err, wantErr) {
			t.Fatalf("PollOnce err = %v, want %v", err, wantErr)
		}
		if savedCount != 0 || persisted != "cur_before" {
			t.Fatalf("cursor must not advance on error: savedCount=%d persisted=%q", savedCount, persisted)
		}
	})

	t.Run("Run polls and exits cleanly on context cancellation", func(t *testing.T) {
		src := &stubEventSource{
			pages: []iam.EventPage{
				{
					Events:     []iam.Event{{ID: "e_run", Type: iam.EventUserPurged, UserID: u2}},
					NextCursor: "cur_run_1",
				},
			},
		}
		sink := &stubProfileSyncSink{}
		tailer, err := NewAccountEventTailer(AccountEventTailerConfig{
			Events:   src,
			Sink:     sink,
			Interval: 10 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewAccountEventTailer: %v", err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		err = tailer.Run(ctx)
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v, want context cancellation", err)
		}
		if len(sink.erased) != 1 || tailer.Cursor() != "cur_run_1" {
			t.Fatalf("expected Run to process event and advance cursor, erased=%v cursor=%q", sink.erased, tailer.Cursor())
		}
	})
}

func TestWebhookHandlerAuthKit(t *testing.T) {
	userID := uuid.NewString()
	secret := testSyncWebhookSecret(t)
	now := time.Date(2026, 12, 9, 19, 45, 0, 0, time.UTC)

	sink := &stubProfileSyncSink{}
	h, err := NewWebhookHandler(WebhookConfig{
		Secret: secret,
		Sink:   sink,
		Now:    func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewWebhookHandler: %v", err)
	}

	post := func(body []byte, ts time.Time, signWith string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/authkit", bytes.NewReader(body))
		if signWith != "" {
			req.Header.Set(HeaderWebhookID, "msg_ak_1")
			req.Header.Set(HeaderWebhookTimestamp, strconv.FormatInt(ts.Unix(), 10))
			req.Header.Set(HeaderWebhookSignature, SignWebhook("msg_ak_1", ts, body, signWith))
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	t.Run("valid signed user.registered with embedded fields", func(t *testing.T) {
		body := []byte(`{"id":"evt_1","type":"user.registered","user_id":"` + userID + `","username":"carol","email_verified":true,"locale":"fr-FR"}`)
		rec := post(body, now, secret)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if len(sink.upserts) != 1 {
			t.Fatalf("upserts = %d, want 1", len(sink.upserts))
		}
		traits := sink.upserts[0].Traits
		if traits["username"] != "carol" || traits["email_verified"] != true || traits["locale"] != "fr-FR" {
			t.Fatalf("unexpected traits: %+v", traits)
		}
	})

	t.Run("valid signed user.purged triggers erasure", func(t *testing.T) {
		body := []byte(`{"id":"evt_2","type":"user.purged","user_id":"` + userID + `"}`)
		rec := post(body, now, secret)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if len(sink.erased) != 1 || sink.erased[0] != userID {
			t.Fatalf("erased = %v, want [%s]", sink.erased, userID)
		}
	})

	t.Run("unknown event returns 200 ignored", func(t *testing.T) {
		body := []byte(`{"id":"evt_3","type":"group.created","group_id":"grp_1"}`)
		rec := post(body, now, secret)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		var resp map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp["ignored"] != true {
			t.Fatalf("resp = %v, want ignored=true", resp)
		}
	})

	t.Run("bad signature returns 401", func(t *testing.T) {
		body := []byte(`{"id":"evt_4","type":"user.purged","user_id":"` + userID + `"}`)
		rec := post(body, now, testSyncWebhookSecret(t))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("expired timestamp returns 401", func(t *testing.T) {
		body := []byte(`{"id":"evt_5","type":"user.purged","user_id":"` + userID + `"}`)
		rec := post(body, now.Add(-10*time.Minute), secret)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("status = %d, want 401", rec.Code)
		}
	})

	t.Run("missing user_id on user.purged returns 400", func(t *testing.T) {
		body := []byte(`{"id":"evt_6","type":"user.purged"}`)
		rec := post(body, now, secret)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("multi-tenant SinkForScope routes by scope", func(t *testing.T) {
		var gotScope string
		tenantSink := &stubProfileSyncSink{}
		multiH, err := NewWebhookHandler(WebhookConfig{
			Secret: secret,
			SinkForScope: func(_ context.Context, scope string) (ProfileSyncSink, error) {
				gotScope = scope
				return tenantSink, nil
			},
			Now: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewWebhookHandler: %v", err)
		}
		body := []byte(`{"id":"evt_mt","scope":"site-a","type":"user.purged","user_id":"` + userID + `"}`)
		req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/authkit", bytes.NewReader(body))
		req.Header.Set(HeaderWebhookID, "msg_mt")
		req.Header.Set(HeaderWebhookTimestamp, strconv.FormatInt(now.Unix(), 10))
		req.Header.Set(HeaderWebhookSignature, SignWebhook("msg_mt", now, body, secret))
		rec := httptest.NewRecorder()
		multiH.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
		}
		if gotScope != "site-a" || len(tenantSink.erased) != 1 {
			t.Fatalf("gotScope=%q erased=%v", gotScope, tenantSink.erased)
		}
	})
}
