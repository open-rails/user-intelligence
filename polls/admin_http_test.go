package polls

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type stubAdminStore struct {
	stubStore
	createCalls []CreateQuestionInput
	closeCalls  []struct {
		scope, appID, id string
	}
	publishCalls []struct {
		scope, appID, id string
	}
	deleteCalls []struct {
		scope, appID, id string
	}
	updateCalls []UpdateQuestionInput
	reopenCalls []struct {
		scope, appID, id string
		closesAt         *time.Time
	}

	createResult  Question
	createErr     error
	closeResult   Question
	closeErr      error
	publishResult Question
	publishErr    error
	deleteErr     error
	updateResult  Question
	updateErr     error
	reopenResult  Question
	reopenErr     error
}

func (s *stubAdminStore) CreateQuestion(_ context.Context, in CreateQuestionInput) (Question, error) {
	s.createCalls = append(s.createCalls, in)
	if s.createErr != nil {
		return Question{}, s.createErr
	}
	norm, err := ValidateCreateQuestion(in)
	if err != nil {
		return Question{}, err
	}
	if s.createResult.ID != "" {
		return s.createResult, nil
	}
	opts := make([]Option, len(norm.Options))
	for i, o := range norm.Options {
		opts[i] = Option{ID: o.ID, QuestionID: testQID, Label: o.Label, ImageKey: o.ImageKey, Position: i}
	}
	return Question{
		ID:              testQID,
		Scope:           norm.Scope,
		AppID:           norm.AppID,
		Question:        norm.Question,
		Language:        norm.Language,
		MaxChoices:      norm.MaxChoices,
		AllowVoteChange: norm.AllowVoteChange,
		IsActive:        *norm.IsActive,
		LiveAt:          norm.LiveAt,
		ClosesAt:        norm.ClosesAt,
		Subject:         norm.Subject,
		Options:         opts,
		ViewerChoices:   []string{},
	}, nil
}

func (s *stubAdminStore) CloseQuestion(_ context.Context, scope, questionID string) (Question, error) {
	return s.CloseQuestionForApp(context.Background(), scope, "", questionID)
}

func (s *stubAdminStore) CloseQuestionForApp(_ context.Context, scope, appID, questionID string) (Question, error) {
	s.closeCalls = append(s.closeCalls, struct{ scope, appID, id string }{scope, appID, questionID})
	if s.closeErr != nil {
		return Question{}, s.closeErr
	}
	return s.closeResult, nil
}

func (s *stubAdminStore) PublishQuestion(_ context.Context, scope, appID, questionID string) (Question, error) {
	s.publishCalls = append(s.publishCalls, struct{ scope, appID, id string }{scope, appID, questionID})
	if s.publishErr != nil {
		return Question{}, s.publishErr
	}
	return s.publishResult, nil
}

func (s *stubAdminStore) DeleteDraftQuestion(_ context.Context, scope, appID, questionID string) error {
	s.deleteCalls = append(s.deleteCalls, struct{ scope, appID, id string }{scope, appID, questionID})
	return s.deleteErr
}

func (s *stubAdminStore) UpdateQuestion(_ context.Context, in UpdateQuestionInput) (Question, error) {
	s.updateCalls = append(s.updateCalls, in)
	if s.updateErr != nil {
		return Question{}, s.updateErr
	}
	if _, err := ValidateUpdateQuestion(in); err != nil {
		return Question{}, err
	}
	return s.updateResult, nil
}

func (s *stubAdminStore) ReopenQuestion(_ context.Context, scope, appID, questionID string, closesAt *time.Time) (Question, error) {
	s.reopenCalls = append(s.reopenCalls, struct {
		scope, appID, id string
		closesAt         *time.Time
	}{scope, appID, questionID, closesAt})
	if s.reopenErr != nil {
		return Question{}, s.reopenErr
	}
	return s.reopenResult, nil
}

func TestAdminHandlerListCreateGetClose(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	closedAt := now.Add(time.Minute)
	draft := Question{
		ID:            testQID,
		Scope:         "site-main",
		Question:      "Draft question?",
		Language:      "en",
		MaxChoices:    1,
		IsActive:      false,
		LiveAt:        now.Add(time.Hour),
		Options:       []Option{},
		ViewerChoices: []string{},
	}
	st := &stubAdminStore{
		stubStore: stubStore{
			listResult: QuestionPage{
				Items:      []Question{draft},
				NextCursor: "cur-2",
				HasMore:    true,
			},
			getResult: draft,
		},
		closeResult: Question{
			ID:            testQID,
			Scope:         "site-main",
			Question:      "Draft question?",
			Language:      "en",
			MaxChoices:    1,
			IsActive:      false,
			ClosesAt:      &closedAt,
			Options:       []Option{},
			ViewerChoices: []string{},
		},
	}

	h := AdminHandler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main"}, nil
	}, WithNow(func() time.Time { return now }))

	// Default GET /questions includes closed & inactive questions and forwards pagination/filters.
	rr := getReq(h, "/questions?language=ja&month=2026-12&limit=25&cursor=cur-1&subject_system=contentkit&subject_type=post&subject_id=post_7")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	var page QuestionPage
	if err := json.Unmarshal(rr.Body.Bytes(), &page); err != nil {
		t.Fatalf("decode page: %v", err)
	}
	if len(page.Items) != 1 || !page.HasMore || page.NextCursor != "cur-2" {
		t.Fatalf("unexpected page: %+v", page)
	}
	got := st.listOpts[0]
	if got.Scope != "site-main" || !got.IncludeClosed || !got.IncludeInactive || got.Language != "ja" || got.Month != "2026-12" || got.Limit != 25 || got.Cursor != "cur-1" {
		t.Fatalf("unexpected list opts: %+v", got)
	}
	if got.Subject == nil || got.Subject.System != "contentkit" || got.Subject.Type != "post" || got.Subject.ID != "post_7" {
		t.Fatalf("unexpected subject: %+v", got.Subject)
	}

	// Explicit include_closed=false & include_inactive=false overrides defaults.
	rr = getReq(h, "/questions?include_closed=false&include_inactive=false")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions active only: status=%d body=%s", rr.Code, rr.Body.String())
	}
	got = st.listOpts[1]
	if got.IncludeClosed || got.IncludeInactive {
		t.Fatalf("expected include_closed=false, include_inactive=false; got %+v", got)
	}

	// Nil items slice normalizes to empty JSON array [].
	st.listResult = QuestionPage{}
	rr = getReq(h, "/questions")
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"items":[]`) {
		t.Fatalf("empty list response = %d %s", rr.Code, rr.Body.String())
	}

	// POST /questions creates a poll and overrides any client-supplied scope.
	rr = postJSON(h, "/questions", map[string]any{
		"scope":             "spoofed-scope",
		"question":          "Which themes next?",
		"language":          "en",
		"max_choices":       2,
		"allow_vote_change": true,
		"is_active":         false,
		"options":           []map[string]string{{"label": "Dark"}, {"label": "Solarized"}},
	})
	if rr.Code != http.StatusCreated {
		t.Fatalf("POST /questions: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var created Question
	if err := json.Unmarshal(rr.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode created: %v", err)
	}
	if created.Scope != "site-main" || created.IsActive || created.MaxChoices != 2 || !created.AllowVoteChange {
		t.Fatalf("unexpected created poll: %+v", created)
	}
	if len(st.createCalls) != 1 || st.createCalls[0].Scope != "site-main" {
		t.Fatalf("create call scope not forced to operator scope: %+v", st.createCalls)
	}

	// GET /questions/{id} returns drafts and scheduled polls (unlike public Handler).
	rr = getReq(h, "/questions/"+testQID)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions/{id}: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.getCalls) != 1 || st.getCalls[0].scope != "site-main" || st.getCalls[0].id != testQID {
		t.Fatalf("unexpected getCalls: %+v", st.getCalls)
	}

	// POST /questions/{id}/close closes without requiring a body.
	req := httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/close", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /questions/{id}/close: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var closed Question
	if err := json.Unmarshal(rr.Body.Bytes(), &closed); err != nil {
		t.Fatalf("decode closed: %v", err)
	}
	if closed.IsActive || closed.ClosesAt == nil {
		t.Fatalf("unexpected closed poll: %+v", closed)
	}
	if len(st.closeCalls) != 1 || st.closeCalls[0].scope != "site-main" || st.closeCalls[0].id != testQID {
		t.Fatalf("unexpected closeCalls: %+v", st.closeCalls)
	}
}

func TestAdminHandlerAuthAndValidationErrors(t *testing.T) {
	st := &stubAdminStore{}
	var authErr error
	h := AdminHandler(st, func(_ *http.Request) (Viewer, error) {
		if authErr != nil {
			return Viewer{}, authErr
		}
		return Viewer{Scope: "site-main"}, nil
	})

	// 401 Unauthenticated.
	authErr = ErrUnauthenticated
	rr := getReq(h, "/questions")
	if rr.Code != http.StatusUnauthorized || decodeErrCode(t, rr) != CodeUnauthenticated {
		t.Fatalf("unauthenticated: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// 403 Forbidden.
	authErr = ErrForbidden
	rr = getReq(h, "/questions")
	if rr.Code != http.StatusForbidden || decodeErrCode(t, rr) != CodeForbidden {
		t.Fatalf("forbidden: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// 500 Internal error on unexpected identify error.
	authErr = errors.New("db down")
	rr = getReq(h, "/questions")
	if rr.Code != http.StatusInternalServerError || decodeErrCode(t, rr) != CodeInternal {
		t.Fatalf("identify internal error: status=%d body=%s", rr.Code, rr.Body.String())
	}
	authErr = nil

	// Query validation errors.
	badQueries := []string{
		"/questions?include_closed=maybe",
		"/questions?include_inactive=nope",
		"/questions?limit=0",
		"/questions?limit=101",
		"/questions?month=2026-13",
		"/questions?subject_system=contentkit",
	}
	for _, path := range badQueries {
		rr = getReq(h, path)
		if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
			t.Errorf("%s: status=%d body=%s", path, rr.Code, rr.Body.String())
		}
	}

	// Non-JSON content-type -> 415.
	req := httptest.NewRequest(http.MethodPost, "/questions", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "text/plain")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnsupportedMediaType || decodeErrCode(t, rr) != CodeUnsupported {
		t.Fatalf("non-JSON: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Unknown JSON field -> 400.
	rr = postJSON(h, "/questions", map[string]any{
		"question": "Q?",
		"options":  []map[string]string{{"label": "A"}, {"label": "B"}},
		"extra":    true,
	})
	if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("unknown field: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Oversized body -> 413.
	big := bytes.Repeat([]byte("a"), MaxCreateQuestionBodyBytes+10)
	req = httptest.NewRequest(http.MethodPost, "/questions", bytes.NewReader(big))
	req.Header.Set("Content-Type", "application/json")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge || decodeErrCode(t, rr) != CodeTooLarge {
		t.Fatalf("oversized body: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Close not found -> 404.
	st.closeErr = ErrNotFound
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/close", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound || decodeErrCode(t, rr) != CodeNotFound {
		t.Fatalf("close not found: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Unknown route -> 404.
	rr = getReq(h, "/unknown")
	if rr.Code != http.StatusNotFound || decodeErrCode(t, rr) != CodeNotFound {
		t.Fatalf("unknown route: status=%d body=%s", rr.Code, rr.Body.String())
	}
}

func TestAdminHandlerPublishDeleteAndAppIDIsolation(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	st := &stubAdminStore{
		stubStore: stubStore{
			listResult: QuestionPage{Items: []Question{}},
			getResult:  Question{ID: testQID, Scope: "tenant-1", AppID: "https://site-a.example", IsActive: false, Options: []Option{}, ViewerChoices: []string{}},
		},
		publishResult: Question{ID: testQID, Scope: "tenant-1", AppID: "https://site-a.example", IsActive: true, LiveAt: now, Options: []Option{}, ViewerChoices: []string{}},
		closeResult:   Question{ID: testQID, Scope: "tenant-1", AppID: "https://site-a.example", IsActive: false, ClosesAt: &now, Options: []Option{}, ViewerChoices: []string{}},
	}
	h := AdminHandler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "tenant-1", AppID: "https://site-a.example"}, nil
	}, WithNow(func() time.Time { return now }))

	// POST /questions overwrites spoofed client app_id with Identify's AppID.
	rr := postJSON(h, "/questions", map[string]any{
		"scope":     "spoofed-scope",
		"app_id":    "https://site-b.example",
		"question":  "Draft?",
		"is_active": false,
		"options":   []map[string]string{{"label": "A"}, {"label": "B"}},
	})
	if rr.Code != http.StatusCreated {
		t.Fatalf("POST /questions: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.createCalls) != 1 || st.createCalls[0].Scope != "tenant-1" || st.createCalls[0].AppID != "https://site-a.example" {
		t.Fatalf("create did not force Scope/AppID: %+v", st.createCalls)
	}

	// GET /questions and GET /questions/{id} thread AppID.
	rr = getReq(h, "/questions")
	if rr.Code != http.StatusOK || st.listOpts[0].AppID != "https://site-a.example" {
		t.Fatalf("admin list AppID: status=%d opts=%+v", rr.Code, st.listOpts)
	}
	rr = getReq(h, "/questions/"+testQID)
	if rr.Code != http.StatusOK || st.getCalls[0].viewer.AppID != "https://site-a.example" {
		t.Fatalf("admin get AppID: status=%d calls=%+v", rr.Code, st.getCalls)
	}

	// POST /questions/{id}/publish publishes draft with AppID.
	req := httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/publish", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /publish: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.publishCalls) != 1 || st.publishCalls[0].scope != "tenant-1" || st.publishCalls[0].appID != "https://site-a.example" || st.publishCalls[0].id != testQID {
		t.Fatalf("unexpected publishCalls: %+v", st.publishCalls)
	}

	// Publishing a non-draft returns 409 not_draft; missing returns 404.
	st.publishErr = ErrNotDraft
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/publish", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict || decodeErrCode(t, rr) != CodeNotDraft {
		t.Fatalf("publish ErrNotDraft: status=%d body=%s", rr.Code, rr.Body.String())
	}
	st.publishErr = ErrNotFound
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/publish", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound || decodeErrCode(t, rr) != CodeNotFound {
		t.Fatalf("publish ErrNotFound: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// POST /questions/{id}/close uses CloseQuestionForApp with AppID.
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/close", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /close: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.closeCalls) != 1 || st.closeCalls[0].appID != "https://site-a.example" {
		t.Fatalf("unexpected closeCalls: %+v", st.closeCalls)
	}

	// DELETE /questions/{id} soft-deletes a zero-vote draft (204) and maps ErrNotDraft (409).
	req = httptest.NewRequest(http.MethodDelete, "/questions/"+testQID, nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNoContent {
		t.Fatalf("DELETE draft: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.deleteCalls) != 1 || st.deleteCalls[0].appID != "https://site-a.example" {
		t.Fatalf("unexpected deleteCalls: %+v", st.deleteCalls)
	}
	st.deleteErr = ErrNotDraft
	req = httptest.NewRequest(http.MethodDelete, "/questions/"+testQID, nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict || decodeErrCode(t, rr) != CodeNotDraft {
		t.Fatalf("DELETE non-draft: status=%d body=%s", rr.Code, rr.Body.String())
	}
}

type legacyAdminStore struct {
	stubStore
}

func (l *legacyAdminStore) CreateQuestion(_ context.Context, in CreateQuestionInput) (Question, error) {
	return Question{ID: testQID, Scope: in.Scope}, nil
}

func (l *legacyAdminStore) CloseQuestion(_ context.Context, scope, id string) (Question, error) {
	return Question{ID: id, Scope: scope}, nil
}

func TestAdminHandlerFailsClosedWhenAppScopedCloseUnsupported(t *testing.T) {
	h := AdminHandler(&legacyAdminStore{}, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "tenant-1", AppID: "https://site-a.example"}, nil
	})
	req := httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/close", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusInternalServerError || decodeErrCode(t, rr) != CodeInternal {
		t.Fatalf("expected fail-closed 500 when AppScopedCloser unsupported, got %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/publish", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotImplemented || decodeErrCode(t, rr) != CodeNotImplemented {
		t.Fatalf("expected 501 when QuestionPublisher unsupported, got %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPatch, "/questions/"+testQID, strings.NewReader(`{"question":"Updated?"}`))
	req.Header.Set("Content-Type", "application/json")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotImplemented || decodeErrCode(t, rr) != CodeNotImplemented {
		t.Fatalf("expected 501 when QuestionUpdater unsupported, got %d %s", rr.Code, rr.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/reopen", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotImplemented || decodeErrCode(t, rr) != CodeNotImplemented {
		t.Fatalf("expected 501 when QuestionReopener unsupported, got %d %s", rr.Code, rr.Body.String())
	}
}

func TestAdminHandlerUpdateAndReopen(t *testing.T) {
	now := time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC)
	futureClose := now.Add(24 * time.Hour)
	st := &stubAdminStore{
		updateResult: Question{
			ID:              testQID,
			Scope:           "tenant-1",
			AppID:           "https://site-a.example",
			Question:        "Edited question?",
			Language:        "ja",
			MaxChoices:      2,
			AllowVoteChange: true,
			IsActive:        false,
			Options:         []Option{},
			ViewerChoices:   []string{},
		},
		reopenResult: Question{
			ID:            testQID,
			Scope:         "tenant-1",
			AppID:         "https://site-a.example",
			Question:      "Edited question?",
			Language:      "ja",
			MaxChoices:    2,
			IsActive:      true,
			LiveAt:        now,
			ClosesAt:      nil,
			Options:       []Option{},
			ViewerChoices: []string{},
		},
	}
	h := AdminHandler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "tenant-1", AppID: "https://site-a.example"}, nil
	}, WithNow(func() time.Time { return now }))

	// PATCH /questions/{id} forces Scope, AppID, QuestionID and decodes nullable closes_at.
	body := `{"scope":"spoofed","app_id":"https://site-b.example","question":"Edited question?","language":"ja","allow_vote_change":true,"closes_at":null}`
	req := httptest.NewRequest(http.MethodPatch, "/questions/"+testQID, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("PATCH /questions/{id}: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.updateCalls) != 1 {
		t.Fatalf("expected 1 update call, got %d", len(st.updateCalls))
	}
	call := st.updateCalls[0]
	if call.Scope != "tenant-1" || call.AppID != "https://site-a.example" || call.QuestionID != testQID {
		t.Fatalf("update call did not force Scope/AppID/QuestionID: %+v", call)
	}
	if !call.ClosesAt.Set || call.ClosesAt.Value != nil {
		t.Fatalf("expected ClosesAt explicitly cleared, got %+v", call.ClosesAt)
	}

	// PATCH with ErrNotDraft returns 409 not_draft; ErrNotFound returns 404.
	st.updateErr = ErrNotDraft
	req = httptest.NewRequest(http.MethodPatch, "/questions/"+testQID, strings.NewReader(`{"options":[{"label":"A"},{"label":"B"}]}`))
	req.Header.Set("Content-Type", "application/json")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict || decodeErrCode(t, rr) != CodeNotDraft {
		t.Fatalf("PATCH ErrNotDraft: status=%d body=%s", rr.Code, rr.Body.String())
	}

	st.updateErr = ErrNotFound
	req = httptest.NewRequest(http.MethodPatch, "/questions/"+testQID, strings.NewReader(`{"question":"X?"}`))
	req.Header.Set("Content-Type", "application/json")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound || decodeErrCode(t, rr) != CodeNotFound {
		t.Fatalf("PATCH ErrNotFound: status=%d body=%s", rr.Code, rr.Body.String())
	}
	st.updateErr = nil

	// POST /questions/{id}/reopen works with empty body (no Content-Type required).
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/reopen", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /reopen empty body: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.reopenCalls) != 1 || st.reopenCalls[0].scope != "tenant-1" || st.reopenCalls[0].appID != "https://site-a.example" || st.reopenCalls[0].closesAt != nil {
		t.Fatalf("unexpected reopenCalls: %+v", st.reopenCalls)
	}

	// POST /questions/{id}/reopen accepts optional closes_at JSON body.
	reopenBody, _ := json.Marshal(map[string]any{"closes_at": futureClose})
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/reopen", bytes.NewReader(reopenBody))
	req.Header.Set("Content-Type", "application/json")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST /reopen with closes_at: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.reopenCalls) != 2 || st.reopenCalls[1].closesAt == nil || !st.reopenCalls[1].closesAt.Equal(futureClose) {
		t.Fatalf("expected futureClose in reopenCalls[1], got %+v", st.reopenCalls)
	}

	// POST /reopen maps ErrNotClosed -> 409 not_closed and ErrNotFound -> 404 not_found.
	st.reopenErr = ErrNotClosed
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/reopen", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusConflict || decodeErrCode(t, rr) != CodeNotClosed {
		t.Fatalf("reopen ErrNotClosed: status=%d body=%s", rr.Code, rr.Body.String())
	}

	st.reopenErr = ErrNotFound
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/reopen", nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusNotFound || decodeErrCode(t, rr) != CodeNotFound {
		t.Fatalf("reopen ErrNotFound: status=%d body=%s", rr.Code, rr.Body.String())
	}
}
