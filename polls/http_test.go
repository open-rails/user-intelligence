package polls

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
)

type stubStore struct {
	listOpts []ListQuestionsOptions
	getCalls []struct {
		scope, id string
		viewer    ViewerRef
	}
	voteCalls []VoteInput

	listResult []Question
	listErr    error
	getResult  Question
	getErr     error
	voteResult Question
	voteErr    error
}

func (s *stubStore) ListQuestions(_ context.Context, opts ListQuestionsOptions) ([]Question, error) {
	s.listOpts = append(s.listOpts, opts)
	return s.listResult, s.listErr
}

func (s *stubStore) GetQuestion(_ context.Context, scope, questionID string, viewer ViewerRef) (Question, error) {
	s.getCalls = append(s.getCalls, struct {
		scope, id string
		viewer    ViewerRef
	}{scope, questionID, viewer})
	return s.getResult, s.getErr
}

func (s *stubStore) Vote(_ context.Context, in VoteInput) (Question, error) {
	s.voteCalls = append(s.voteCalls, in)
	if s.voteErr != nil {
		return Question{}, s.voteErr
	}
	if _, err := ValidateVote(in); err != nil {
		return Question{}, err
	}
	return s.voteResult, nil
}

func postJSON(h http.Handler, path string, body any) *httptest.ResponseRecorder {
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req := httptest.NewRequest(http.MethodPost, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func getReq(h http.Handler, path string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func decodeErrCode(t *testing.T, rr *httptest.ResponseRecorder) string {
	t.Helper()
	var env struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error envelope %q: %v", rr.Body.String(), err)
	}
	return env.Error.Code
}

func TestHandlerListAndGetQuestions(t *testing.T) {
	st := &stubStore{
		listResult: []Question{{ID: testQID, Scope: "site-main", Question: "Fav?", MaxChoices: 2, Options: []Option{}, ViewerChoices: []string{}}},
		getResult:  Question{ID: testQID, Scope: "site-main", Question: "Fav?", MaxChoices: 2, Options: []Option{}, ViewerChoices: []string{testOpt1}},
	}
	var currentUser string
	h := Handler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main", UserID: currentUser}, nil
	})

	// Anonymous list with language, subject, and visitor_id.
	rr := getReq(h, "/questions?language=en&subject_system=contentkit&subject_type=post&subject_id=post_9&visitor_id=vis-1")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	if len(st.listOpts) != 1 {
		t.Fatalf("expected 1 list call, got %d", len(st.listOpts))
	}
	gotOpts := st.listOpts[0]
	if gotOpts.Language != "en" || gotOpts.Subject == nil || gotOpts.Subject.System != "contentkit" || gotOpts.Subject.Type != "post" || gotOpts.Subject.ID != "post_9" {
		t.Fatalf("unexpected list opts: %+v", gotOpts)
	}
	if gotOpts.Viewer.UserID != "" || gotOpts.Viewer.VisitorToken != "vis-1" {
		t.Fatalf("unexpected anonymous viewer ref: %+v", gotOpts.Viewer)
	}

	// Partial subject query returns 400.
	rr = getReq(h, "/questions?subject_system=contentkit&subject_type=post")
	if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("partial subject: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Authenticated GET /questions/{id} prefers UserID over visitor_id query param.
	currentUser = testUserA
	rr = getReq(h, "/questions/"+testQID+"?visitor_id=ignored-vis")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions/{id}: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.getCalls) != 1 || st.getCalls[0].viewer.UserID != testUserA || st.getCalls[0].viewer.VisitorToken != "" {
		t.Fatalf("authenticated viewer ref leaked visitor_id: %+v", st.getCalls)
	}
}

func TestHandlerVoteOptionIDAndOptionIDsAndErrors(t *testing.T) {
	st := &stubStore{
		voteResult: Question{ID: testQID, Scope: "site-main", MaxChoices: 3, TotalVoters: 1, TotalVotes: 2, Options: []Option{}, ViewerChoices: []string{testOpt1, testOpt2}},
	}
	var currentUser string
	h := Handler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main", UserID: currentUser}, nil
	})

	// Multi-select option_ids[] as anonymous visitor.
	rr := postJSON(h, "/questions/"+testQID+"/vote", map[string]any{
		"option_ids": []string{testOpt1, testOpt2},
		"visitor_id": "vis-42",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("POST multi-select vote: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	if len(st.voteCalls) != 1 || !slices.Equal(st.voteCalls[0].OptionIDs, []string{testOpt1, testOpt2}) || st.voteCalls[0].VisitorToken != "vis-42" {
		t.Fatalf("unexpected multi-select vote call: %+v", st.voteCalls)
	}

	// Single-select backwards-compatible option_id as signed-in user (ignores visitor_id).
	currentUser = testUserA
	rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{
		"option_id":  testOpt3,
		"visitor_id": "vis-ignored",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("POST single option_id vote: status=%d body=%s", rr.Code, rr.Body.String())
	}
	last := st.voteCalls[len(st.voteCalls)-1]
	if !slices.Equal(last.OptionIDs, []string{testOpt3}) || last.UserID != testUserA || last.VisitorToken != "" {
		t.Fatalf("unexpected single-select vote call: %+v", last)
	}

	// Specifying both option_id and option_ids is rejected with 400.
	rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{
		"option_id":  testOpt1,
		"option_ids": []string{testOpt2},
	})
	if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("both option_id and option_ids: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Empty option_ids is rejected with 400.
	rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{"option_ids": []string{}})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("empty option_ids: status=%d, want 400", rr.Code)
	}

	// Anonymous without visitor_id is rejected with 400.
	currentUser = ""
	rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{"option_ids": []string{testOpt1}})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("missing visitor_id: status=%d, want 400", rr.Code)
	}

	// Unknown JSON field rejected with 400.
	currentUser = testUserA
	rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{"option_ids": []string{testOpt1}, "ip": "203.0.113.1"})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("unknown field: status=%d, want 400", rr.Code)
	}

	// Domain error -> HTTP status + error code mapping.
	errCases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"already voted", ErrAlreadyVoted, http.StatusConflict, CodeAlreadyVoted},
		{"poll closed", ErrPollClosed, http.StatusConflict, CodePollClosed},
		{"too many choices", ErrTooManyChoices, http.StatusBadRequest, CodeTooManyChoices},
		{"invalid option", ErrInvalidOption, http.StatusBadRequest, CodeInvalidOption},
		{"invalid input", ErrInvalid, http.StatusBadRequest, CodeInvalidRequest},
		{"not found", ErrNotFound, http.StatusNotFound, CodeNotFound},
	}
	for _, tc := range errCases {
		st.voteErr = tc.err
		rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{"option_ids": []string{testOpt1}})
		if rr.Code != tc.wantStatus {
			t.Errorf("%s: status=%d, want %d (body=%s)", tc.name, rr.Code, tc.wantStatus, rr.Body.String())
		}
		if code := decodeErrCode(t, rr); code != tc.wantCode {
			t.Errorf("%s: code=%q, want %q", tc.name, code, tc.wantCode)
		}
		if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
			t.Errorf("%s: Cache-Control=%q, want no-store", tc.name, cc)
		}
	}
}

func TestHandlerIdentifyUnauthenticated(t *testing.T) {
	h := Handler(&stubStore{}, func(_ *http.Request) (Viewer, error) {
		return Viewer{}, ErrUnauthenticated
	})
	rr := getReq(h, "/questions")
	if rr.Code != http.StatusUnauthorized || decodeErrCode(t, rr) != CodeUnauthenticated {
		t.Fatalf("unauthenticated: status=%d body=%s", rr.Code, rr.Body.String())
	}
}
