package polls

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"
)

type stubStore struct {
	listOpts []ListQuestionsOptions
	getCalls []struct {
		scope, id string
		viewer    ViewerRef
	}
	voteCalls []VoteInput

	listResult QuestionPage
	listErr    error
	getResult  Question
	getErr     error
	voteResult Question
	voteErr    error
}

func (s *stubStore) ListQuestions(_ context.Context, opts ListQuestionsOptions) (QuestionPage, error) {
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
		listResult: QuestionPage{Items: []Question{{ID: testQID, Scope: "site-main", Question: "Fav?", MaxChoices: 2, IsActive: true, Options: []Option{}, ViewerChoices: []string{}}}},
		getResult:  Question{ID: testQID, Scope: "site-main", Question: "Fav?", MaxChoices: 2, IsActive: true, Options: []Option{}, ViewerChoices: []string{testOpt1}},
	}
	var currentUser string
	h := Handler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main", UserID: currentUser}, nil
	})

	// Anonymous list with language, subject, and anonymous_id.
	rr := getReq(h, "/questions?language=en&subject_system=contentkit&subject_type=post&subject_id=post_9&anonymous_id=vis-1")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var listResp QuestionPage
	if err := json.Unmarshal(rr.Body.Bytes(), &listResp); err != nil || len(listResp.Items) != 1 || listResp.HasMore || listResp.NextCursor != "" {
		t.Fatalf("GET /questions envelope: %+v err=%v body=%s", listResp, err, rr.Body.String())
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
	if gotOpts.Viewer.UserID != "" || gotOpts.Viewer.AnonymousID != "vis-1" {
		t.Fatalf("unexpected anonymous viewer ref: %+v", gotOpts.Viewer)
	}

	// Partial subject query returns 400.
	rr = getReq(h, "/questions?subject_system=contentkit&subject_type=post")
	if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("partial subject: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// include_closed and month query parameters are forwarded to the store.
	rr = getReq(h, "/questions?language=en&include_closed=true&month=2026-09")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions with include_closed & month: status=%d body=%s", rr.Code, rr.Body.String())
	}
	gotArchiveOpts := st.listOpts[len(st.listOpts)-1]
	if !gotArchiveOpts.IncludeClosed || gotArchiveOpts.IncludeInactive || gotArchiveOpts.Month != "2026-09" {
		t.Fatalf("unexpected archive list opts: %+v", gotArchiveOpts)
	}

	// Invalid include_closed or month returns 400.
	rr = getReq(h, "/questions?include_closed=maybe")
	if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("invalid include_closed: status=%d body=%s", rr.Code, rr.Body.String())
	}
	rr = getReq(h, "/questions?month=2026-13")
	if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("invalid month: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Authenticated GET /questions/{id} prefers UserID over anonymous_id query param.
	currentUser = testUserA
	rr = getReq(h, "/questions/"+testQID+"?anonymous_id=ignored-vis")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions/{id}: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.getCalls) != 1 || st.getCalls[0].viewer.UserID != testUserA || st.getCalls[0].viewer.AnonymousID != "" {
		t.Fatalf("authenticated viewer ref leaked anonymous_id: %+v", st.getCalls)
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
		"option_ids":   []string{testOpt1, testOpt2},
		"anonymous_id": "vis-42",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("POST multi-select vote: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control = %q, want no-store", cc)
	}
	if len(st.voteCalls) != 1 || !slices.Equal(st.voteCalls[0].OptionIDs, []string{testOpt1, testOpt2}) || st.voteCalls[0].AnonymousID != "vis-42" {
		t.Fatalf("unexpected multi-select vote call: %+v", st.voteCalls)
	}

	// Single-select backwards-compatible option_id as signed-in user (ignores anonymous_id).
	currentUser = testUserA
	rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{
		"option_id":    testOpt3,
		"anonymous_id": "vis-ignored",
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("POST single option_id vote: status=%d body=%s", rr.Code, rr.Body.String())
	}
	last := st.voteCalls[len(st.voteCalls)-1]
	if !slices.Equal(last.OptionIDs, []string{testOpt3}) || last.UserID != testUserA || last.AnonymousID != "" {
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

func TestHandlerDraftFutureAndClosedVisibility(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	past := now.Add(-time.Hour)
	future := now.Add(time.Hour)

	cases := []struct {
		name       string
		q          Question
		wantStatus int
		wantCode   string
	}{
		{
			name:       "active live poll visible",
			q:          Question{ID: testQID, Scope: "site-main", IsActive: true, LiveAt: past, Options: []Option{}, ViewerChoices: []string{}},
			wantStatus: http.StatusOK,
		},
		{
			name:       "closed poll visible for final results",
			q:          Question{ID: testQID, Scope: "site-main", IsActive: false, LiveAt: past, ClosesAt: &past, Options: []Option{}, ViewerChoices: []string{}},
			wantStatus: http.StatusOK,
		},
		{
			name:       "unpublished draft hidden as 404",
			q:          Question{ID: testQID, Scope: "site-main", IsActive: false, LiveAt: past, ClosesAt: nil, Options: []Option{}, ViewerChoices: []string{}},
			wantStatus: http.StatusNotFound,
			wantCode:   CodeNotFound,
		},
		{
			name:       "future-scheduled poll hidden as 404",
			q:          Question{ID: testQID, Scope: "site-main", IsActive: true, LiveAt: future, Options: []Option{}, ViewerChoices: []string{}},
			wantStatus: http.StatusNotFound,
			wantCode:   CodeNotFound,
		},
		{
			name:       "future-scheduled closed poll hidden as 404",
			q:          Question{ID: testQID, Scope: "site-main", IsActive: false, LiveAt: future, ClosesAt: &future, Options: []Option{}, ViewerChoices: []string{}},
			wantStatus: http.StatusNotFound,
			wantCode:   CodeNotFound,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := &stubStore{getResult: tc.q}
			h := Handler(st, func(_ *http.Request) (Viewer, error) {
				return Viewer{Scope: "site-main"}, nil
			}, WithNow(func() time.Time { return now }))
			rr := getReq(h, "/questions/"+testQID)
			if rr.Code != tc.wantStatus {
				t.Fatalf("status=%d, want %d (body=%s)", rr.Code, tc.wantStatus, rr.Body.String())
			}
			if tc.wantCode != "" && decodeErrCode(t, rr) != tc.wantCode {
				t.Fatalf("code=%q, want %q", decodeErrCode(t, rr), tc.wantCode)
			}
		})
	}
}

func TestHandlerAnonymousIDHeaderPrecedence(t *testing.T) {
	st := &stubStore{
		listResult: QuestionPage{Items: []Question{}},
		getResult:  Question{ID: testQID, Scope: "site-main", IsActive: true, Options: []Option{}, ViewerChoices: []string{}},
		voteResult: Question{ID: testQID, Scope: "site-main", IsActive: true, Options: []Option{}, ViewerChoices: []string{testOpt1}},
	}
	var currentUser string
	h := Handler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main", UserID: currentUser}, nil
	})

	// Header X-Anonymous-Id takes precedence over ?anonymous_id= query param.
	req := httptest.NewRequest(http.MethodGet, "/questions?anonymous_id=from-query", nil)
	req.Header.Set(HeaderAnonymousID, "from-header")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions: status=%d", rr.Code)
	}
	if st.listOpts[0].Viewer.AnonymousID != "from-header" {
		t.Fatalf("list AnonymousID = %q, want from-header", st.listOpts[0].Viewer.AnonymousID)
	}

	// GET /questions/{id} reads X-Anonymous-Id header cleanly without query param.
	req = httptest.NewRequest(http.MethodGet, "/questions/"+testQID, nil)
	req.Header.Set(HeaderAnonymousID, "from-header-get")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || st.getCalls[0].viewer.AnonymousID != "from-header-get" {
		t.Fatalf("GET /questions/{id}: status=%d viewer=%+v", rr.Code, st.getCalls)
	}

	// POST /questions/{id}/vote falls back to X-Anonymous-Id when body omits anonymous_id.
	req = httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/vote", bytes.NewBufferString(`{"option_ids":["`+testOpt1+`"]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderAnonymousID, "from-header-vote")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || st.voteCalls[0].AnonymousID != "from-header-vote" {
		t.Fatalf("POST vote header fallback: status=%d calls=%+v body=%s", rr.Code, st.voteCalls, rr.Body.String())
	}

	// Signed-in user ignores X-Anonymous-Id header.
	currentUser = testUserA
	req = httptest.NewRequest(http.MethodGet, "/questions/"+testQID, nil)
	req.Header.Set(HeaderAnonymousID, "ignored-when-signed-in")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || st.getCalls[1].viewer.UserID != testUserA || st.getCalls[1].viewer.AnonymousID != "" {
		t.Fatalf("signed-in GET leaked header anonymous_id: %+v", st.getCalls[1].viewer)
	}
}

func TestHandlerAppIDIsolationFromIdentify(t *testing.T) {
	st := &stubStore{
		listResult: QuestionPage{Items: []Question{}},
		getResult:  Question{ID: testQID, Scope: "tenant-1", AppID: "https://site-a.example", IsActive: true, Options: []Option{}, ViewerChoices: []string{}},
		voteResult: Question{ID: testQID, Scope: "tenant-1", AppID: "https://site-a.example", IsActive: true, Options: []Option{}, ViewerChoices: []string{testOpt1}},
	}
	h := Handler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "tenant-1", AppID: "https://site-a.example", UserID: testUserA}, nil
	})

	rr := getReq(h, "/questions?app_id=spoofed-site")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.listOpts) != 1 || st.listOpts[0].AppID != "https://site-a.example" || st.listOpts[0].Viewer.AppID != "https://site-a.example" {
		t.Fatalf("list AppID not enforced from Identify: %+v", st.listOpts)
	}

	rr = getReq(h, "/questions/"+testQID)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions/{id}: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.getCalls) != 1 || st.getCalls[0].viewer.AppID != "https://site-a.example" {
		t.Fatalf("get AppID not enforced from Identify: %+v", st.getCalls)
	}

	rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{"option_ids": []string{testOpt1}})
	if rr.Code != http.StatusOK {
		t.Fatalf("POST vote: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if len(st.voteCalls) != 1 || st.voteCalls[0].AppID != "https://site-a.example" {
		t.Fatalf("vote AppID not enforced from Identify: %+v", st.voteCalls)
	}

	// Client-supplied app_id in vote JSON is rejected by strict JSON decoding.
	rr = postJSON(h, "/questions/"+testQID+"/vote", map[string]any{"option_ids": []string{testOpt1}, "app_id": "https://site-b.example"})
	if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("client app_id in vote body: status=%d body=%s", rr.Code, rr.Body.String())
	}
}

func TestHandlerHardenedAnonymousCookiesAndIPGuard(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	st := &stubStore{
		listResult: QuestionPage{Items: []Question{}},
		getResult:  Question{ID: testQID, Scope: "tenant-1", AppID: "site-a", IsActive: true, Options: []Option{}, ViewerChoices: []string{}},
		voteResult: Question{ID: testQID, Scope: "tenant-1", AppID: "site-a", IsActive: true, Options: []Option{}, ViewerChoices: []string{testOpt1}},
	}
	h := Handler(
		st,
		func(_ *http.Request) (Viewer, error) {
			return Viewer{Scope: "tenant-1", AppID: "site-a"}, nil
		},
		WithAnonymousCookieSecret(secret),
		WithVoteClientIP(func(r *http.Request) string {
			return r.Header.Get("X-Test-Client-IP")
		}),
	)

	// 1. First GET /questions over HTTPS sets an HttpOnly, SameSite=Lax, Secure signed cookie
	// and ignores any client-supplied X-Anonymous-Id header.
	req := httptest.NewRequest(http.MethodGet, "/questions", nil)
	req.Header.Set("X-Forwarded-Proto", "https")
	req.Header.Set(HeaderAnonymousID, "client-chosen-id-1")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET /questions: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if st.listOpts[0].Viewer.AnonymousID != "" {
		t.Fatalf("client-supplied X-Anonymous-Id leaked into hardened GET: %+v", st.listOpts[0].Viewer)
	}
	cookies := rr.Result().Cookies()
	if len(cookies) != 1 {
		t.Fatalf("expected 1 Set-Cookie header, got %d", len(cookies))
	}
	vidCookie := cookies[0]
	if vidCookie.Name != DefaultAnonymousCookieName || !vidCookie.HttpOnly || !vidCookie.Secure || vidCookie.SameSite != http.SameSiteLaxMode || vidCookie.Path != "/" || vidCookie.MaxAge != 365*24*3600 {
		t.Fatalf("unexpected cookie attributes: %+v", vidCookie)
	}

	// 2. Subsequent POST /vote with the valid cookie uses the cookie's verified ID
	// and ignores rotating client-supplied anonymous_id / X-Anonymous-Id values.
	for i, spoofed := range []string{"rotated-uuid-1", "rotated-uuid-2"} {
		body := bytes.NewBufferString(`{"option_ids":["` + testOpt1 + `"],"anonymous_id":"` + spoofed + `"}`)
		vreq := httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/vote", body)
		vreq.Header.Set("Content-Type", "application/json")
		vreq.Header.Set(HeaderAnonymousID, "header-"+spoofed)
		vreq.Header.Set("X-Test-Client-IP", "203.0.113.10")
		vreq.AddCookie(vidCookie)
		vrr := httptest.NewRecorder()
		h.ServeHTTP(vrr, vreq)
		if vrr.Code != http.StatusOK {
			t.Fatalf("vote %d: status=%d body=%s", i, vrr.Code, vrr.Body.String())
		}
		if got := st.voteCalls[i].AnonymousID; got == "" || got == spoofed || got == "header-"+spoofed {
			t.Fatalf("vote %d trusted client anonymous_id: got %q", i, got)
		}
	}
	if st.voteCalls[0].AnonymousID != st.voteCalls[1].AnonymousID {
		t.Fatalf("same cookie produced different anonymous IDs: %q vs %q", st.voteCalls[0].AnonymousID, st.voteCalls[1].AnonymousID)
	}
	cookieResolvedID := st.voteCalls[0].AnonymousID

	// 3. Reloading GET /questions/{id} with the cookie passes the same verified ID for viewer_choices.
	greq := httptest.NewRequest(http.MethodGet, "/questions/"+testQID, nil)
	greq.AddCookie(vidCookie)
	grr := httptest.NewRecorder()
	h.ServeHTTP(grr, greq)
	if grr.Code != http.StatusOK || st.getCalls[0].viewer.AnonymousID != cookieResolvedID {
		t.Fatalf("GET with valid cookie: status=%d viewer=%+v want=%q", grr.Code, st.getCalls[0].viewer, cookieResolvedID)
	}

	// 4. Tampered cookie is rejected; cookieless/tampered POST /vote falls back to deterministic IP identity
	// so stateless scripts dropping cookies cannot stuff votes from the same IP.
	tampered := &http.Cookie{Name: DefaultAnonymousCookieName, Value: vidCookie.Value + "x"}
	for i, spoofed := range []string{"curl-1", "curl-2"} {
		vreq := httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/vote", bytes.NewBufferString(`{"option_ids":["`+testOpt1+`"],"anonymous_id":"`+spoofed+`"}`))
		vreq.Header.Set("Content-Type", "application/json")
		vreq.Header.Set("X-Test-Client-IP", "198.51.100.7")
		if i == 0 {
			vreq.AddCookie(tampered)
		}
		vrr := httptest.NewRecorder()
		h.ServeHTTP(vrr, vreq)
		if vrr.Code != http.StatusOK {
			t.Fatalf("cookieless vote %d: status=%d body=%s", i, vrr.Code, vrr.Body.String())
		}
		// Must also issue a valid signed cookie for SSR browsers.
		if len(vrr.Result().Cookies()) != 1 {
			t.Fatalf("cookieless vote %d did not set signed cookie", i)
		}
	}
	ipID1 := st.voteCalls[2].AnonymousID
	ipID2 := st.voteCalls[3].AnonymousID
	if ipID1 == "" || ipID1 != ipID2 || ipID1 == cookieResolvedID {
		t.Fatalf("cookieless IP fallback not deterministic/distinct: ip1=%q ip2=%q cookie=%q", ipID1, ipID2, cookieResolvedID)
	}

	// 5. Different IP gets a distinct fallback identity.
	vreqDiff := httptest.NewRequest(http.MethodPost, "/questions/"+testQID+"/vote", bytes.NewBufferString(`{"option_ids":["`+testOpt1+`"]}`))
	vreqDiff.Header.Set("Content-Type", "application/json")
	vreqDiff.Header.Set("X-Test-Client-IP", "198.51.100.8")
	vrrDiff := httptest.NewRecorder()
	h.ServeHTTP(vrrDiff, vreqDiff)
	if vrrDiff.Code != http.StatusOK {
		t.Fatalf("different IP vote: status=%d body=%s", vrrDiff.Code, vrrDiff.Body.String())
	}
	if st.voteCalls[4].AnonymousID == ipID1 {
		t.Fatalf("different IPs collided on same anonymous ID: %q", ipID1)
	}

	// 6. Cookie signed for site-a is NOT valid on site-b.
	stB := &stubStore{
		getResult: Question{ID: testQID, Scope: "tenant-1", AppID: "site-b", IsActive: true, Options: []Option{}, ViewerChoices: []string{}},
	}
	hB := Handler(stB, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "tenant-1", AppID: "site-b"}, nil
	}, WithAnonymousCookieSecret(secret))
	crossReq := httptest.NewRequest(http.MethodGet, "/questions/"+testQID, nil)
	crossReq.AddCookie(vidCookie)
	crossRR := httptest.NewRecorder()
	hB.ServeHTTP(crossRR, crossReq)
	if crossRR.Code != http.StatusOK || stB.getCalls[0].viewer.AnonymousID != "" {
		t.Fatalf("cross-app cookie was accepted: viewer=%+v", stB.getCalls[0].viewer)
	}
}

func TestHandlerIdentifyAnonymousIDAndStrictTrustOption(t *testing.T) {
	st := &stubStore{
		getResult:  Question{ID: testQID, Scope: "site-main", IsActive: true, Options: []Option{}, ViewerChoices: []string{}},
		voteResult: Question{ID: testQID, Scope: "site-main", IsActive: true, Options: []Option{}, ViewerChoices: []string{testOpt1}},
	}

	// Identify-supplied AnonymousID always overrides client-supplied anonymous_id.
	hServerAnon := Handler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main", AnonymousID: "server-derived-token"}, nil
	})
	req := httptest.NewRequest(http.MethodGet, "/questions/"+testQID+"?anonymous_id=spoofed", nil)
	req.Header.Set(HeaderAnonymousID, "spoofed-header")
	rr := httptest.NewRecorder()
	hServerAnon.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || st.getCalls[0].viewer.AnonymousID != "server-derived-token" {
		t.Fatalf("GET with server AnonymousID: status=%d viewer=%+v", rr.Code, st.getCalls[0].viewer)
	}

	rr = postJSON(hServerAnon, "/questions/"+testQID+"/vote", map[string]any{
		"option_ids":   []string{testOpt1},
		"anonymous_id": "spoofed-body",
	})
	if rr.Code != http.StatusOK || st.voteCalls[0].AnonymousID != "server-derived-token" {
		t.Fatalf("POST vote with server AnonymousID: status=%d calls=%+v", rr.Code, st.voteCalls)
	}

	// WithTrustClientAnonymousID(false) without cookie secret or IP fallback refuses client anonymous_id.
	hStrict := Handler(st, func(_ *http.Request) (Viewer, error) {
		return Viewer{Scope: "site-main"}, nil
	}, WithTrustClientAnonymousID(false))
	rr = postJSON(hStrict, "/questions/"+testQID+"/vote", map[string]any{
		"option_ids":   []string{testOpt1},
		"anonymous_id": "client-uuid",
	})
	if rr.Code != http.StatusBadRequest || decodeErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("strict handler accepted client anonymous_id: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Short cookie secret panics immediately as a programmer error.
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic on short cookie secret")
		}
	}()
	_ = WithAnonymousCookieSecret([]byte("too-short"))
}
