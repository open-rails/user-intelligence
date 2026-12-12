package journey

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type stubAdminStore struct {
	funnels     map[string]FunnelDefinition
	lastEval    EvaluateFunnelParams
	lastFunnel  FunnelParams
	lastDropoff DropoffParams
	lastNonBuy  NonBuyerParams

	funnelErr    error
	dropoffErr   error
	nonBuyErr    error
	listErr      error
	saveErr      error
	deleteErr    error
	evaluateErr  error
	emptySummary bool
}

func (s *stubAdminStore) ListFunnels(_ context.Context, _ string) ([]FunnelDefinition, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	out := make([]FunnelDefinition, 0, len(s.funnels))
	for _, f := range s.funnels {
		out = append(out, f)
	}
	return out, nil
}

func (s *stubAdminStore) GetFunnel(_ context.Context, _, slug string) (FunnelDefinition, error) {
	def, ok := s.funnels[slug]
	if !ok {
		return FunnelDefinition{}, ErrNotFound
	}
	return def, nil
}

func (s *stubAdminStore) SaveFunnel(_ context.Context, def FunnelDefinition) (FunnelDefinition, error) {
	if s.saveErr != nil {
		return FunnelDefinition{}, s.saveErr
	}
	norm, err := ValidateFunnelDefinition(def)
	if err != nil {
		return FunnelDefinition{}, err
	}
	if s.funnels == nil {
		s.funnels = map[string]FunnelDefinition{}
	}
	norm.ID = "funnel-" + norm.Slug
	s.funnels[norm.Slug] = norm
	return norm, nil
}

func (s *stubAdminStore) DeleteFunnel(_ context.Context, _, slug string) error {
	if s.deleteErr != nil {
		return s.deleteErr
	}
	if _, ok := s.funnels[slug]; !ok {
		return ErrNotFound
	}
	delete(s.funnels, slug)
	return nil
}

func (s *stubAdminStore) EvaluateFunnel(_ context.Context, p EvaluateFunnelParams) (EvaluatedFunnel, error) {
	if s.evaluateErr != nil {
		return EvaluatedFunnel{}, s.evaluateErr
	}
	norm, err := ValidateEvaluateFunnelParams(p)
	if err != nil {
		return EvaluatedFunnel{}, err
	}
	s.lastEval = norm
	if norm.Slug != "" {
		def, ok := s.funnels[norm.Slug]
		if !ok {
			return EvaluatedFunnel{}, ErrNotFound
		}
		win := def.WindowSeconds
		if norm.WindowSeconds > 0 {
			win = norm.WindowSeconds
		}
		return EvaluatedFunnel{
			Slug:          def.Slug,
			Name:          def.Name,
			WindowSeconds: win,
			From:          norm.From,
			To:            norm.To,
			Grain:         norm.Grain,
			Steps:         ComputeEvaluatedSteps(def.Steps, []int64{100, 40}),
		}, nil
	}
	return EvaluatedFunnel{
		WindowSeconds: norm.WindowSeconds,
		From:          norm.From,
		To:            norm.To,
		Grain:         norm.Grain,
		Steps:         ComputeEvaluatedSteps(norm.Steps, []int64{50, 25}),
	}, nil
}

func (s *stubAdminStore) Funnel(_ context.Context, p FunnelParams) (FunnelResult, error) {
	s.lastFunnel = p
	if s.funnelErr != nil {
		return FunnelResult{}, s.funnelErr
	}
	if s.emptySummary {
		return FunnelResult{}, nil
	}
	return FunnelResult{
		Steps: ComputeFunnelSteps(map[EventKind]int64{
			KindPageViewed:      100,
			KindCTAClicked:      40,
			KindAuthCompleted:   25,
			KindCheckoutCreated: 15,
			KindCheckoutPaid:    10,
		}),
	}, nil
}

func (s *stubAdminStore) DropoffReasons(_ context.Context, p DropoffParams) ([]DropoffSummary, error) {
	s.lastDropoff = p
	if s.dropoffErr != nil {
		return nil, s.dropoffErr
	}
	if s.emptySummary {
		return nil, nil
	}
	return []DropoffSummary{
		{Reason: DropoffPreCheckoutBounce, Actors: 60, Share: 0.6},
	}, nil
}

func (s *stubAdminStore) HighIntentNonBuyers(_ context.Context, p NonBuyerParams) ([]NonBuyer, error) {
	s.lastNonBuy = p
	if s.nonBuyErr != nil {
		return nil, s.nonBuyErr
	}
	if s.emptySummary {
		return nil, nil
	}
	return []NonBuyer{
		{
			UserID:        "00000000-0000-4000-8000-000000000001",
			HighestStep:   KindCheckoutCreated,
			DropoffReason: DropoffCheckoutNotOpened,
			IntentCount:   3,
		},
	}, nil
}

func adminReq(h http.Handler, method, path string, body string) *httptest.ResponseRecorder {
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, r)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func decodeAdminErrCode(t *testing.T, rr *httptest.ResponseRecorder) string {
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

func TestAdminHandlerCRUDAndSummary(t *testing.T) {
	fixedNow := time.Date(2026, 12, 11, 18, 0, 0, 0, time.UTC)
	st := &stubAdminStore{}
	h := AdminHandler(st, func(_ *http.Request) (Operator, error) {
		return Operator{Scope: "tenant-1"}, nil
	}, WithAdminNow(func() time.Time { return fixedNow }))

	// PUT /funnels/{slug} creates/upserts funnel.
	body := `{"name":"Subscribe Flow","description":"Pricing to paid","window_seconds":86400,"steps":[{"name":"View Subscribe","event":"page_viewed","path":"/subscribe*"},{"name":"Click Upgrade","event":"cta_clicked","cta":"subscribe_upgrade"}]}`
	rr := adminReq(h, http.MethodPut, "/funnels/subscribe-flow", body)
	if rr.Code != http.StatusOK {
		t.Fatalf("PUT funnel: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if cc := rr.Header().Get("Cache-Control"); cc != "no-store" {
		t.Fatalf("Cache-Control=%q, want no-store", cc)
	}
	var saved FunnelDefinition
	if err := json.Unmarshal(rr.Body.Bytes(), &saved); err != nil {
		t.Fatal(err)
	}
	if saved.Slug != "subscribe-flow" || saved.Scope != "tenant-1" || len(saved.Steps) != 2 {
		t.Fatalf("unexpected saved funnel: %+v", saved)
	}

	// POST /funnels creates funnel with slug in body.
	postBody := `{"slug":"upgrade-post","name":"Upgrade Post","window_seconds":3600,"steps":[{"name":"A","event":"page_viewed"},{"name":"B","event":"checkout_paid"}]}`
	rr = adminReq(h, http.MethodPost, "/funnels", postBody)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST funnel: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// GET /funnels lists saved funnels.
	rr = adminReq(h, http.MethodGet, "/funnels", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET funnels: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var listResp ListFunnelsResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &listResp); err != nil {
		t.Fatal(err)
	}
	if len(listResp.Funnels) != 2 {
		t.Fatalf("expected 2 funnels, got %+v", listResp.Funnels)
	}

	// GET /funnels/{slug} loads single funnel.
	rr = adminReq(h, http.MethodGet, "/funnels/subscribe-flow", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET funnel by slug: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var loaded FunnelDefinition
	if err := json.Unmarshal(rr.Body.Bytes(), &loaded); err != nil {
		t.Fatal(err)
	}
	if loaded.Slug != "subscribe-flow" || loaded.Name != "Subscribe Flow" {
		t.Fatalf("unexpected loaded funnel: %+v", loaded)
	}

	// GET /funnels/{slug}/evaluate evaluates saved funnel with query params.
	rr = adminReq(h, http.MethodGet, "/funnels/subscribe-flow/evaluate?range=24h&grain=hour&country=us&source=google&campaign=winter&product_key=pro&signed_in=true&window_seconds=7200", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET evaluate: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if st.lastEval.Slug != "subscribe-flow" || st.lastEval.Grain != "hour" || st.lastEval.Country != "US" || st.lastEval.Source != "google" || st.lastEval.Campaign != "winter" || st.lastEval.ProductKey != "pro" || st.lastEval.SignedIn == nil || !*st.lastEval.SignedIn || st.lastEval.WindowSeconds != 7200 {
		t.Fatalf("unexpected eval params: %+v", st.lastEval)
	}
	if wantFrom := fixedNow.Add(-24 * time.Hour); !st.lastEval.From.Equal(wantFrom) || !st.lastEval.To.Equal(fixedNow) {
		t.Fatalf("eval window = [%v, %v], want [%v, %v]", st.lastEval.From, st.lastEval.To, wantFrom, fixedNow)
	}

	// POST /funnels/evaluate evaluates inline ad-hoc steps.
	evalBody := `{"range":"7d","steps":[{"name":"A","event":"page_viewed"},{"name":"B","event":"cta_clicked"}]}`
	rr = adminReq(h, http.MethodPost, "/funnels/evaluate", evalBody)
	if rr.Code != http.StatusOK {
		t.Fatalf("POST evaluate: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var evalResp EvaluatedFunnel
	if err := json.Unmarshal(rr.Body.Bytes(), &evalResp); err != nil {
		t.Fatal(err)
	}
	if len(evalResp.Steps) != 2 || evalResp.Steps[0].Actors != 50 || evalResp.Steps[1].Actors != 25 {
		t.Fatalf("unexpected inline eval: %+v", evalResp)
	}

	// GET /summary returns canonical funnel, drop-off reasons, and non-buyers.
	rr = adminReq(h, http.MethodGet, "/summary?range=30d&country=CA&source=direct&product_key=pro&signed_in=false&min_intent_events=2&limit=25", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("GET summary: status=%d body=%s", rr.Code, rr.Body.String())
	}
	var summary SummaryResponse
	if err := json.Unmarshal(rr.Body.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	if summary.Range != "30d" || len(summary.Funnel.Steps) != 5 || len(summary.DropoffReasons) != 1 || len(summary.HighIntentNonBuyers) != 1 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
	if st.lastFunnel.Country != "CA" || st.lastFunnel.SignedIn == nil || *st.lastFunnel.SignedIn {
		t.Fatalf("unexpected lastFunnel: %+v", st.lastFunnel)
	}
	if st.lastNonBuy.MinIntentEvents != 2 || st.lastNonBuy.Limit != 25 {
		t.Fatalf("unexpected lastNonBuy: %+v", st.lastNonBuy)
	}

	// Empty summary normalizes slices to JSON [].
	st.emptySummary = true
	rr = adminReq(h, http.MethodGet, "/summary", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("empty summary: status=%d body=%s", rr.Code, rr.Body.String())
	}
	if strings.Contains(rr.Body.String(), ":null") {
		t.Fatalf("empty summary emitted null slices: %s", rr.Body.String())
	}
	st.emptySummary = false

	// DELETE /funnels/{slug} returns 204, second DELETE returns 404.
	rr = adminReq(h, http.MethodDelete, "/funnels/subscribe-flow", "")
	if rr.Code != http.StatusNoContent {
		t.Fatalf("DELETE funnel: status=%d, want 204", rr.Code)
	}
	rr = adminReq(h, http.MethodDelete, "/funnels/subscribe-flow", "")
	if rr.Code != http.StatusNotFound || decodeAdminErrCode(t, rr) != CodeNotFound {
		t.Fatalf("second DELETE funnel: status=%d body=%s", rr.Code, rr.Body.String())
	}
}

func TestAdminHandlerAuthReadOnlyAndValidation(t *testing.T) {
	fixedNow := time.Date(2026, 12, 11, 18, 0, 0, 0, time.UTC)
	st := &stubAdminStore{}
	var currentOp Operator
	var authErr error

	h := AdminHandler(st, func(_ *http.Request) (Operator, error) {
		if authErr != nil {
			return Operator{}, authErr
		}
		return currentOp, nil
	}, WithAdminNow(func() time.Time { return fixedNow }))

	// 401 Unauthenticated.
	authErr = ErrUnauthenticated
	rr := adminReq(h, http.MethodGet, "/summary", "")
	if rr.Code != http.StatusUnauthorized || decodeAdminErrCode(t, rr) != CodeUnauthenticated {
		t.Fatalf("unauthenticated: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// 403 Forbidden.
	authErr = ErrForbidden
	rr = adminReq(h, http.MethodGet, "/summary", "")
	if rr.Code != http.StatusForbidden || decodeAdminErrCode(t, rr) != CodeForbidden {
		t.Fatalf("forbidden: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// 500 on unexpected identify error or missing scope.
	authErr = errors.New("boom")
	rr = adminReq(h, http.MethodGet, "/summary", "")
	if rr.Code != http.StatusInternalServerError || decodeAdminErrCode(t, rr) != CodeInternal {
		t.Fatalf("identify internal error: status=%d body=%s", rr.Code, rr.Body.String())
	}
	authErr = nil
	currentOp = Operator{Scope: ""}
	rr = adminReq(h, http.MethodGet, "/summary", "")
	if rr.Code != http.StatusInternalServerError || decodeAdminErrCode(t, rr) != CodeInternal {
		t.Fatalf("empty scope: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// ReadOnly operator can read and evaluate, but cannot mutate funnels.
	currentOp = Operator{Scope: "tenant-1", ReadOnly: true}
	rr = adminReq(h, http.MethodGet, "/summary", "")
	if rr.Code != http.StatusOK {
		t.Fatalf("readonly GET /summary: status=%d body=%s", rr.Code, rr.Body.String())
	}
	rr = adminReq(h, http.MethodPost, "/funnels/evaluate", `{"range":"7d","steps":[{"name":"A","event":"page_viewed"},{"name":"B","event":"cta_clicked"}]}`)
	if rr.Code != http.StatusOK {
		t.Fatalf("readonly POST /funnels/evaluate: status=%d body=%s", rr.Code, rr.Body.String())
	}
	for _, tc := range []struct {
		method, path, body string
	}{
		{http.MethodPost, "/funnels", `{"slug":"s","name":"N","steps":[{"name":"A","event":"page_viewed"},{"name":"B","event":"cta_clicked"}]}`},
		{http.MethodPut, "/funnels/s", `{"name":"N","steps":[{"name":"A","event":"page_viewed"},{"name":"B","event":"cta_clicked"}]}`},
		{http.MethodDelete, "/funnels/s", ""},
	} {
		rr = adminReq(h, tc.method, tc.path, tc.body)
		if rr.Code != http.StatusForbidden || decodeAdminErrCode(t, rr) != CodeForbidden {
			t.Errorf("readonly %s %s: status=%d body=%s", tc.method, tc.path, rr.Code, rr.Body.String())
		}
	}

	// Full operator validation errors.
	currentOp = Operator{Scope: "tenant-1"}
	badGets := []string{
		"/summary?range=365d",
		"/summary?range=7d&from=2026-12-01T00:00:00Z",
		"/summary?from=not-a-date",
		"/summary?to=not-a-date",
		"/summary?from=2026-12-10T00:00:00Z&to=2026-12-09T00:00:00Z",
		"/summary?from=2024-01-01T00:00:00Z&to=2026-12-01T00:00:00Z",
		"/summary?signed_in=maybe",
		"/summary?min_intent_events=-1",
		"/summary?min_intent_events=abc",
		"/summary?limit=501",
		"/funnels/missing/evaluate?window_seconds=abc",
	}
	for _, path := range badGets {
		rr = adminReq(h, http.MethodGet, path, "")
		if rr.Code != http.StatusBadRequest || decodeAdminErrCode(t, rr) != CodeInvalidRequest {
			t.Errorf("GET %s: status=%d body=%s", path, rr.Code, rr.Body.String())
		}
	}

	// Non-JSON Content-Type -> 415.
	req := httptest.NewRequest(http.MethodPut, "/funnels/test", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "text/plain")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnsupportedMediaType || decodeAdminErrCode(t, rr) != CodeUnsupported {
		t.Fatalf("non-JSON: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Unknown JSON field -> 400.
	rr = adminReq(h, http.MethodPut, "/funnels/test", `{"name":"N","unknown":1,"steps":[{"name":"A","event":"page_viewed"},{"name":"B","event":"cta_clicked"}]}`)
	if rr.Code != http.StatusBadRequest || decodeAdminErrCode(t, rr) != CodeInvalidRequest {
		t.Fatalf("unknown field: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Oversized JSON body -> 413.
	big := bytes.Repeat([]byte("a"), MaxAdminBodyBytes+10)
	req = httptest.NewRequest(http.MethodPut, "/funnels/test", bytes.NewReader(big))
	req.Header.Set("Content-Type", "application/json")
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusRequestEntityTooLarge || decodeAdminErrCode(t, rr) != CodeTooLarge {
		t.Fatalf("oversized body: status=%d body=%s", rr.Code, rr.Body.String())
	}

	// Unknown route -> 404.
	rr = adminReq(h, http.MethodGet, "/unknown", "")
	if rr.Code != http.StatusNotFound || decodeAdminErrCode(t, rr) != CodeNotFound {
		t.Fatalf("unknown route: status=%d body=%s", rr.Code, rr.Body.String())
	}
}
