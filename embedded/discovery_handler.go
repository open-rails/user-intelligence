package embedded

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
)

const discoveryMaxBodyBytes int64 = 1 << 20

// DiscoveryHandler returns a reusable http.Handler serving direct browser
// discovery requests authenticated by signed query tokens (asymmetric JWS
// "discovery+jwt" verified via JWKS / PublicKeyProvider, or legacy HMAC-SHA256
// "uiqt_..."). It mounts:
//
//   - POST /search    and POST /v1/search
//   - POST /recommend and POST /v1/recommend
//   - POST /rankings  and POST /v1/rankings
//   - POST /similar   and POST /v1/similar
//
// Every request enforces per-scope signature verification, X-UI-Expected-Scope
// and X-UI-Bound-Scope headers, AllowedEndpoints, non-bypassable
// catalog.ComposeForcedFilters composition, optional Claims.System lock, and
// strict identity locking against both body fields and X-UI-User-Id /
// X-UI-Anonymous-Id headers.
//
// Host applications can mount it in a single line (for example at
// /api/v1/intelligence/ via http.StripPrefix) with zero duplicated handler code.
func (e *Engine) DiscoveryHandler(verifier *querytoken.Verifier) http.Handler {
	mux := http.NewServeMux()
	h := &discoveryHandler{engine: e, verifier: verifier}

	search := h.guard(querytoken.EndpointSearch, h.handleSearch)
	rec := h.guard(querytoken.EndpointRecommend, h.handleRecommend)
	rank := h.guard(querytoken.EndpointRankings, h.handleRankings)
	sim := h.guard(querytoken.EndpointSimilar, h.handleSimilar)

	mux.Handle("POST /search", search)
	mux.Handle("POST /v1/search", search)
	mux.Handle("POST /recommend", rec)
	mux.Handle("POST /v1/recommend", rec)
	mux.Handle("POST /rankings", rank)
	mux.Handle("POST /v1/rankings", rank)
	mux.Handle("POST /similar", sim)
	mux.Handle("POST /v1/similar", sim)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeDiscoveryError(w, http.StatusNotFound, "not_found", "no such route")
	})
	return mux
}

type discoveryHandler struct {
	engine   *Engine
	verifier *querytoken.Verifier
}

func (h *discoveryHandler) guard(endpoint string, next func(http.ResponseWriter, *http.Request, querytoken.Claims)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h.verifier == nil {
			writeDiscoveryError(w, http.StatusNotImplemented, "not_configured", "query token verifier is not configured")
			return
		}
		if h.engine == nil || h.engine.recommend == nil {
			writeDiscoveryError(w, http.StatusNotImplemented, "not_configured", "intelligence subsystem is not configured")
			return
		}

		tok, ok := discoveryBearerToken(r)
		if !ok {
			writeDiscoveryError(w, http.StatusUnauthorized, "unauthenticated", "invalid or missing query token")
			return
		}
		claims, err := h.verifier.VerifyContext(r.Context(), tok)
		if err != nil {
			msg := "invalid query token"
			if errors.Is(err, querytoken.ErrExpired) {
				msg = "query token expired"
			}
			writeDiscoveryError(w, http.StatusUnauthorized, "unauthenticated", msg)
			return
		}

		w.Header().Set(client.HeaderBoundScope, claims.Scope)
		if expected := strings.TrimSpace(r.Header.Get(client.HeaderExpectedScope)); expected != "" && expected != claims.Scope {
			writeDiscoveryError(w, http.StatusForbidden, "scope_mismatch", "query token is bound to a different scope")
			return
		}
		if !claims.AllowsEndpoint(endpoint) {
			writeDiscoveryError(w, http.StatusForbidden, "forbidden", "query token does not permit this endpoint")
			return
		}

		next(w, r, claims)
	})
}

func (h *discoveryHandler) handleRankings(w http.ResponseWriter, r *http.Request, claims querytoken.Claims) {
	var req recommend.RankingsQuery
	if r.Body != nil && r.ContentLength != 0 {
		if !requireDiscoveryJSON(w, r) {
			return
		}
		raw, ok := h.readBody(w, r)
		if !ok {
			return
		}
		if len(bytes.TrimSpace(raw)) > 0 {
			if !decodeDiscoveryStrictJSON(w, raw, &req) {
				return
			}
		}
	}
	userID, anonID, ok := enforceTokenIdentity(w, r, claims, req.UserID, req.AnonymousID)
	if !ok {
		return
	}
	req.UserID = userID
	req.AnonymousID = anonID
	sys, ok := enforceTokenSystem(w, claims, req.System)
	if !ok {
		return
	}
	req.System = sys
	flt, ok := composeTokenFilter(w, claims, req.Filter)
	if !ok {
		return
	}
	req.Filter = flt

	res, err := h.engine.recommend.Rankings(r.Context(), claims.Scope, req)
	if err != nil {
		h.failRecommend(w, r, err)
		return
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	writeDiscoveryJSON(w, http.StatusOK, res)
}

func (h *discoveryHandler) handleRecommend(w http.ResponseWriter, r *http.Request, claims querytoken.Claims) {
	if !requireDiscoveryJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r)
	if !ok {
		return
	}
	var req recommend.RecommendQuery
	if !decodeDiscoveryStrictJSON(w, raw, &req) {
		return
	}
	userID, anonID, ok := enforceTokenIdentity(w, r, claims, req.UserID, req.AnonymousID)
	if !ok {
		return
	}
	req.UserID = userID
	req.AnonymousID = anonID
	sys, ok := enforceTokenSystem(w, claims, req.System)
	if !ok {
		return
	}
	req.System = sys
	flt, ok := composeTokenFilter(w, claims, req.Filter)
	if !ok {
		return
	}
	req.Filter = flt

	res, err := h.engine.recommend.Recommend(r.Context(), claims.Scope, req)
	if err != nil {
		h.failRecommend(w, r, err)
		return
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	writeDiscoveryJSON(w, http.StatusOK, res)
}

func (h *discoveryHandler) handleSearch(w http.ResponseWriter, r *http.Request, claims querytoken.Claims) {
	if !requireDiscoveryJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r)
	if !ok {
		return
	}
	var req recommend.SearchQuery
	if !decodeDiscoveryStrictJSON(w, raw, &req) {
		return
	}
	userID, anonID, ok := enforceTokenIdentity(w, r, claims, req.UserID, req.AnonymousID)
	if !ok {
		return
	}
	req.UserID = userID
	req.AnonymousID = anonID
	sys, ok := enforceTokenSystem(w, claims, req.System)
	if !ok {
		return
	}
	req.System = sys
	flt, ok := composeTokenFilter(w, claims, req.Filter)
	if !ok {
		return
	}
	req.Filter = flt

	res, err := h.engine.recommend.Search(r.Context(), claims.Scope, req)
	if err != nil {
		h.failRecommend(w, r, err)
		return
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	if h.engine.activityWriter != nil && strings.TrimSpace(req.Query) != "" {
		h.engine.activityWriter.Add(claims.Scope, buildSearchActivityRow(claims.Scope, req, res, h.engine.now().UTC()))
	}
	writeDiscoveryJSON(w, http.StatusOK, res)
}

func (h *discoveryHandler) handleSimilar(w http.ResponseWriter, r *http.Request, claims querytoken.Claims) {
	if !requireDiscoveryJSON(w, r) {
		return
	}
	raw, ok := h.readBody(w, r)
	if !ok {
		return
	}
	var req recommend.SimilarQuery
	if !decodeDiscoveryStrictJSON(w, raw, &req) {
		return
	}
	userID, anonID, ok := enforceTokenIdentity(w, r, claims, req.UserID, req.AnonymousID)
	if !ok {
		return
	}
	req.UserID = userID
	req.AnonymousID = anonID
	sys, ok := enforceTokenSystem(w, claims, req.System)
	if !ok {
		return
	}
	req.System = sys
	flt, ok := composeTokenFilter(w, claims, req.Filter)
	if !ok {
		return
	}
	req.Filter = flt

	res, err := h.engine.recommend.Similar(r.Context(), claims.Scope, req)
	if err != nil {
		h.failRecommend(w, r, err)
		return
	}
	if res.Items == nil {
		res.Items = []recommend.RankedItem{}
	}
	writeDiscoveryJSON(w, http.StatusOK, res)
}

func enforceTokenSystem(w http.ResponseWriter, claims querytoken.Claims, bodySystem string) (string, bool) {
	if claims.System == "" {
		return bodySystem, true
	}
	if raw := strings.TrimSpace(bodySystem); raw != "" && raw != claims.System {
		writeDiscoveryError(w, http.StatusForbidden, "forbidden", "system does not match query token")
		return "", false
	}
	return claims.System, true
}

func enforceTokenIdentity(w http.ResponseWriter, r *http.Request, claims querytoken.Claims, bodyUserID, bodyAnonID string) (string, string, bool) {
	if raw := strings.TrimSpace(bodyUserID); raw != "" {
		if canon, err := behavior.ValidateUserID(raw); err == nil {
			raw = canon
		}
		if raw != claims.UserID {
			writeDiscoveryError(w, http.StatusForbidden, "forbidden", "user_id does not match query token")
			return "", "", false
		}
	}
	if raw := strings.TrimSpace(r.Header.Get(client.HeaderUserID)); raw != "" {
		if canon, err := behavior.ValidateUserID(raw); err == nil {
			raw = canon
		}
		if raw != claims.UserID {
			writeDiscoveryError(w, http.StatusForbidden, "forbidden", client.HeaderUserID+" does not match query token")
			return "", "", false
		}
	}
	if raw := strings.TrimSpace(bodyAnonID); raw != "" && raw != claims.AnonymousID {
		writeDiscoveryError(w, http.StatusForbidden, "forbidden", "anonymous_id does not match query token")
		return "", "", false
	}
	if raw := strings.TrimSpace(r.Header.Get(client.HeaderAnonymousID)); raw != "" && raw != claims.AnonymousID {
		writeDiscoveryError(w, http.StatusForbidden, "forbidden", client.HeaderAnonymousID+" does not match query token")
		return "", "", false
	}
	return claims.UserID, claims.AnonymousID, true
}

func composeTokenFilter(w http.ResponseWriter, claims querytoken.Claims, userFilter *catalog.Filter) (*catalog.Filter, bool) {
	if claims.ForcedFilters == nil {
		return userFilter, true
	}
	if userFilter != nil {
		if _, err := userFilter.Normalize(); err != nil {
			writeDiscoveryError(w, http.StatusBadRequest, "invalid_request", err.Error())
			return nil, false
		}
	}
	composed, err := catalog.ComposeForcedFilters(claims.ForcedFilters, userFilter)
	if err != nil {
		writeDiscoveryError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return nil, false
	}
	return composed, true
}

func discoveryBearerToken(r *http.Request) (string, bool) {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) < 7 || !strings.EqualFold(auth[:7], "Bearer ") {
		return "", false
	}
	tok := strings.TrimSpace(auth[7:])
	if tok == "" {
		return "", false
	}
	return tok, true
}

func requireDiscoveryJSON(w http.ResponseWriter, r *http.Request) bool {
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		writeDiscoveryError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "send application/json")
		return false
	}
	return true
}

func (h *discoveryHandler) readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, discoveryMaxBodyBytes))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		writeDiscoveryError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds maximum size")
		return nil, false
	} else if err != nil {
		h.engine.log.ErrorContext(r.Context(), "embedded: discovery read body failed", "error", err)
		writeDiscoveryError(w, http.StatusInternalServerError, "internal_error", "internal server error")
		return nil, false
	}
	return raw, true
}

func decodeDiscoveryStrictJSON(w http.ResponseWriter, raw []byte, dst any) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil || dec.Decode(&struct{}{}) != io.EOF {
		writeDiscoveryError(w, http.StatusBadRequest, "invalid_request", "malformed JSON request body")
		return false
	}
	return true
}

func (h *discoveryHandler) failRecommend(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, recommend.ErrNotFound), errors.Is(err, catalog.ErrNotFound):
		writeDiscoveryError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, recommend.ErrInvalid), errors.Is(err, catalog.ErrInvalid), errors.Is(err, behavior.ErrInvalid):
		writeDiscoveryError(w, http.StatusBadRequest, "invalid_request", err.Error())
	default:
		h.engine.log.ErrorContext(r.Context(), "embedded: discovery request failed", "path", r.URL.Path, "error", err)
		writeDiscoveryError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func writeDiscoveryError(w http.ResponseWriter, status int, code, message string) {
	type errBody struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	writeDiscoveryJSON(w, status, struct {
		Error errBody `json:"error"`
	}{Error: errBody{Code: code, Message: message}})
}

func writeDiscoveryJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
