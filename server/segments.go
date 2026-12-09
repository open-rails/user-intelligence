package server

import (
	"context"
	"net/http"

	"github.com/open-rails/user-intelligence/profiles"
)

// ProfileSegmentStore is an optional interface implemented by ProfileStore
// backends (including *profiles/postgres.Store) that support paginated cohort
// queries over POST /v1/segments/query.
type ProfileSegmentStore interface {
	QuerySegments(ctx context.Context, scope string, q profiles.SegmentQuery) (profiles.SegmentPage, error)
}

func (s *Server) registerSegmentRoutes(mux *http.ServeMux) {
	mux.Handle("POST /v1/segments/query", s.guard(s.handleQuerySegments, RoleService, RoleAdmin))
}

func (s *Server) handleQuerySegments(w http.ResponseWriter, r *http.Request, key compiledKey) {
	segStore, ok := s.profiles.(ProfileSegmentStore)
	if !ok || segStore == nil {
		s.handleNotConfigured("segments")(w, r, key)
		return
	}
	if !requireJSON(w, r) {
		return
	}
	raw, ok := s.readBody(w, r)
	if !ok {
		return
	}
	var query profiles.SegmentQuery
	if !decodeStrictJSON(w, raw, &query) {
		return
	}
	page, err := segStore.QuerySegments(r.Context(), key.scope, query)
	if err != nil {
		s.failProfiles(w, r, err)
		return
	}
	if page.Items == nil {
		page.Items = []profiles.Profile{}
	}
	writeJSON(w, http.StatusOK, page)
}
